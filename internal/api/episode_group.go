package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/emby"
	"curetmdbanime/internal/logger"
	"curetmdbanime/internal/model"
	"curetmdbanime/internal/net"
	"curetmdbanime/internal/processor"
)

const (
	episodeGroupPathPrefix      = "/3/tv/episode_group/"
	HeaderCureTMDbBypass        = "X-CureTMDb-Bypass"
	HeaderCureTMDbEpisodeGroup  = "X-CureTMDb-Episode-Group"
	HeaderCureTMDbMappingSource = "X-CureTMDb-Mapping-Source"
	showNameCacheMaxEntries     = 2048
)

type episodeGroupEpisode struct {
	ShowID        int `json:"show_id"`
	SeasonNumber  int `json:"season_number"`
	EpisodeNumber int `json:"episode_number"`
	Order         int `json:"order"`
}

type episodeGroupSeason struct {
	Order    int                   `json:"order"`
	Episodes []episodeGroupEpisode `json:"episodes"`
}

type episodeGroupPayload struct {
	ID     string               `json:"id"`
	Name   string               `json:"name"`
	Type   int                  `json:"type"`
	ShowID int                  `json:"show_id"`
	Groups []episodeGroupSeason `json:"groups"`
}

type tvDetailNamePayload struct {
	Name         string `json:"name"`
	OriginalName string `json:"original_name"`
}

type tmdbRequestAuth struct {
	apiKey        string
	authorization string
	language      string
}

func (a tmdbRequestAuth) valid() bool {
	return a.apiKey != "" || a.authorization != ""
}

var (
	showNameCacheMu sync.RWMutex
	showNameCache   = map[int]string{}

	lastTMDBAuthMu sync.RWMutex
	lastTMDBAuth   tmdbRequestAuth
)

func rememberShowName(tmdbID int, name, originalName string) {
	if tmdbID <= 0 {
		return
	}
	chosen := strings.TrimSpace(name)
	if chosen == "" {
		chosen = strings.TrimSpace(originalName)
	}
	if chosen == "" {
		return
	}
	showNameCacheMu.Lock()
	defer showNameCacheMu.Unlock()
	if len(showNameCache) >= showNameCacheMaxEntries {
		clear(showNameCache)
	}
	showNameCache[tmdbID] = chosen
}

func rememberShowNamePtr(tmdbID int, name, originalName *string) {
	var n, orig string
	if name != nil {
		n = *name
	}
	if originalName != nil {
		orig = *originalName
	}
	rememberShowName(tmdbID, n, orig)
}

func lookupCachedShowName(tmdbID int) string {
	if tmdbID <= 0 {
		return ""
	}
	showNameCacheMu.RLock()
	defer showNameCacheMu.RUnlock()
	return showNameCache[tmdbID]
}

func captureTMDBRequestAuth(r *http.Request) tmdbRequestAuth {
	if r == nil {
		return tmdbRequestAuth{}
	}
	q := r.URL.Query()
	auth := tmdbRequestAuth{
		apiKey:        strings.TrimSpace(q.Get("api_key")),
		authorization: strings.TrimSpace(r.Header.Get("Authorization")),
		language:      strings.TrimSpace(q.Get("language")),
	}
	if auth.language == "" {
		auth.language = "zh-CN"
	}
	if auth.valid() {
		lastTMDBAuthMu.Lock()
		lastTMDBAuth = auth
		lastTMDBAuthMu.Unlock()
	}
	return auth
}

func getLastTMDBAuth() tmdbRequestAuth {
	lastTMDBAuthMu.RLock()
	defer lastTMDBAuthMu.RUnlock()
	return lastTMDBAuth
}

func resetShowNameCachesForTest() {
	showNameCacheMu.Lock()
	clear(showNameCache)
	showNameCacheMu.Unlock()
	lastTMDBAuthMu.Lock()
	lastTMDBAuth = tmdbRequestAuth{}
	lastTMDBAuthMu.Unlock()
}

func fetchShowNameFromTMDB(ctx context.Context, tmdbID int, auth tmdbRequestAuth) string {
	if tmdbID <= 0 || !auth.valid() {
		return ""
	}
	baseURL := strings.TrimRight(strings.TrimSpace(config.AppSettings.TmdbAPIURL), "/")
	if baseURL == "" {
		return ""
	}
	lang := strings.TrimSpace(auth.language)
	if lang == "" {
		lang = "zh-CN"
	}
	params := url.Values{}
	params.Set("language", lang)
	if auth.apiKey != "" {
		params.Set("api_key", auth.apiKey)
	}
	targetURL := fmt.Sprintf("%s/3/tv/%d?%s", baseURL, tmdbID, params.Encode())

	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return ""
	}
	if auth.authorization != "" {
		req.Header.Set("Authorization", auth.authorization)
	}
	resp, err := net.GetHTTPClient(net.ClientOptions{UseProxy: true}).Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return ""
	}
	inspectBytes, err := decodePayloadForInspection(body, resp.Header.Get("Content-Encoding"))
	if err != nil {
		return ""
	}
	var detail tvDetailNamePayload
	if json.Unmarshal(inspectBytes, &detail) != nil {
		return ""
	}
	name := strings.TrimSpace(detail.Name)
	if name == "" {
		name = strings.TrimSpace(detail.OriginalName)
	}
	if name != "" {
		rememberShowName(tmdbID, name, detail.OriginalName)
	}
	return name
}

func resolveShowName(ctx context.Context, tmdbID int, preferredAuth *tmdbRequestAuth) string {
	if name := lookupCachedShowName(tmdbID); name != "" {
		return name
	}
	if emby.Configured() {
		if status, err := emby.GetClient().LookupSeries(ctx, tmdbID); err == nil && status.Found && strings.TrimSpace(status.ShowName) != "" {
			rememberShowName(tmdbID, status.ShowName, "")
			return strings.TrimSpace(status.ShowName)
		}
	}
	var auth tmdbRequestAuth
	if preferredAuth != nil && preferredAuth.valid() {
		auth = *preferredAuth
	} else {
		auth = getLastTMDBAuth()
	}
	return fetchShowNameFromTMDB(ctx, tmdbID, auth)
}

// backfillMissingShowNames 在控制台查询跳过列表时，顺手为缺失剧名的历史条目补全中文剧名。
func backfillMissingShowNames(ctx context.Context, items []bypass.Record) {
	const maxBackfillPerCall = 10
	backfillCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	attempted := 0
	for i := range items {
		if strings.TrimSpace(items[i].ShowName) != "" {
			continue
		}
		if attempted >= maxBackfillPerCall || backfillCtx.Err() != nil {
			break
		}
		attempted++
		if name := resolveShowName(backfillCtx, items[i].TMDBID, nil); name != "" {
			items[i].ShowName = name
			_, _ = bypass.UpdateShowName(items[i].TMDBID, name)
		}
	}
}

// isLikelyMoviePilotYearProbe 判断请求是否来自 MoviePilot 识别阶段自动探测 type=6 剧集组年份的行为。
func isLikelyMoviePilotYearProbe(r *http.Request, groupType int) bool {
	if r == nil || groupType != 6 {
		return false
	}
	ua := strings.ToLower(strings.TrimSpace(r.Header.Get("User-Agent")))
	return strings.Contains(ua, "python-requests") ||
		strings.Contains(ua, "python-httpx") ||
		strings.Contains(ua, "moviepilot")
}

func shouldBypassCureTMDb(tmdbID int) bool {
	return config.AppSettings.EpisodeGroupBypass && bypass.IsBypassed(tmdbID)
}

func setBypassResponseHeaders(c *gin.Context, tmdbID int) {
	c.Header(HeaderCureTMDbBypass, "true")
	if rec, ok := bypass.Get(tmdbID); ok {
		if gid := strings.TrimSpace(rec.EpisodeGroupID); gid != "" {
			c.Header(HeaderCureTMDbEpisodeGroup, gid)
		}
	}
}

// resolveBypassForRequest 结合可选的 Emby 实时状态与本地持久化记录判断是否跳过 CureTMDb。
// 配置 EMBY_URL + EMBY_API_KEY 后：
// - Emby 已设置剧集组：即使首次请求 /3/tv/{id} 也能直接跳过，并同步中文剧名与剧集组 ID；
// - Emby 已清空剧集组：自动移除非手动条目并恢复 CureTMDb 分季；
// - Emby 不可达或尚未入库：无缝回退到本地持久化记录。
func resolveBypassForRequest(ctx context.Context, tmdbID int) bool {
	if !config.AppSettings.EpisodeGroupBypass {
		return false
	}
	if !emby.Configured() {
		return bypass.IsBypassed(tmdbID)
	}

	status, err := emby.GetClient().LookupSeries(ctx, tmdbID)
	if err != nil {
		logger.WarnThrottled("emby_lookup", 30*time.Second, "查询 Emby 剧集组状态失败，回退本地跳过记录: tmdbID=%d, err=%v", tmdbID, err)
		return bypass.IsBypassed(tmdbID)
	}
	if !status.Found {
		return bypass.IsBypassed(tmdbID)
	}

	if status.HasEpisodeGroup {
		_, changed, recErr := bypass.Upsert(bypass.UpsertInput{
			TMDBID:         tmdbID,
			ShowName:       status.ShowName,
			EpisodeGroupID: status.EpisodeGroupID,
			GroupName:      status.GroupName,
			Source:         bypass.SourceEmby,
		})
		if recErr != nil && !errors.Is(recErr, bypass.ErrNotInitialized) {
			logger.Warn("同步 Emby 剧集组跳过记录失败: tmdbID=%d, err=%v", tmdbID, recErr)
		}
		if changed {
			processor.GetSeasonSplitterInstance().InvalidateCache(tmdbID)
			logger.Info("联动 Emby 检测到剧集组，自动跳过 CureTMDb: TMDB ID=%d, 剧集=%s, 剧集组=%s", tmdbID, status.ShowName, status.EpisodeGroupID)
		}
		return true
	}

	// Emby 中找到了这部剧，但未配置剧集组。
	if rec, exists := bypass.Get(tmdbID); exists {
		if rec.Source == bypass.SourceManual {
			return true
		}
		if removed, delErr := bypass.Delete(tmdbID); delErr != nil {
			logger.Warn("自动移除已清空剧集组的跳过记录失败: tmdbID=%d, err=%v", tmdbID, delErr)
		} else if removed {
			logger.Info("检测到 Emby 已清空剧集组，自动恢复 CureTMDb 分季: TMDB ID=%d, 剧集=%s", tmdbID, status.ShowName)
		}
	}
	return false
}

func matchEpisodeGroupPath(method, requestPath string) (string, bool) {
	if method != http.MethodGet || !strings.HasPrefix(requestPath, episodeGroupPathPrefix) {
		return "", false
	}
	groupID := strings.TrimPrefix(requestPath, episodeGroupPathPrefix)
	if groupID == "" || strings.Contains(groupID, "/") || groupID == "." || groupID == ".." {
		return "", false
	}
	return groupID, true
}

func parseEpisodeGroupPayload(body []byte) (episodeGroupPayload, []int, error) {
	var payload episodeGroupPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return payload, nil, err
	}
	seen := make(map[int]struct{})
	showIDs := make([]int, 0, 1)
	appendShowID := func(id int) {
		if id <= 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		showIDs = append(showIDs, id)
	}
	appendShowID(payload.ShowID)
	for _, group := range payload.Groups {
		for _, episode := range group.Episodes {
			appendShowID(episode.ShowID)
		}
	}
	return payload, showIDs, nil
}

func extractEpisodeGroupShows(body []byte) (string, string, []int, error) {
	payload, showIDs, err := parseEpisodeGroupPayload(body)
	if err != nil {
		return "", "", nil, err
	}
	return strings.TrimSpace(payload.ID), strings.TrimSpace(payload.Name), showIDs, nil
}

// buildSafeEpisodeGroupMappings 从 TMDB 剧集组 JSON 计算某部剧的安全逐集映射：
// (原 TMDB 季, 原 TMDB 集) -> (剧集组 order 季, 剧集组内 1-based 集号)。
// 为避免误改已经按剧集组正确命名的 PT 资源，仅保留原季集点不与剧集组有效常规季集点冲突的条目
// （例如原 S1E13 -> 剧集组 S2E01、合并季原 S2E01 -> S1E13、特别篇 S0E01 -> S2E01）。
func buildSafeEpisodeGroupMappings(payload episodeGroupPayload, showID int) map[string]map[string]model.IntPair {
	groups := make([]episodeGroupSeason, 0, len(payload.Groups))
	for _, group := range payload.Groups {
		if group.Order < 1 || len(group.Episodes) == 0 {
			continue
		}
		eps := make([]episodeGroupEpisode, len(group.Episodes))
		copy(eps, group.Episodes)
		sort.SliceStable(eps, func(i, j int) bool {
			return eps[i].Order < eps[j].Order
		})
		groups = append(groups, episodeGroupSeason{
			Order:    group.Order,
			Episodes: eps,
		})
	}
	sort.SliceStable(groups, func(i, j int) bool {
		return groups[i].Order < groups[j].Order
	})

	targetPoints := make(map[model.IntPair]struct{})
	for _, group := range groups {
		for idx := range group.Episodes {
			targetPoints[model.IntPair{Season: group.Order, Episode: idx + 1}] = struct{}{}
		}
	}

	mappings := map[string]map[string]model.IntPair{}
	for _, group := range groups {
		for idx, ep := range group.Episodes {
			if ep.ShowID > 0 && showID > 0 && ep.ShowID != showID {
				continue
			}
			if ep.SeasonNumber < 0 || ep.EpisodeNumber <= 0 {
				continue
			}
			src := model.IntPair{Season: ep.SeasonNumber, Episode: ep.EpisodeNumber}
			dst := model.IntPair{Season: group.Order, Episode: idx + 1}
			if src == dst {
				continue
			}
			if _, collides := targetPoints[src]; collides {
				continue
			}
			seasonKey := strconv.Itoa(src.Season)
			epKey := strconv.Itoa(src.Episode)
			if _, ok := mappings[seasonKey]; !ok {
				mappings[seasonKey] = map[string]model.IntPair{}
			}
			mappings[seasonKey][epKey] = dst
		}
	}
	return mappings
}

func decodePayloadForInspection(body []byte, contentEncoding string) ([]byte, error) {
	if !strings.EqualFold(strings.TrimSpace(contentEncoding), "gzip") {
		return body, nil
	}
	reader, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

// SyncEmbyBypasses 全量扫描 Emby 媒体库并同步剧集组跳过记录，供启动自同步与管理接口共用。
func SyncEmbyBypasses(ctx context.Context) (int, int, bypass.SyncSummary, error) {
	if !emby.Configured() {
		return 0, 0, bypass.SyncSummary{}, errors.New("Emby 未配置")
	}
	if !bypass.Available() {
		return 0, 0, bypass.SyncSummary{}, bypass.ErrNotInitialized
	}
	scanned, matched, err := emby.GetClient().ListSeriesWithEpisodeGroups(ctx)
	if err != nil {
		return 0, 0, bypass.SyncSummary{}, err
	}
	inputs := make([]bypass.UpsertInput, 0, len(matched))
	for _, item := range matched {
		rememberShowName(item.TMDBID, item.ShowName, "")
		inputs = append(inputs, bypass.UpsertInput{
			TMDBID:         item.TMDBID,
			ShowName:       item.ShowName,
			EpisodeGroupID: item.EpisodeGroupID,
			GroupName:      item.GroupName,
			Source:         bypass.SourceEmby,
		})
	}
	summary, err := bypass.SyncFromEmby(inputs)
	if err != nil {
		return scanned, len(matched), bypass.SyncSummary{}, err
	}
	splitter := processor.GetSeasonSplitterInstance()
	for _, id := range summary.AffectedIDs {
		splitter.InvalidateCache(id)
	}
	logger.Info("Emby 剧集组全量同步完成: 扫描=%d, 命中=%d, 新增=%d, 更新=%d, 移除=%d",
		scanned, len(matched), summary.Added, summary.Updated, summary.Removed)
	return scanned, len(matched), summary, nil
}

// EpisodeGroupProxyHandler 拦截并透传 TMDB 剧集组详情请求，
// 在上游返回 200 时提取安全逐集映射并按规则更新跳过记录。
func EpisodeGroupProxyHandler(c *gin.Context, groupID string) {
	if !config.AppSettings.EpisodeGroupBypass {
		ProxyHandler(c)
		return
	}

	req, err := buildUpstreamRequest(c, true)
	if err != nil {
		logger.Error("%s: %v", ErrMsgCreateUpstreamRequestFailed, err)
		c.String(http.StatusBadGateway, ErrMsgCreateUpstreamRequestFailed)
		return
	}

	resp, err := net.GetHTTPClient(net.ClientOptions{UseProxy: true}).Do(req)
	if err != nil {
		logger.Error("%s: %v", ErrMsgProxyRequestFailed, err)
		c.String(http.StatusBadGateway, ErrMsgProxyRequestFailed)
		return
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		logger.Error("%s: statusCode=%d err=%v", ErrMsgCopyResponseBodyFailed, resp.StatusCode, err)
		c.String(http.StatusBadGateway, ErrMsgCopyResponseBodyFailed)
		return
	}

	if resp.StatusCode == http.StatusOK {
		recordEpisodeGroupFromResponse(c.Request.Context(), c.Request, groupID, bodyBytes, resp.Header.Get("Content-Encoding"))
	}

	copyResponseHeaders(c.Writer.Header(), resp.Header)
	c.Status(resp.StatusCode)
	if _, err := c.Writer.Write(bodyBytes); err != nil {
		logger.Error("%s: statusCode=%d bytes=%d err=%v", ErrMsgCopyResponseBodyFailed, resp.StatusCode, len(bodyBytes), err)
	}
}

// proxyBypassedTVDetail 在跳过剧集尚缺少中文剧名时顺手从透传的 /3/tv/{id} 响应中补全 ShowName，
// 补全完成后后续请求直接走零缓冲流式 ProxyHandler。
func proxyBypassedTVDetail(c *gin.Context, tmdbID int) {
	rec, exists := bypass.Get(tmdbID)
	if !exists || rec.ShowName != "" {
		ProxyHandler(c)
		return
	}

	req, err := buildUpstreamRequest(c, true)
	if err != nil {
		logger.Error("%s: %v", ErrMsgCreateUpstreamRequestFailed, err)
		c.String(http.StatusBadGateway, ErrMsgCreateUpstreamRequestFailed)
		return
	}
	resp, err := net.GetHTTPClient(net.ClientOptions{UseProxy: true}).Do(req)
	if err != nil {
		logger.Error("%s: %v", ErrMsgProxyRequestFailed, err)
		c.String(http.StatusBadGateway, ErrMsgProxyRequestFailed)
		return
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		logger.Error("%s: statusCode=%d err=%v", ErrMsgCopyResponseBodyFailed, resp.StatusCode, err)
		c.String(http.StatusBadGateway, ErrMsgCopyResponseBodyFailed)
		return
	}

	if resp.StatusCode == http.StatusOK {
		if inspectBytes, decErr := decodePayloadForInspection(bodyBytes, resp.Header.Get("Content-Encoding")); decErr == nil {
			var detail tvDetailNamePayload
			if json.Unmarshal(inspectBytes, &detail) == nil {
				name := strings.TrimSpace(detail.Name)
				if name == "" {
					name = strings.TrimSpace(detail.OriginalName)
				}
				if name != "" {
					rememberShowName(tmdbID, name, detail.OriginalName)
					_, _ = bypass.UpdateShowName(tmdbID, name)
				}
			}
		}
	}

	copyResponseHeaders(c.Writer.Header(), resp.Header)
	c.Status(resp.StatusCode)
	if _, err := c.Writer.Write(bodyBytes); err != nil {
		logger.Error("%s: statusCode=%d bytes=%d err=%v", ErrMsgCopyResponseBodyFailed, resp.StatusCode, len(bodyBytes), err)
	}
}

func recordEpisodeGroupFromResponse(ctx context.Context, req *http.Request, fallbackGroupID string, bodyBytes []byte, contentEncoding string) {
	auth := captureTMDBRequestAuth(req)
	inspectBytes, err := decodePayloadForInspection(bodyBytes, contentEncoding)
	if err != nil {
		logger.Warn("解压剧集组响应失败，跳过记录: groupID=%s, err=%v", fallbackGroupID, err)
		return
	}
	payload, showIDs, err := parseEpisodeGroupPayload(inspectBytes)
	if err != nil {
		logger.Warn("解析剧集组响应 JSON 失败，跳过记录: groupID=%s, err=%v", fallbackGroupID, err)
		return
	}
	if len(showIDs) == 0 {
		logger.Warn("剧集组响应中未找到有效 show_id，跳过记录: groupID=%s", fallbackGroupID)
		return
	}

	parsedGroupID := strings.TrimSpace(payload.ID)
	groupName := strings.TrimSpace(payload.Name)
	effectiveGroupID := parsedGroupID
	if effectiveGroupID == "" {
		effectiveGroupID = fallbackGroupID
	}

	splitter := processor.GetSeasonSplitterInstance()
	embyClient := emby.GetClient()
	for _, showID := range showIDs {
		// 始终保存剧集组安全逐集映射（纯只读映射缓存，不影响跳过判定）。
		groupMappings := buildSafeEpisodeGroupMappings(payload, showID)
		if mapErr := bypass.SaveGroupMapping(effectiveGroupID, showID, groupMappings); mapErr != nil && !errors.Is(mapErr, bypass.ErrNotInitialized) {
			logger.Warn("保存剧集组逐集映射缓存失败: tmdbID=%d, groupID=%s, err=%v", showID, effectiveGroupID, mapErr)
		}

		// 若已配置 Emby 联动，以 Emby 实际配置为准：
		// MoviePilot 在普通识别阶段会自动请求 type=6（Seasons/Production）剧集组来查年份，
		// 校验 Emby 可彻底避免这些非剧集组番剧被误加入跳过列表。
		if emby.Configured() {
			embyClient.InvalidateCache(showID)
			status, lookupErr := embyClient.LookupSeries(ctx, showID)
			if lookupErr == nil {
				if !status.Found || !status.HasEpisodeGroup {
					logger.Info("忽略未在 Emby 设置剧集组的探测请求（防止 MoviePilot 年份查询误加跳过）: TMDB ID=%d, 剧集组=%s (%s)", showID, effectiveGroupID, groupName)
					continue
				}
				splitter.InvalidateCache(showID)
				rememberShowName(showID, status.ShowName, "")
				_, changed, recErr := bypass.Upsert(bypass.UpsertInput{
					TMDBID:         showID,
					ShowName:       status.ShowName,
					EpisodeGroupID: effectiveGroupID,
					GroupName:      groupName,
					Source:         bypass.SourceEmby,
				})
				if recErr != nil && !errors.Is(recErr, bypass.ErrNotInitialized) {
					logger.Warn("同步 Emby 剧集组跳过记录失败: tmdbID=%d, groupID=%s, err=%v", showID, effectiveGroupID, recErr)
				} else if changed {
					logger.Info("已核验 Emby 剧集组并更新跳过记录: TMDB ID=%d, 剧集=%s, 剧集组=%s (%s)", showID, status.ShowName, effectiveGroupID, groupName)
				}
				continue
			}
			// Emby 暂时不可达时，过滤明显的 MoviePilot type=6 年份探测请求，避免误加跳过。
			if isLikelyMoviePilotYearProbe(req, payload.Type) {
				logger.Debug("Emby 暂不可达且请求疑似 MoviePilot 年份探测，跳过写入: TMDB ID=%d, groupID=%s", showID, effectiveGroupID)
				continue
			}
		}

		splitter.InvalidateCache(showID)
		embyClient.InvalidateCache(showID)

		showName := lookupCachedShowName(showID)
		_, changed, recErr := bypass.Upsert(bypass.UpsertInput{
			TMDBID:         showID,
			ShowName:       showName,
			EpisodeGroupID: effectiveGroupID,
			GroupName:      groupName,
			Source:         bypass.SourceEpisodeGroup,
		})
		if recErr != nil {
			if errors.Is(recErr, bypass.ErrNotInitialized) {
				logger.Debug("剧集组跳过存储未初始化，跳过持久化: tmdbID=%d, groupID=%s", showID, effectiveGroupID)
			} else {
				logger.Warn("持久化剧集组跳过记录失败: tmdbID=%d, groupID=%s, err=%v", showID, effectiveGroupID, recErr)
			}
			continue
		}
		if showName == "" && auth.valid() {
			go func(id int, reqAuth tmdbRequestAuth) {
				if fetched := fetchShowNameFromTMDB(context.Background(), id, reqAuth); fetched != "" {
					_, _ = bypass.UpdateShowName(id, fetched)
				}
			}(showID, auth)
		}
		if changed {
			namePart := ""
			if showName != "" {
				namePart = ", 剧集=" + showName
			}
			if groupName != "" {
				logger.Info("已拦截剧集组请求并记录跳过 CureTMDb: TMDB ID=%d%s, 剧集组=%s (%s)", showID, namePart, effectiveGroupID, groupName)
			} else {
				logger.Info("已拦截剧集组请求并记录跳过 CureTMDb: TMDB ID=%d%s, 剧集组=%s", showID, namePart, effectiveGroupID)
			}
		} else {
			logger.Debug("剧集已在剧集组跳过列表中: TMDB ID=%d, 剧集组=%s", showID, effectiveGroupID)
		}
	}
}
