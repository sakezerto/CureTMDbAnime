package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/emby"
	"curetmdbanime/internal/logger"
	"curetmdbanime/internal/net"
	"curetmdbanime/internal/processor"
)

const (
	episodeGroupPathPrefix = "/3/tv/episode_group/"
	HeaderCureTMDbBypass   = "X-CureTMDb-Bypass"
)

type episodeGroupPayload struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	ShowID int    `json:"show_id"`
	Groups []struct {
		Episodes []struct {
			ShowID int `json:"show_id"`
		} `json:"episodes"`
	} `json:"groups"`
}

type tvDetailNamePayload struct {
	Name         string `json:"name"`
	OriginalName string `json:"original_name"`
}

func shouldBypassCureTMDb(tmdbID int) bool {
	return config.AppSettings.EpisodeGroupBypass && bypass.IsBypassed(tmdbID)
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

func extractEpisodeGroupShows(body []byte) (string, string, []int, error) {
	var payload episodeGroupPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", "", nil, err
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
	return strings.TrimSpace(payload.ID), strings.TrimSpace(payload.Name), showIDs, nil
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

// EpisodeGroupProxyHandler 拦截并透传 TMDB 剧集组详情请求，
// 在上游返回 200 时解析对应的 show_id 并持久化记录，后续该剧集跳过 CureTMDb 修正。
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
		recordEpisodeGroupFromResponse(groupID, bodyBytes, resp.Header.Get("Content-Encoding"))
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

func recordEpisodeGroupFromResponse(fallbackGroupID string, bodyBytes []byte, contentEncoding string) {
	inspectBytes, err := decodePayloadForInspection(bodyBytes, contentEncoding)
	if err != nil {
		logger.Warn("解压剧集组响应失败，跳过记录: groupID=%s, err=%v", fallbackGroupID, err)
		return
	}
	parsedGroupID, groupName, showIDs, err := extractEpisodeGroupShows(inspectBytes)
	if err != nil {
		logger.Warn("解析剧集组响应 JSON 失败，跳过记录: groupID=%s, err=%v", fallbackGroupID, err)
		return
	}
	if len(showIDs) == 0 {
		logger.Warn("剧集组响应中未找到有效 show_id，跳过记录: groupID=%s", fallbackGroupID)
		return
	}

	effectiveGroupID := parsedGroupID
	if effectiveGroupID == "" {
		effectiveGroupID = fallbackGroupID
	}

	splitter := processor.GetSeasonSplitterInstance()
	embyClient := emby.GetClient()
	for _, showID := range showIDs {
		splitter.InvalidateCache(showID)
		embyClient.InvalidateCache(showID)
		_, changed, recErr := bypass.RecordBypass(showID, effectiveGroupID, groupName)
		if recErr != nil {
			if errors.Is(recErr, bypass.ErrNotInitialized) {
				logger.Debug("剧集组跳过存储未初始化，跳过持久化: tmdbID=%d, groupID=%s", showID, effectiveGroupID)
			} else {
				logger.Warn("持久化剧集组跳过记录失败: tmdbID=%d, groupID=%s, err=%v", showID, effectiveGroupID, recErr)
			}
			continue
		}
		if changed {
			if groupName != "" {
				logger.Info("已拦截剧集组请求并记录跳过 CureTMDb: TMDB ID=%d, 剧集组=%s (%s)", showID, effectiveGroupID, groupName)
			} else {
				logger.Info("已拦截剧集组请求并记录跳过 CureTMDb: TMDB ID=%d, 剧集组=%s", showID, effectiveGroupID)
			}
		} else {
			logger.Debug("剧集已在剧集组跳过列表中: TMDB ID=%d, 剧集组=%s", showID, effectiveGroupID)
		}
	}
}
