package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/emby"
	"curetmdbanime/internal/logger"
	"curetmdbanime/internal/processor"
	"github.com/gin-gonic/gin"
)

var startedAt = time.Now()
var probeGate = make(chan struct{}, 1)

type upstreamStatus struct {
	Name       string `json:"name"`
	Reachable  bool   `json:"reachable"`
	Available  bool   `json:"available"`
	StatusCode int    `json:"status_code"`
	LatencyMS  int64  `json:"latency_ms"`
	Message    string `json:"message"`
}

func RegisterManagementRoutes(router *gin.Engine) {
	router.GET("/management/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"service": "curetmdbanime", "api_version": 1, "status": "healthy",
			"version": config.Version, "uptime_seconds": int64(time.Since(startedAt).Seconds()),
			"capabilities": gin.H{
				"logs":                 true,
				"upstreams":            true,
				"persistent_logs":      true,
				"log_stream":           true,
				"episode_group_bypass": true,
				"emby_sync":            true,
				"web_ui":               true,
			},
			"management_auth_required": config.AppSettings.ManagementToken != "",
			"logging":                  logger.Status(),
			"episode_group_bypass": gin.H{
				"enabled":   config.AppSettings.EpisodeGroupBypass,
				"available": bypass.Available(),
				"count":     bypass.Count(),
			},
			"emby": gin.H{
				"configured": emby.Configured(),
				"url":        emby.DisplayURL(),
			},
		})
	})
	group := router.Group("/management", managementAuth)
	group.GET("/logs", func(c *gin.Context) {
		options, err := parseLogQuery(c)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
			return
		}
		result, err := logger.Query(c.Request.Context(), options)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"message": "persistent logs unavailable"})
			return
		}
		c.JSON(http.StatusOK, result)
	})
	group.GET("/logs/stream", logStream)
	group.GET("/episode-groups", func(c *gin.Context) {
		items, err := bypass.List()
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"message": "episode group bypass store unavailable"})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"enabled":         config.AppSettings.EpisodeGroupBypass,
			"emby_configured": emby.Configured(),
			"count":           len(items),
			"items":           items,
		})
	})
	group.GET("/episode-groups/:tmdb_id", func(c *gin.Context) {
		tmdbID, ok := parsePositiveTMDBID(c)
		if !ok {
			return
		}
		if !bypass.Available() {
			c.JSON(http.StatusServiceUnavailable, gin.H{"message": "episode group bypass store unavailable"})
			return
		}
		record, found := bypass.Get(tmdbID)
		if !found {
			c.JSON(http.StatusNotFound, gin.H{"message": "episode group bypass record not found"})
			return
		}
		c.JSON(http.StatusOK, record)
	})
	group.PUT("/episode-groups/:tmdb_id", func(c *gin.Context) {
		tmdbID, ok := parsePositiveTMDBID(c)
		if !ok {
			return
		}
		var req struct {
			ShowName       string `json:"show_name"`
			EpisodeGroupID string `json:"episode_group_id"`
			GroupName      string `json:"group_name"`
		}
		if c.Request.Body != nil {
			bodyBytes, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"message": "invalid request body"})
				return
			}
			if len(strings.TrimSpace(string(bodyBytes))) > 0 {
				if err := json.Unmarshal(bodyBytes, &req); err != nil {
					c.JSON(http.StatusBadRequest, gin.H{"message": "invalid json body"})
					return
				}
			}
		}
		record, _, err := bypass.Upsert(bypass.UpsertInput{
			TMDBID:         tmdbID,
			ShowName:       req.ShowName,
			EpisodeGroupID: req.EpisodeGroupID,
			GroupName:      req.GroupName,
			Source:         bypass.SourceManual,
		})
		if err != nil {
			if errors.Is(err, bypass.ErrNotInitialized) {
				c.JSON(http.StatusServiceUnavailable, gin.H{"message": "episode group bypass store unavailable"})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"message": "failed to save episode group bypass record"})
			return
		}
		processor.GetSeasonSplitterInstance().InvalidateCache(tmdbID)
		emby.GetClient().InvalidateCache(tmdbID)
		c.JSON(http.StatusOK, record)
	})
	group.DELETE("/episode-groups/:tmdb_id", func(c *gin.Context) {
		tmdbID, ok := parsePositiveTMDBID(c)
		if !ok {
			return
		}
		removed, err := bypass.Delete(tmdbID)
		if err != nil {
			if errors.Is(err, bypass.ErrNotInitialized) {
				c.JSON(http.StatusServiceUnavailable, gin.H{"message": "episode group bypass store unavailable"})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"message": "failed to delete episode group bypass record"})
			return
		}
		if !removed {
			c.JSON(http.StatusNotFound, gin.H{"message": "episode group bypass record not found"})
			return
		}
		emby.GetClient().InvalidateCache(tmdbID)
		logger.Info("已从剧集组跳过列表中移除剧集: TMDB ID=%d", tmdbID)
		c.JSON(http.StatusOK, gin.H{"removed": true, "tmdb_id": tmdbID})
	})
	group.POST("/emby/sync", func(c *gin.Context) {
		if !emby.Configured() {
			c.JSON(http.StatusBadRequest, gin.H{"message": "Emby 未配置，请在环境变量中设置 EMBY_URL 和 EMBY_API_KEY"})
			return
		}
		if !bypass.Available() {
			c.JSON(http.StatusServiceUnavailable, gin.H{"message": "episode group bypass store unavailable"})
			return
		}
		scanned, matched, err := emby.GetClient().ListSeriesWithEpisodeGroups(c.Request.Context())
		if err != nil {
			logger.Warn("Emby 剧集组全量同步失败: %v", err)
			c.JSON(http.StatusBadGateway, gin.H{"message": "请求 Emby API 失败: " + err.Error()})
			return
		}
		inputs := make([]bypass.UpsertInput, 0, len(matched))
		for _, item := range matched {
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
			c.JSON(http.StatusInternalServerError, gin.H{"message": "保存 Emby 同步结果失败"})
			return
		}
		splitter := processor.GetSeasonSplitterInstance()
		for _, id := range summary.AffectedIDs {
			splitter.InvalidateCache(id)
		}
		items, _ := bypass.List()
		logger.Info("Emby 剧集组全量同步完成: 扫描=%d, 命中=%d, 新增=%d, 更新=%d, 移除=%d",
			scanned, len(matched), summary.Added, summary.Updated, summary.Removed)
		c.JSON(http.StatusOK, gin.H{
			"scanned_series":         scanned,
			"matched_episode_groups": len(matched),
			"added":                  summary.Added,
			"updated":                summary.Updated,
			"removed":                summary.Removed,
			"count":                  len(items),
			"items":                  items,
		})
	})
	group.GET("/emby/search", func(c *gin.Context) {
		if !emby.Configured() {
			c.JSON(http.StatusBadRequest, gin.H{"message": "Emby 未配置，请在环境变量中设置 EMBY_URL 和 EMBY_API_KEY"})
			return
		}
		query := strings.TrimSpace(c.Query("q"))
		if query == "" {
			c.JSON(http.StatusOK, gin.H{"items": []any{}})
			return
		}
		results, err := emby.GetClient().SearchSeries(c.Request.Context(), query, 20)
		if err != nil {
			c.JSON(http.StatusBadGateway, gin.H{"message": "搜索 Emby 剧集失败: " + err.Error()})
			return
		}
		type searchItem struct {
			emby.SeriesStatus
			Bypassed bool `json:"bypassed"`
		}
		items := make([]searchItem, 0, len(results))
		for _, r := range results {
			items = append(items, searchItem{
				SeriesStatus: r,
				Bypassed:     bypass.IsBypassed(r.TMDBID),
			})
		}
		c.JSON(http.StatusOK, gin.H{"items": items})
	})
	group.GET("/upstreams", func(c *gin.Context) {
		select {
		case probeGate <- struct{}{}:
			defer func() { <-probeGate }()
		default:
			c.JSON(429, gin.H{"message": "probe in progress"})
			return
		}
		cfg := config.AppSettings
		targets := []struct {
			name, address string
			proxy         bool
		}{
			{"tmdb", strings.TrimRight(cfg.TmdbAPIURL, "/") + "/3/configuration", true},
			{"tvdb", strings.TrimRight(cfg.TVDBAPIURL, "/") + "/languages", true},
			{"bangumi", strings.TrimRight(cfg.BangumiAPIURL, "/") + "/v0/subjects/1", cfg.BangumiUseProxy},
		}
		results := make([]upstreamStatus, len(targets))
		var wg sync.WaitGroup
		for i, target := range targets {
			wg.Add(1)
			go func(i int, name, address string, useProxy bool) {
				defer wg.Done()
				proxy := ""
				if useProxy {
					proxy = cfg.Proxy
				}
				results[i] = probeUpstream(c.Request.Context(), name, address, proxy)
			}(i, target.name, target.address, target.proxy)
		}
		wg.Wait()
		c.JSON(200, gin.H{"checked_at": time.Now().UTC().Format(time.RFC3339), "items": results})
	})
}

func parsePositiveTMDBID(c *gin.Context) (int, bool) {
	raw := c.Param("tmdb_id")
	tmdbID, err := strconv.Atoi(raw)
	if err != nil || tmdbID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"message": "invalid tmdb_id"})
		return 0, false
	}
	return tmdbID, true
}

func managementAuth(c *gin.Context) {
	token := config.AppSettings.ManagementToken
	if token == "" {
		c.Next()
		return
	}
	header := c.GetHeader("Authorization")
	provided := strings.TrimPrefix(header, "Bearer ")
	if !strings.HasPrefix(header, "Bearer ") || subtle.ConstantTimeCompare([]byte(token), []byte(provided)) != 1 {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"message": "management token required"})
		return
	}
	c.Next()
}

// 不携带上游凭据：401/403 代表网络可达但尚未验证业务/认证可用。
func probeUpstream(parent context.Context, name, address, proxy string) upstreamStatus {
	result := upstreamStatus{Name: name}
	begin := time.Now()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	if proxy != "" {
		parsed, err := url.Parse(proxy)
		if err != nil || parsed.Host == "" {
			result.Message = "invalid proxy configuration"
			return result
		}
		transport.Proxy = http.ProxyURL(parsed)
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		result.Message = "invalid upstream address"
		return result
	}
	// Client.Do 会根据 URL.User 自动添加 Basic Authorization，探测必须去除它。
	// PROXY 的用户信息仍由 Transport 使用，只用于所配置的代理。
	req.URL.User = nil
	req.Header.Set("User-Agent", "CureTMDbAnime-health/1")
	client := &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(req)
	result.LatencyMS = time.Since(begin).Milliseconds()
	if err != nil {
		result.Message = "connection failed or timed out"
		return result
	}
	defer response.Body.Close()
	result.Reachable = true
	result.StatusCode = response.StatusCode
	result.Available = response.StatusCode >= 200 && response.StatusCode < 300
	switch {
	case result.Available:
		result.Message = "endpoint available (not a full business check)"
	case response.StatusCode == 401 || response.StatusCode == 403:
		result.Message = "reachable; upstream authentication/permission not verified"
	default:
		result.Message = "reachable; upstream returned non-success status"
	}
	return result
}
