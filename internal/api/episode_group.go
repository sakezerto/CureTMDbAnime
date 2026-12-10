package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/logger"
	"curetmdbanime/internal/net"
	"curetmdbanime/internal/processor"
)

const episodeGroupPathPrefix = "/3/tv/episode_group/"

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

func shouldBypassCureTMDb(tmdbID int) bool {
	return config.AppSettings.EpisodeGroupBypass && bypass.IsBypassed(tmdbID)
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
	for _, showID := range showIDs {
		splitter.InvalidateCache(showID)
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
