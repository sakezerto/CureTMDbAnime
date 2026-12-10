package api

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/logger"
	"curetmdbanime/internal/model"
	"curetmdbanime/internal/processor"
)

func GetLogic(tmdbID int) *model.LogicSeries {
	return processor.GetSeasonSplitterInstance().MappingSnapshot(tmdbID)
}

// 注册缓存 API 路由
func RegisterCacheRoutes(routerGroup *gin.RouterGroup) {
	routerGroup.GET("/mapping/:tmdb_id", func(ginContext *gin.Context) {
		GetSeriesMappings(ginContext)
	})
}

// 获取指定 TMDB ID 的整剧集数映射
func GetSeriesMappings(ginContext *gin.Context) {
	tmdbIDStr := ginContext.Param("tmdb_id")

	tmdbID, err := strconv.Atoi(tmdbIDStr)
	if err != nil {
		handleError(ginContext, model.NewServiceError(http.StatusBadRequest, fmt.Sprintf("无效的 TMDB ID=%s", tmdbIDStr), err))
		return
	}

	response := map[string]map[string]model.IntPair{}
	episodeGroupID := strings.TrimSpace(ginContext.Query("episode_group"))
	if episodeGroupID != "" {
		ginContext.Header(HeaderCureTMDbBypass, "true")
		ginContext.Header(HeaderCureTMDbEpisodeGroup, episodeGroupID)
		if mappings, ok := bypass.GetGroupMapping(episodeGroupID, tmdbID); ok {
			ginContext.Header(HeaderCureTMDbMappingSource, "episode_group")
			logger.Debug("命中剧集组安全逐集映射缓存: tmdbID=%d, groupID=%s", tmdbID, episodeGroupID)
			ginContext.JSON(http.StatusOK, mappings)
			return
		}
		logger.Debug("剧集组映射缓存未命中，返回空映射交由插件按剧集组上下文推断: tmdbID=%d, groupID=%s", tmdbID, episodeGroupID)
		ginContext.JSON(http.StatusOK, response)
		return
	}

	if resolveBypassForRequest(ginContext.Request.Context(), tmdbID) {
		logger.Debug("剧集已记录剧集组，跳过 CureTMDb 映射返回: tmdbID=%d", tmdbID)
		setBypassResponseHeaders(ginContext, tmdbID)
		ginContext.JSON(http.StatusOK, response)
		return
	}
	if cachedLogic := GetLogic(tmdbID); cachedLogic != nil {
		for source, target := range cachedLogic.OrgMap() {
			seasonKey := strconv.Itoa(source.Season)
			episodeKey := strconv.Itoa(source.Episode)
			if _, ok := response[seasonKey]; !ok {
				response[seasonKey] = map[string]model.IntPair{}
			}
			response[seasonKey][episodeKey] = target
		}
	} else {
		logger.Debug("缓存映射未命中: tmdbID=%d", tmdbID)
	}

	ginContext.JSON(http.StatusOK, response)
}
