package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/model"
	"curetmdbanime/internal/processor"
	"github.com/gin-gonic/gin"
)

func seedTestLogicSeries(tmdbID int) {
	one := 1
	two := 2
	three := 3
	airDate := "2024-01-01"
	name := "Virtual Season 2"
	logic := &model.LogicSeries{
		Seasons: []*model.LogicSeason{
			{
				SeasonNumber: 1,
				Name:         &name,
				AirDate:      &airDate,
				EpisodesMap: map[int]*model.EpisodeMap{
					1: {Type: "tv", SeasonNumber: &one, EpisodeNumber: &one},
					2: {Type: "tv", SeasonNumber: &one, EpisodeNumber: &two},
				},
			},
			{
				SeasonNumber: 2,
				Name:         &name,
				AirDate:      &airDate,
				EpisodesMap: map[int]*model.EpisodeMap{
					1: {Type: "tv", SeasonNumber: &one, EpisodeNumber: &three},
				},
			},
		},
	}
	splitter := processor.GetSeasonSplitterInstance()
	splitter.GetLogicCache().SetDefault("logic_series_"+itoa(tmdbID), logic)
}

func itoa(v int) string {
	return json.Number(strings.TrimSpace(string(mustJSON(v)))).String()
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestEpisodeGroupInterceptRecordsAndBypassesCureTMDb(t *testing.T) {
	oldSettings, oldWriter := config.AppSettings, gin.DefaultWriter
	gin.DefaultWriter = io.Discard
	t.Cleanup(func() {
		config.AppSettings = oldSettings
		gin.DefaultWriter = oldWriter
		bypass.Close()
		processor.GetSeasonSplitterInstance().GetLogicCache().Flush()
	})

	dataDir := t.TempDir()
	if err := bypass.Initialize(dataDir); err != nil {
		t.Fatalf("bypass.Initialize failed: %v", err)
	}

	const showID = 209867
	const otherShowID = 99999
	const groupID = "5acf93e60e0a26346d0000ce"

	var lastTVQuery string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/3/tv/episode_group/" + groupID:
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("X-Upstream-Tag", "tmdb-eg")
			payload := map[string]any{
				"id":          groupID,
				"name":        "BD 分季顺序",
				"group_count": 1,
				"groups": []map[string]any{
					{
						"id":    "grp-1",
						"name":  "Season 1",
						"order": 1,
						"episodes": []map[string]any{
							{"id": 1001, "season_number": 1, "episode_number": 1, "show_id": showID},
							{"id": 1002, "season_number": 1, "episode_number": 2, "show_id": showID},
						},
					},
				},
			}
			// 如果上游返回 gzip，验证代理仍可解析并正常透传。
			if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
				w.Header().Set("Content-Encoding", "gzip")
				gz := gzip.NewWriter(w)
				_ = json.NewEncoder(gz).Encode(payload)
				_ = gz.Close()
				return
			}
			_ = json.NewEncoder(w).Encode(payload)
		case "/3/tv/209867":
			lastTVQuery = r.URL.RawQuery
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Raw-Upstream", "true")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                 showID,
				"name":               "原始番剧名",
				"number_of_seasons":  1,
				"number_of_episodes": 3,
				"raw_passthrough":    "untouched",
				"seasons": []map[string]any{
					{"id": 1, "season_number": 1, "episode_count": 3, "name": "Season 1", "air_date": "2023-09-29"},
				},
			})
		case "/3/tv/209867/season/1":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Raw-Upstream", "true")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":            1,
				"season_number": 1,
				"name":          "原始第 1 季",
				"episodes": []map[string]any{
					{"episode_number": 1, "season_number": 1, "name": "E1"},
					{"episode_number": 2, "season_number": 1, "name": "E2"},
					{"episode_number": 3, "season_number": 1, "name": "E3"},
				},
			})
		case "/3/tv/209867/season/1/episode/3":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Raw-Upstream", "true")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"season_number":  1,
				"episode_number": 3,
				"name":           "原始第 1 季第 3 集",
			})
		case "/3/tv/209867/episode_groups":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":      showID,
				"results": []map[string]any{{"id": groupID, "name": "BD 分季顺序"}},
			})
		case "/3/tv/99999":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                 otherShowID,
				"name":               "未跳过番剧",
				"number_of_seasons":  1,
				"number_of_episodes": 3,
				"seasons": []map[string]any{
					{"id": 1, "season_number": 1, "episode_count": 3, "name": "Season 1", "air_date": "2023-09-29"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"status_code":34,"status_message":"not found"}`))
		}
	}))
	defer upstream.Close()

	config.AppSettings.TmdbAPIURL = upstream.URL
	config.AppSettings.Proxy = ""
	config.AppSettings.CureSource = ""
	config.AppSettings.DataDir = dataDir
	config.AppSettings.EpisodeGroupBypass = true
	config.AppSettings.ManagementToken = "mgmt-secret"

	router := SetupRouter()

	// 预先写入两部剧的虚拟分季缓存，模拟已被 CureTMDb 接管的状态。
	seedTestLogicSeries(showID)
	seedTestLogicSeries(otherShowID)

	// 1. 请求 /episode_groups（仅列出剧集组）不应触发跳过记录。
	wListGroups := httptest.NewRecorder()
	router.ServeHTTP(wListGroups, httptest.NewRequest(http.MethodGet, "/3/tv/209867/episode_groups?api_key=k", nil))
	if wListGroups.Code != http.StatusOK || bypass.IsBypassed(showID) {
		t.Fatalf("listing episode_groups must not record bypass: status=%d bypassed=%v", wListGroups.Code, bypass.IsBypassed(showID))
	}

	// 2. 跳过前，/3/tv/209867 会被 CureTMDb 重写为 2 季。
	wBefore := httptest.NewRecorder()
	router.ServeHTTP(wBefore, httptest.NewRequest(http.MethodGet, "/3/tv/209867?api_key=k", nil))
	if wBefore.Code != http.StatusOK {
		t.Fatalf("before bypass status=%d body=%s", wBefore.Code, wBefore.Body.String())
	}
	var beforeShow map[string]any
	if err := json.Unmarshal(wBefore.Body.Bytes(), &beforeShow); err != nil {
		t.Fatal(err)
	}
	if int(beforeShow["number_of_seasons"].(float64)) != 2 {
		t.Fatalf("expected CureTMDb to rewrite show to 2 seasons before bypass, got %v", beforeShow["number_of_seasons"])
	}

	// 3. 拦截 GET /3/tv/episode_group/{group_id}（客户端带 Accept-Encoding: gzip, br）。
	reqEG := httptest.NewRequest(http.MethodGet, "/3/tv/episode_group/"+groupID+"?api_key=k&language=zh-CN", nil)
	reqEG.Header.Set("Accept-Encoding", "gzip, br")
	wEG := httptest.NewRecorder()
	router.ServeHTTP(wEG, reqEG)
	if wEG.Code != http.StatusOK {
		t.Fatalf("episode_group proxy failed: status=%d body=%s", wEG.Code, wEG.Body.String())
	}
	if wEG.Header().Get("X-Upstream-Tag") != "tmdb-eg" {
		t.Fatalf("missing upstream response header: %v", wEG.Header())
	}
	var egResp map[string]any
	if err := json.Unmarshal(wEG.Body.Bytes(), &egResp); err != nil || egResp["id"] != groupID {
		t.Fatalf("episode_group body altered or unreadable: err=%v body=%s", err, wEG.Body.String())
	}
	if !bypass.IsBypassed(showID) {
		t.Fatal("showID should be recorded in bypass store after episode_group request")
	}
	if _, found := processor.GetSeasonSplitterInstance().CachedLogicSeries(showID); found {
		t.Fatal("existing CureTMDb logic cache should be invalidated after recording bypass")
	}
	if _, err := os.Stat(filepath.Join(dataDir, "episode_group_bypass.json")); err != nil {
		t.Fatalf("bypass persistence file not created: %v", err)
	}

	// 4. 跳过后，/3/tv/209867、/season/1、/season/1/episode/3 均应直通上游且保持原始结构。
	wAfterTV := httptest.NewRecorder()
	router.ServeHTTP(wAfterTV, httptest.NewRequest(http.MethodGet, "/3/tv/209867?api_key=k&language=zh-CN", nil))
	if wAfterTV.Code != http.StatusOK || wAfterTV.Header().Get("X-Raw-Upstream") != "true" {
		t.Fatalf("expected raw upstream passthrough for TV detail: status=%d headers=%v", wAfterTV.Code, wAfterTV.Header())
	}
	if strings.Contains(lastTVQuery, "append_to_response=external_ids") {
		t.Fatalf("bypassed TV request should not inject append_to_response: %q", lastTVQuery)
	}
	var afterShow map[string]any
	if err := json.Unmarshal(wAfterTV.Body.Bytes(), &afterShow); err != nil {
		t.Fatal(err)
	}
	if int(afterShow["number_of_seasons"].(float64)) != 1 || afterShow["raw_passthrough"] != "untouched" {
		t.Fatalf("expected untouched upstream show after bypass, got %+v", afterShow)
	}

	wAfterSeason := httptest.NewRecorder()
	router.ServeHTTP(wAfterSeason, httptest.NewRequest(http.MethodGet, "/3/tv/209867/season/1?api_key=k", nil))
	if wAfterSeason.Code != http.StatusOK || wAfterSeason.Header().Get("X-Raw-Upstream") != "true" {
		t.Fatalf("expected raw upstream passthrough for season detail: status=%d", wAfterSeason.Code)
	}
	var afterSeason map[string]any
	if err := json.Unmarshal(wAfterSeason.Body.Bytes(), &afterSeason); err != nil {
		t.Fatal(err)
	}
	if len(afterSeason["episodes"].([]any)) != 3 {
		t.Fatalf("expected raw 3 episodes in season 1 after bypass, got %+v", afterSeason["episodes"])
	}

	wAfterEp := httptest.NewRecorder()
	router.ServeHTTP(wAfterEp, httptest.NewRequest(http.MethodGet, "/3/tv/209867/season/1/episode/3?api_key=k", nil))
	if wAfterEp.Code != http.StatusOK || wAfterEp.Header().Get("X-Raw-Upstream") != "true" || !strings.Contains(wAfterEp.Body.String(), "原始第 1 季第 3 集") {
		t.Fatalf("expected raw upstream passthrough for episode detail: status=%d body=%s", wAfterEp.Code, wAfterEp.Body.String())
	}

	// /cache/mapping/209867 应返回空对象。
	wCache := httptest.NewRecorder()
	router.ServeHTTP(wCache, httptest.NewRequest(http.MethodGet, "/cache/mapping/209867", nil))
	if wCache.Code != http.StatusOK || strings.TrimSpace(wCache.Body.String()) != "{}" {
		t.Fatalf("expected empty mapping cache for bypassed show, got %d %s", wCache.Code, wCache.Body.String())
	}

	// 5. 其他未请求剧集组的剧集（99999）不受影响，仍走 CureTMDb 虚拟分季。
	wOther := httptest.NewRecorder()
	router.ServeHTTP(wOther, httptest.NewRequest(http.MethodGet, "/3/tv/99999?api_key=k", nil))
	var otherShow map[string]any
	if err := json.Unmarshal(wOther.Body.Bytes(), &otherShow); err != nil || int(otherShow["number_of_seasons"].(float64)) != 2 {
		t.Fatalf("non-bypassed show should still use CureTMDb: status=%d body=%s", wOther.Code, wOther.Body.String())
	}

	// 6. 管理接口验证：鉴权、列表、单条、手动新增、删除后恢复接管、405 边界。
	wNoAuth := httptest.NewRecorder()
	router.ServeHTTP(wNoAuth, httptest.NewRequest(http.MethodGet, "/management/episode-groups", nil))
	if wNoAuth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", wNoAuth.Code)
	}

	reqList := httptest.NewRequest(http.MethodGet, "/management/episode-groups", nil)
	reqList.Header.Set("Authorization", "Bearer mgmt-secret")
	wList := httptest.NewRecorder()
	router.ServeHTTP(wList, reqList)
	if wList.Code != http.StatusOK || !strings.Contains(wList.Body.String(), groupID) {
		t.Fatalf("unexpected management list response: %d %s", wList.Code, wList.Body.String())
	}

	// 不支持的方法必须返回 405，不转发上游。
	reqBadMethod := httptest.NewRequest(http.MethodPost, "/management/episode-groups/209867", nil)
	reqBadMethod.Header.Set("Authorization", "Bearer mgmt-secret")
	wBadMethod := httptest.NewRecorder()
	router.ServeHTTP(wBadMethod, reqBadMethod)
	if wBadMethod.Code != http.StatusMethodNotAllowed || !strings.Contains(wBadMethod.Header().Get("Allow"), http.MethodDelete) {
		t.Fatalf("expected 405 with Allow header, got %d allow=%q", wBadMethod.Code, wBadMethod.Header().Get("Allow"))
	}

	// 手动 PUT 新增跳过记录。
	reqPut := httptest.NewRequest(http.MethodPut, "/management/episode-groups/777", bytes.NewBufferString(`{"episode_group_id":"manual-grp","group_name":"Manual"}`))
	reqPut.Header.Set("Authorization", "Bearer mgmt-secret")
	wPut := httptest.NewRecorder()
	router.ServeHTTP(wPut, reqPut)
	if wPut.Code != http.StatusOK || !bypass.IsBypassed(777) {
		t.Fatalf("manual PUT failed: %d %s", wPut.Code, wPut.Body.String())
	}

	// DELETE 移除 209867 后，恢复 CureTMDb 接管。
	reqDel := httptest.NewRequest(http.MethodDelete, "/management/episode-groups/209867", nil)
	reqDel.Header.Set("Authorization", "Bearer mgmt-secret")
	wDel := httptest.NewRecorder()
	router.ServeHTTP(wDel, reqDel)
	if wDel.Code != http.StatusOK || bypass.IsBypassed(showID) {
		t.Fatalf("DELETE bypass failed: %d %s", wDel.Code, wDel.Body.String())
	}
	seedTestLogicSeries(showID)
	wRestored := httptest.NewRecorder()
	router.ServeHTTP(wRestored, httptest.NewRequest(http.MethodGet, "/3/tv/209867?api_key=k", nil))
	var restoredShow map[string]any
	if err := json.Unmarshal(wRestored.Body.Bytes(), &restoredShow); err != nil || int(restoredShow["number_of_seasons"].(float64)) != 2 {
		t.Fatalf("expected CureTMDb to resume rewriting after DELETE: status=%d body=%s", wRestored.Code, wRestored.Body.String())
	}
}

func TestEpisodeGroupEdgeCasesAndDisableToggle(t *testing.T) {
	oldSettings, oldWriter := config.AppSettings, gin.DefaultWriter
	gin.DefaultWriter = io.Discard
	t.Cleanup(func() {
		config.AppSettings = oldSettings
		gin.DefaultWriter = oldWriter
		bypass.Close()
		processor.GetSeasonSplitterInstance().GetLogicCache().Flush()
	})

	dataDir := t.TempDir()
	if err := bypass.Initialize(dataDir); err != nil {
		t.Fatal(err)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/3/tv/episode_group/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"status_code":34,"status_message":"The resource you requested could not be found."}`))
		case "/3/tv/episode_group/empty":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"empty","name":"Empty Group","groups":[]}`))
		case "/3/tv/episode_group/valid":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"valid","name":"Arc Order","groups":[{"episodes":[{"show_id":555}]}]}`))
		case "/3/tv/555":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":555,"name":"Show 555","number_of_seasons":1,"number_of_episodes":3,"seasons":[{"id":1,"season_number":1,"episode_count":3,"name":"S1","air_date":"2024-01-01"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	config.AppSettings.TmdbAPIURL = upstream.URL
	config.AppSettings.Proxy = ""
	config.AppSettings.CureSource = ""
	config.AppSettings.DataDir = dataDir
	config.AppSettings.EpisodeGroupBypass = true

	router := SetupRouter()

	// 上游 404 不记录。
	w404 := httptest.NewRecorder()
	router.ServeHTTP(w404, httptest.NewRequest(http.MethodGet, "/3/tv/episode_group/missing?api_key=k", nil))
	if w404.Code != http.StatusNotFound || bypass.Count() != 0 {
		t.Fatalf("404 episode group should not record: code=%d count=%d", w404.Code, bypass.Count())
	}

	// 空剧集组不记录但正常返回 200。
	wEmpty := httptest.NewRecorder()
	router.ServeHTTP(wEmpty, httptest.NewRequest(http.MethodGet, "/3/tv/episode_group/empty?api_key=k", nil))
	if wEmpty.Code != http.StatusOK || bypass.Count() != 0 {
		t.Fatalf("empty episode group should not record: code=%d count=%d", wEmpty.Code, bypass.Count())
	}

	// 关闭开关后，请求 valid 不应记录。
	config.AppSettings.EpisodeGroupBypass = false
	wDisabled := httptest.NewRecorder()
	router.ServeHTTP(wDisabled, httptest.NewRequest(http.MethodGet, "/3/tv/episode_group/valid?api_key=k", nil))
	if wDisabled.Code != http.StatusOK || bypass.IsBypassed(555) {
		t.Fatalf("disabled toggle should not record: code=%d bypassed=%v", wDisabled.Code, bypass.IsBypassed(555))
	}

	// 手动记录 555，但在开关关闭时仍走 CureTMDb。
	if _, _, err := bypass.RecordBypass(555, "valid", "Arc Order"); err != nil {
		t.Fatal(err)
	}
	seedTestLogicSeries(555)
	wShowDisabled := httptest.NewRecorder()
	router.ServeHTTP(wShowDisabled, httptest.NewRequest(http.MethodGet, "/3/tv/555?api_key=k", nil))
	var showResp map[string]any
	if err := json.Unmarshal(wShowDisabled.Body.Bytes(), &showResp); err != nil || int(showResp["number_of_seasons"].(float64)) != 2 {
		t.Fatalf("disabled toggle should still rewrite with CureTMDb: status=%d body=%s", wShowDisabled.Code, wShowDisabled.Body.String())
	}
}

func TestEpisodeGroupSafeMappingAndCacheRoute(t *testing.T) {
	oldSettings, oldWriter := config.AppSettings, gin.DefaultWriter
	gin.DefaultWriter = io.Discard
	t.Cleanup(func() {
		config.AppSettings = oldSettings
		gin.DefaultWriter = oldWriter
		bypass.Close()
		processor.GetSeasonSplitterInstance().GetLogicCache().Flush()
	})

	dataDir := t.TempDir()
	if err := bypass.Initialize(dataDir); err != nil {
		t.Fatal(err)
	}

	// 场景：原 TMDB 有 S1(1..4) + S2(1..2) + 特别篇 S0E1；
	// 剧集组 G-SHIFT 将原 S1 拆为 G-S1(1..2) + G-S2(1..2)，将原 S2 顺延为 G-S3(1..2)，并把 S0E1 放到 G-S3E3。
	// 安全过滤规则：
	// - 原 (1,3)->(2,1)、(1,4)->(2,2)：(1,3)/(1,4) 不在 G 目标点中 -> 必须包含
	// - 原 (0,1)->(3,3)：特别篇不在常规 G 目标点中 -> 必须包含
	// - 原 (2,1)->(3,1)、(2,2)->(3,2)：(2,1)/(2,2) 已是 G-S2 的合法集点 -> 必须剔除，避免误改已按 G 命名的 S02E01！
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/3/tv/episode_group/eg-shift" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":   "eg-shift",
				"name": "3-Season Split",
				"groups": []map[string]any{
					{
						"order": 1,
						"episodes": []map[string]any{
							{"show_id": 888, "season_number": 1, "episode_number": 1, "order": 0},
							{"show_id": 888, "season_number": 1, "episode_number": 2, "order": 1},
						},
					},
					{
						"order": 2,
						"episodes": []map[string]any{
							{"show_id": 888, "season_number": 1, "episode_number": 3, "order": 0},
							{"show_id": 888, "season_number": 1, "episode_number": 4, "order": 1},
						},
					},
					{
						"order": 3,
						"episodes": []map[string]any{
							{"show_id": 888, "season_number": 2, "episode_number": 1, "order": 0},
							{"show_id": 888, "season_number": 2, "episode_number": 2, "order": 1},
							{"show_id": 888, "season_number": 0, "episode_number": 1, "order": 2},
						},
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer upstream.Close()

	config.AppSettings.TmdbAPIURL = upstream.URL
	config.AppSettings.Proxy = ""
	config.AppSettings.CureSource = ""
	config.AppSettings.DataDir = dataDir
	config.AppSettings.EpisodeGroupBypass = true
	config.AppSettings.EmbyURL = ""
	config.AppSettings.EmbyAPIKey = ""

	router := SetupRouter()

	// 1. 拦截剧集组请求后，自动提取并持久化安全逐集映射。
	wEG := httptest.NewRecorder()
	router.ServeHTTP(wEG, httptest.NewRequest(http.MethodGet, "/3/tv/episode_group/eg-shift?api_key=k", nil))
	if wEG.Code != http.StatusOK {
		t.Fatalf("episode_group proxy failed: %d", wEG.Code)
	}

	// 2. 重启模拟：Close + Initialize 后映射仍可从磁盘恢复。
	bypass.Close()
	if err := bypass.Initialize(dataDir); err != nil {
		t.Fatal(err)
	}

	// 3. 带 ?episode_group=eg-shift 请求 /cache/mapping/888，返回安全剧集组映射。
	wMapEG := httptest.NewRecorder()
	router.ServeHTTP(wMapEG, httptest.NewRequest(http.MethodGet, "/cache/mapping/888?episode_group=eg-shift", nil))
	if wMapEG.Code != http.StatusOK || wMapEG.Header().Get(HeaderCureTMDbBypass) != "true" || wMapEG.Header().Get(HeaderCureTMDbMappingSource) != "episode_group" {
		t.Fatalf("unexpected /cache/mapping?episode_group response: code=%d headers=%v body=%s", wMapEG.Code, wMapEG.Header(), wMapEG.Body.String())
	}
	var got map[string]map[string]model.IntPair
	if err := json.Unmarshal(wMapEG.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["1"]["3"] != (model.IntPair{Season: 2, Episode: 1}) || got["1"]["4"] != (model.IntPair{Season: 2, Episode: 2}) {
		t.Fatalf("expected (1,3)->(2,1) and (1,4)->(2,2), got %+v", got)
	}
	if got["0"]["1"] != (model.IntPair{Season: 3, Episode: 3}) {
		t.Fatalf("expected special (0,1)->(3,3), got %+v", got)
	}
	if _, exists := got["2"]; exists {
		t.Fatalf("colliding source season 2 should be excluded from safe mapping to avoid rewriting valid G-S2 torrents, got %+v", got)
	}

	// 4. 不带 episode_group 请求 /cache/mapping/888，返回空映射 + X-CureTMDb-Bypass: true（不下发 CureTMDb 映射）。
	wMapNoEG := httptest.NewRecorder()
	router.ServeHTTP(wMapNoEG, httptest.NewRequest(http.MethodGet, "/cache/mapping/888", nil))
	if wMapNoEG.Code != http.StatusOK || strings.TrimSpace(wMapNoEG.Body.String()) != "{}" || wMapNoEG.Header().Get(HeaderCureTMDbBypass) != "true" {
		t.Fatalf("expected empty mapping without episode_group param: code=%d headers=%v body=%s", wMapNoEG.Code, wMapNoEG.Header(), wMapNoEG.Body.String())
	}
}

