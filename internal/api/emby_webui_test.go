package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/emby"
	"curetmdbanime/internal/processor"
	"github.com/gin-gonic/gin"
)

func TestEmbyRealTimeAutoBypassAndAutoRestore(t *testing.T) {
	oldSettings, oldWriter := config.AppSettings, gin.DefaultWriter
	gin.DefaultWriter = io.Discard
	t.Cleanup(func() {
		config.AppSettings = oldSettings
		gin.DefaultWriter = oldWriter
		bypass.Close()
		emby.GetClient().FlushCache()
		processor.GetSeasonSplitterInstance().GetLogicCache().Flush()
	})

	dataDir := t.TempDir()
	if err := bypass.Initialize(dataDir); err != nil {
		t.Fatal(err)
	}

	const showID = 209867
	const manualShowID = 777

	var mu sync.Mutex
	embyGroupID := "5eb730dfca7ec6001f7beb51"

	embyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Emby-Token") != "emby-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		currentGroup := embyGroupID
		mu.Unlock()

		q := r.URL.Query()
		switch {
		case q.Get("AnyProviderIdEquals") == "tmdb.209867":
			providers := map[string]string{"Tmdb": "209867"}
			if currentGroup != "" {
				providers["TmdbEpisodeGroup"] = currentGroup
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "1", "Name": "葬送的芙莉莲", "ProviderIds": providers},
				},
			})
		case q.Get("AnyProviderIdEquals") == "tmdb.777":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "2", "Name": "手动固定番", "ProviderIds": map[string]string{"Tmdb": "777"}},
				},
			})
		case q.Get("SearchTerm") == "芙莉莲":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "1", "Name": "葬送的芙莉莲", "ProviderIds": map[string]string{"Tmdb": "209867", "TmdbEpisodeGroup": currentGroup}},
				},
			})
		default:
			items := []map[string]any{
				{"Id": "2", "Name": "手动固定番", "ProviderIds": map[string]string{"Tmdb": "777"}},
			}
			if currentGroup != "" {
				items = append(items, map[string]any{
					"Id":          "1",
					"Name":        "葬送的芙莉莲",
					"ProviderIds": map[string]string{"Tmdb": "209867", "TmdbEpisodeGroup": currentGroup},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": items})
		}
	}))
	defer embyServer.Close()

	tmdbServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Raw-TMDB", "1")
		switch r.URL.Path {
		case "/3/tv/209867":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                 showID,
				"name":               "葬送的芙莉莲",
				"number_of_seasons":  1,
				"number_of_episodes": 3,
				"seasons": []map[string]any{
					{"id": 1, "season_number": 1, "episode_count": 3, "name": "S1", "air_date": "2023-09-29"},
				},
			})
		case "/3/tv/777":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                 manualShowID,
				"name":               "手动固定番",
				"number_of_seasons":  1,
				"number_of_episodes": 3,
				"seasons": []map[string]any{
					{"id": 1, "season_number": 1, "episode_count": 3, "name": "S1", "air_date": "2023-09-29"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer tmdbServer.Close()

	config.AppSettings.TmdbAPIURL = tmdbServer.URL
	config.AppSettings.Proxy = ""
	config.AppSettings.CureSource = ""
	config.AppSettings.DataDir = dataDir
	config.AppSettings.EpisodeGroupBypass = true
	config.AppSettings.EmbyURL = embyServer.URL
	config.AppSettings.EmbyAPIKey = "emby-token"
	config.AppSettings.EmbyCacheSec = 10
	config.AppSettings.ManagementToken = "secret-tok"

	emby.GetClient().FlushCache()
	router := SetupRouter()

	// 1. 首次请求 /cache/mapping/209867（MoviePilot CTMDbA 插件）和 /3/tv/209867：
	// 尚未收到过 episode_group 请求，且 CureTMDb 已有虚拟分季缓存；
	// 应实时查 Emby 并直接跳过 CureTMDb，返回空映射并直通 TMDB。
	seedTestLogicSeries(showID)
	wMappingFirst := httptest.NewRecorder()
	router.ServeHTTP(wMappingFirst, httptest.NewRequest(http.MethodGet, "/cache/mapping/209867", nil))
	if wMappingFirst.Code != http.StatusOK || strings.TrimSpace(wMappingFirst.Body.String()) != "{}" || wMappingFirst.Header().Get(HeaderCureTMDbBypass) != "true" {
		t.Fatalf("first /cache/mapping/209867 should return empty with bypass header via Emby sync: code=%d headers=%v body=%s", wMappingFirst.Code, wMappingFirst.Header(), wMappingFirst.Body.String())
	}
	wFirst := httptest.NewRecorder()
	router.ServeHTTP(wFirst, httptest.NewRequest(http.MethodGet, "/3/tv/209867?api_key=k", nil))
	if wFirst.Code != http.StatusOK || wFirst.Header().Get("X-Raw-TMDB") != "1" || wFirst.Header().Get(HeaderCureTMDbBypass) != "true" {
		t.Fatalf("first /3/tv/209867 should immediately bypass via Emby: code=%d headers=%v body=%s", wFirst.Code, wFirst.Header(), wFirst.Body.String())
	}
	rec, ok := bypass.Get(showID)
	if !ok || rec.ShowName != "葬送的芙莉莲" || rec.EpisodeGroupID != "5eb730dfca7ec6001f7beb51" || rec.Source != bypass.SourceEmby {
		t.Fatalf("unexpected bypass record synced from Emby: ok=%v rec=%+v", ok, rec)
	}

	// 2. 手动固定 777 后，即使 Emby 中 777 没有剧集组，也不应被自动删除。
	seedTestLogicSeries(manualShowID)
	reqPut := httptest.NewRequest(http.MethodPut, "/management/episode-groups/777", bytes.NewBufferString(`{"show_name":"手动固定番"}`))
	reqPut.Header.Set("Authorization", "Bearer secret-tok")
	wPut := httptest.NewRecorder()
	router.ServeHTTP(wPut, reqPut)
	if wPut.Code != http.StatusOK {
		t.Fatalf("manual PUT failed: %d %s", wPut.Code, wPut.Body.String())
	}
	wManual := httptest.NewRecorder()
	router.ServeHTTP(wManual, httptest.NewRequest(http.MethodGet, "/3/tv/777?api_key=k", nil))
	if wManual.Code != http.StatusOK || wManual.Header().Get("X-Raw-TMDB") != "1" || wManual.Header().Get(HeaderCureTMDbBypass) != "true" || !bypass.IsBypassed(manualShowID) {
		t.Fatalf("manual bypass should not be removed by Emby lookup: code=%d headers=%v", wManual.Code, wManual.Header())
	}

	// 3. 在 Emby 中清空 209867 的剧集组后，再次请求 /3/tv/209867 和 /cache/mapping/209867 应自动移除跳过并恢复 CureTMDb！
	mu.Lock()
	embyGroupID = ""
	mu.Unlock()
	emby.GetClient().FlushCache()
	seedTestLogicSeries(showID)

	wRestored := httptest.NewRecorder()
	router.ServeHTTP(wRestored, httptest.NewRequest(http.MethodGet, "/3/tv/209867?api_key=k", nil))
	var restoredShow map[string]any
	if err := json.Unmarshal(wRestored.Body.Bytes(), &restoredShow); err != nil || int(restoredShow["number_of_seasons"].(float64)) != 2 || wRestored.Header().Get(HeaderCureTMDbBypass) != "" {
		t.Fatalf("clearing episode group in Emby should auto-restore CureTMDb without bypass header: code=%d headers=%v body=%s", wRestored.Code, wRestored.Header(), wRestored.Body.String())
	}
	wMappingRestored := httptest.NewRecorder()
	router.ServeHTTP(wMappingRestored, httptest.NewRequest(http.MethodGet, "/cache/mapping/209867", nil))
	if wMappingRestored.Code != http.StatusOK || strings.TrimSpace(wMappingRestored.Body.String()) == "{}" || wMappingRestored.Header().Get(HeaderCureTMDbBypass) != "" {
		t.Fatalf("clearing episode group in Emby should restore /cache/mapping/209867 without bypass header: code=%d headers=%v body=%s", wMappingRestored.Code, wMappingRestored.Header(), wMappingRestored.Body.String())
	}
	if bypass.IsBypassed(showID) {
		t.Fatal("showID should have been auto-removed from bypass store")
	}

	// 4. 在 Emby 中重新加上剧集组，测试 POST /management/emby/sync 和 GET /management/emby/search。
	mu.Lock()
	embyGroupID = "66aabbccddeeff0011223344"
	mu.Unlock()

	reqSync := httptest.NewRequest(http.MethodPost, "/management/emby/sync", nil)
	reqSync.Header.Set("Authorization", "Bearer secret-tok")
	wSync := httptest.NewRecorder()
	router.ServeHTTP(wSync, reqSync)
	if wSync.Code != http.StatusOK || !bypass.IsBypassed(showID) || !bypass.IsBypassed(manualShowID) {
		t.Fatalf("emby sync failed: code=%d body=%s", wSync.Code, wSync.Body.String())
	}

	reqSearch := httptest.NewRequest(http.MethodGet, "/management/emby/search?q=%E8%8A%99%E8%8E%89%E8%8E%B2", nil)
	reqSearch.Header.Set("Authorization", "Bearer secret-tok")
	wSearch := httptest.NewRecorder()
	router.ServeHTTP(wSearch, reqSearch)
	if wSearch.Code != http.StatusOK || !strings.Contains(wSearch.Body.String(), `"bypassed":true`) || !strings.Contains(wSearch.Body.String(), "葬送的芙莉莲") {
		t.Fatalf("emby search failed: code=%d body=%s", wSearch.Code, wSearch.Body.String())
	}

	// 5. 未带令牌调用 /management/emby/sync 返回 401。
	wNoAuth := httptest.NewRecorder()
	router.ServeHTTP(wNoAuth, httptest.NewRequest(http.MethodPost, "/management/emby/sync", nil))
	if wNoAuth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated emby sync, got %d", wNoAuth.Code)
	}
}

func TestWebUIRoutesAndOpportunisticShowNameCapture(t *testing.T) {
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
		if r.URL.Path == "/" {
			t.Error("root path should serve embedded Web UI instead of proxying to TMDB")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/3/tv/episode_group/eg-abc":
			_, _ = w.Write([]byte(`{"id":"eg-abc","name":"Netflix Order","groups":[{"episodes":[{"show_id":85937}]}]}`))
		case "/3/tv/85937":
			_, _ = w.Write([]byte(`{"id":85937,"name":"鬼灭之刃","number_of_seasons":1}`))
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
	config.AppSettings.EmbyURL = ""
	config.AppSettings.EmbyAPIKey = ""

	router := SetupRouter()

	// Web 控制台在 / 和 /ui 均正常返回 HTML。
	for _, path := range []string{"/", "/ui"} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK || !strings.Contains(w.Header().Get("Content-Type"), "text/html") || !strings.Contains(w.Body.String(), "CureTMDbAnime 控制台") {
			t.Fatalf("unexpected Web UI response for %s: code=%d ct=%q", path, w.Code, w.Header().Get("Content-Type"))
		}
	}

	// 未配置 Emby 时，先拦截剧集组记录 85937（无剧名），随后透传 /3/tv/85937 自动补全剧名「鬼灭之刃」。
	wEG := httptest.NewRecorder()
	router.ServeHTTP(wEG, httptest.NewRequest(http.MethodGet, "/3/tv/episode_group/eg-abc?api_key=k", nil))
	if wEG.Code != http.StatusOK || !bypass.IsBypassed(85937) {
		t.Fatalf("episode_group intercept failed: %d", wEG.Code)
	}
	wTV := httptest.NewRecorder()
	router.ServeHTTP(wTV, httptest.NewRequest(http.MethodGet, "/3/tv/85937?api_key=k", nil))
	if wTV.Code != http.StatusOK {
		t.Fatalf("tv passthrough failed: %d", wTV.Code)
	}
	rec, ok := bypass.Get(85937)
	if !ok || rec.ShowName != "鬼灭之刃" || rec.GroupName != "Netflix Order" {
		t.Fatalf("expected opportunistic ShowName capture, got ok=%v rec=%+v", ok, rec)
	}
}
