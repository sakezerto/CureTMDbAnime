package emby

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"curetmdbanime/internal/config"
)

func TestExtractEpisodeGroupFormats(t *testing.T) {
	cases := []struct {
		name      string
		item      embyItem
		wantHas   bool
		wantID    string
		wantGroup string
	}{
		{
			name:    "default empty",
			item:    embyItem{ProviderIds: map[string]string{"Tmdb": "100"}},
			wantHas: false,
		},
		{
			name:    "default aired display order",
			item:    embyItem{DisplayOrder: "Aired", ProviderIds: map[string]string{"Tmdb": "100"}},
			wantHas: false,
		},
		{
			name:    "StrmAssistant TmdbEpisodeGroup provider id",
			item:    embyItem{ProviderIds: map[string]string{"Tmdb": "100", "TmdbEpisodeGroup": "5eb730dfca7ec6001f7beb51"}},
			wantHas: true,
			wantID:  "5eb730dfca7ec6001f7beb51",
		},
		{
			name:    "EpisodeGroup provider id",
			item:    embyItem{ProviderIds: map[string]string{"Tmdb": "100", "EpisodeGroup": "66aabbccddeeff0011223344"}},
			wantHas: true,
			wantID:  "66aabbccddeeff0011223344",
		},
		{
			name:    "Emby 4.11 DisplayOrder hex id",
			item:    embyItem{DisplayOrder: "5acf93e60e0a26346d0000ce", ProviderIds: map[string]string{"Tmdb": "100"}},
			wantHas: true,
			wantID:  "5acf93e60e0a26346d0000ce",
		},
		{
			name:      "Emby DisplayOrder dvd",
			item:      embyItem{DisplayOrder: "dvd", ProviderIds: map[string]string{"Tmdb": "100"}},
			wantHas:   true,
			wantGroup: "Emby 排序: dvd",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			has, id, group := extractEpisodeGroup(tc.item)
			if has != tc.wantHas || id != tc.wantID || group != tc.wantGroup {
				t.Fatalf("got (%v, %q, %q), want (%v, %q, %q)", has, id, group, tc.wantHas, tc.wantID, tc.wantGroup)
			}
		})
	}
}

func TestEmbyClientLookupCacheSyncAndSearch(t *testing.T) {
	old := config.AppSettings
	t.Cleanup(func() { config.AppSettings = old })

	var lookupHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Emby-Token") != "emby-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/emby/Items" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		q := r.URL.Query()
		if q.Get("AnyProviderIdEquals") == "tmdb.209867" {
			lookupHits.Add(1)
			_ = json.NewEncoder(w).Encode(embyItemsResponse{
				Items: []embyItem{
					{
						ID:          "1",
						Name:        "葬送的芙莉莲",
						ProviderIds: map[string]string{"Tmdb": "209867", "TmdbEpisodeGroup": "5eb730dfca7ec6001f7beb51"},
					},
				},
			})
			return
		}
		if q.Get("SearchTerm") == "芙莉莲" {
			_ = json.NewEncoder(w).Encode(embyItemsResponse{
				Items: []embyItem{
					{ID: "1", Name: "葬送的芙莉莲", ProviderIds: map[string]string{"Tmdb": "209867"}},
				},
			})
			return
		}
		// 全量扫描
		_ = json.NewEncoder(w).Encode(embyItemsResponse{
			Items: []embyItem{
				{ID: "1", Name: "葬送的芙莉莲", ProviderIds: map[string]string{"Tmdb": "209867", "TmdbEpisodeGroup": "5eb730dfca7ec6001f7beb51"}},
				{ID: "2", Name: "普通番剧", ProviderIds: map[string]string{"Tmdb": "12345"}},
				{ID: "3", Name: "物语系列", DisplayOrder: "5acf93e60e0a26346d0000ce", ProviderIds: map[string]string{"Tmdb": "46195"}},
			},
		})
	}))
	defer server.Close()

	config.AppSettings.EmbyURL = server.URL
	config.AppSettings.EmbyAPIKey = "emby-secret"
	config.AppSettings.EmbyCacheSec = 10

	client := NewClient()

	// 并发 10 次查询同一部剧，应只向 Emby 发起 1 次 HTTP 请求。
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := client.LookupSeries(context.Background(), 209867)
			if err != nil || !st.Found || !st.HasEpisodeGroup || st.ShowName != "葬送的芙莉莲" || st.EpisodeGroupID != "5eb730dfca7ec6001f7beb51" {
				t.Errorf("unexpected lookup result: %+v err=%v", st, err)
			}
		}()
	}
	wg.Wait()
	if lookupHits.Load() != 1 {
		t.Fatalf("expected 1 deduplicated Emby lookup, got %d", lookupHits.Load())
	}

	// 全量扫描应命中 2 部带剧集组的剧集。
	scanned, matched, err := client.ListSeriesWithEpisodeGroups(context.Background())
	if err != nil || scanned != 3 || len(matched) != 2 {
		t.Fatalf("unexpected sync scan: scanned=%d matched=%+v err=%v", scanned, matched, err)
	}
	if matched[0].TMDBID != 46195 || matched[1].TMDBID != 209867 {
		t.Fatalf("unexpected matched order: %+v", matched)
	}

	// 按中文剧名搜索
	found, err := client.SearchSeries(context.Background(), "芙莉莲", 10)
	if err != nil || len(found) != 1 || found[0].TMDBID != 209867 {
		t.Fatalf("unexpected search result: %+v err=%v", found, err)
	}

	// DisplayURL 必须脱敏内嵌密码
	config.AppSettings.EmbyURL = "http://user:pass@127.0.0.1:8096/"
	if got := DisplayURL(); got != "http://127.0.0.1:8096" {
		t.Fatalf("DisplayURL leaked credentials: %q", got)
	}
}
