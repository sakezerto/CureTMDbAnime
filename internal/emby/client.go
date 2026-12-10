package emby

import (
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

	"curetmdbanime/internal/config"
)

const (
	lookupTimeout = 2500 * time.Millisecond
	syncTimeout   = 15 * time.Second
)

var (
	ErrNotConfigured = errors.New("emby integration not configured")

	defaultClientOnce sync.Once
	defaultClient     *Client
)

// SeriesStatus 表示在 Emby 媒体库中查询到的单部剧集状态。
type SeriesStatus struct {
	Found           bool   `json:"found"`
	TMDBID          int    `json:"tmdb_id"`
	ShowName        string `json:"show_name,omitempty"`
	HasEpisodeGroup bool   `json:"has_episode_group"`
	EpisodeGroupID  string `json:"episode_group_id,omitempty"`
	GroupName       string `json:"group_name,omitempty"`
}

type embyItemsResponse struct {
	Items []embyItem `json:"Items"`
}

type embyItem struct {
	ID           string            `json:"Id"`
	Name         string            `json:"Name"`
	DisplayOrder string            `json:"DisplayOrder"`
	ProviderIds  map[string]string `json:"ProviderIds"`
}

type cacheEntry struct {
	status    SeriesStatus
	expiresAt time.Time
}

type inflightLookup struct {
	done   chan struct{}
	status SeriesStatus
	err    error
}

// Client 负责与 Emby REST API 通信并提供短缓存与并发去重。
type Client struct {
	httpClient *http.Client
	mu         sync.Mutex
	cache      map[string]cacheEntry
	inflight   map[string]*inflightLookup
}

// GetClient 返回全局共享的 Emby 客户端单例。
func GetClient() *Client {
	defaultClientOnce.Do(func() {
		defaultClient = NewClient()
	})
	return defaultClient
}

// NewClient 创建一个直连（不走外部代理）的 Emby HTTP 客户端。
func NewClient() *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &Client{
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   syncTimeout,
		},
		cache:    make(map[string]cacheEntry),
		inflight: make(map[string]*inflightLookup),
	}
}

// Configured 返回是否已同时配置 EMBY_URL 和 EMBY_API_KEY。
func Configured() bool {
	return strings.TrimSpace(config.AppSettings.EmbyURL) != "" &&
		strings.TrimSpace(config.AppSettings.EmbyAPIKey) != ""
}

// DisplayURL 返回脱敏后的 Emby 地址（去除可能内嵌的用户名和密码）。
func DisplayURL() string {
	raw := strings.TrimSpace(config.AppSettings.EmbyURL)
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	parsed.User = nil
	return strings.TrimRight(parsed.String(), "/")
}

func normalizeAPIBase(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", ErrNotConfigured
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid EMBY_URL")
	}
	if strings.HasSuffix(strings.ToLower(trimmed), "/emby") {
		return trimmed, nil
	}
	return trimmed + "/emby", nil
}

// InvalidateCache 清除指定 TMDB ID 的短缓存。
func (c *Client) InvalidateCache(tmdbID int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	suffix := fmt.Sprintf("|%d", tmdbID)
	for key := range c.cache {
		if strings.HasSuffix(key, suffix) {
			delete(c.cache, key)
		}
	}
}

// FlushCache 清空所有 Emby 查询短缓存。
func (c *Client) FlushCache() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.cache)
}

// LookupSeries 按 TMDB ID 实时查询 Emby 中该剧集的剧集组配置，带短缓存和并发合并。
func (c *Client) LookupSeries(ctx context.Context, tmdbID int) (SeriesStatus, error) {
	if tmdbID <= 0 {
		return SeriesStatus{}, fmt.Errorf("invalid tmdb id: %d", tmdbID)
	}
	if !Configured() {
		return SeriesStatus{}, ErrNotConfigured
	}
	base, err := normalizeAPIBase(config.AppSettings.EmbyURL)
	if err != nil {
		return SeriesStatus{}, err
	}
	apiKey := strings.TrimSpace(config.AppSettings.EmbyAPIKey)
	ttl := time.Duration(config.AppSettings.EmbyCacheSec) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	cacheKey := fmt.Sprintf("%s|%d", base, tmdbID)

	c.mu.Lock()
	now := time.Now()
	if entry, ok := c.cache[cacheKey]; ok && now.Before(entry.expiresAt) {
		c.mu.Unlock()
		return entry.status, nil
	}
	if call, ok := c.inflight[cacheKey]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.status, call.err
		case <-ctx.Done():
			return SeriesStatus{}, ctx.Err()
		}
	}
	call := &inflightLookup{done: make(chan struct{})}
	c.inflight[cacheKey] = call
	c.mu.Unlock()

	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lookupTimeout)
	defer cancel()

	status, lookupErr := c.fetchSeriesByTMDBID(lookupCtx, base, apiKey, tmdbID)

	c.mu.Lock()
	call.status = status
	call.err = lookupErr
	if lookupErr == nil {
		c.cache[cacheKey] = cacheEntry{
			status:    status,
			expiresAt: time.Now().Add(ttl),
		}
	}
	delete(c.inflight, cacheKey)
	close(call.done)
	c.mu.Unlock()

	if ctx.Err() != nil && lookupErr != nil {
		return SeriesStatus{}, ctx.Err()
	}
	return status, lookupErr
}

func (c *Client) fetchSeriesByTMDBID(ctx context.Context, base, apiKey string, tmdbID int) (SeriesStatus, error) {
	params := url.Values{}
	params.Set("IncludeItemTypes", "Series")
	params.Set("Recursive", "true")
	params.Set("AnyProviderIdEquals", fmt.Sprintf("tmdb.%d", tmdbID))
	params.Set("Fields", "ProviderIds,DisplayOrder")

	items, err := c.getItems(ctx, base, apiKey, params)
	if err != nil {
		return SeriesStatus{}, err
	}
	if len(items) == 0 {
		return SeriesStatus{Found: false, TMDBID: tmdbID}, nil
	}

	result := SeriesStatus{Found: true, TMDBID: tmdbID}
	for _, item := range items {
		name := strings.TrimSpace(item.Name)
		if result.ShowName == "" && name != "" {
			result.ShowName = name
		}
		hasGroup, groupID, groupName := extractEpisodeGroup(item)
		if hasGroup {
			result.HasEpisodeGroup = true
			if name != "" {
				result.ShowName = name
			}
			result.EpisodeGroupID = groupID
			result.GroupName = groupName
			return result, nil
		}
	}
	return result, nil
}

// ListSeriesWithEpisodeGroups 全量扫描 Emby 中的剧集，返回所有配置了剧集组的条目。
func (c *Client) ListSeriesWithEpisodeGroups(ctx context.Context) (int, []SeriesStatus, error) {
	if !Configured() {
		return 0, nil, ErrNotConfigured
	}
	base, err := normalizeAPIBase(config.AppSettings.EmbyURL)
	if err != nil {
		return 0, nil, err
	}
	apiKey := strings.TrimSpace(config.AppSettings.EmbyAPIKey)

	scanCtx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()

	params := url.Values{}
	params.Set("IncludeItemTypes", "Series")
	params.Set("Recursive", "true")
	params.Set("Fields", "ProviderIds,DisplayOrder")

	items, err := c.getItems(scanCtx, base, apiKey, params)
	if err != nil {
		return 0, nil, err
	}

	byTMDB := make(map[int]SeriesStatus)
	for _, item := range items {
		tmdbID := extractTMDBID(item.ProviderIds)
		if tmdbID <= 0 {
			continue
		}
		hasGroup, groupID, groupName := extractEpisodeGroup(item)
		if !hasGroup {
			continue
		}
		candidate := SeriesStatus{
			Found:           true,
			TMDBID:          tmdbID,
			ShowName:        strings.TrimSpace(item.Name),
			HasEpisodeGroup: true,
			EpisodeGroupID:  groupID,
			GroupName:       groupName,
		}
		if existing, ok := byTMDB[tmdbID]; !ok || (existing.EpisodeGroupID == "" && candidate.EpisodeGroupID != "") {
			byTMDB[tmdbID] = candidate
		}
	}

	matched := make([]SeriesStatus, 0, len(byTMDB))
	for _, status := range byTMDB {
		matched = append(matched, status)
	}
	sort.Slice(matched, func(i, j int) bool {
		return matched[i].TMDBID < matched[j].TMDBID
	})
	c.FlushCache()
	return len(items), matched, nil
}

// SearchSeries 按剧名在 Emby 媒体库中搜索剧集，供 Web 控制台免记 TMDB ID 添加使用。
func (c *Client) SearchSeries(ctx context.Context, query string, limit int) ([]SeriesStatus, error) {
	if !Configured() {
		return nil, ErrNotConfigured
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return []SeriesStatus{}, nil
	}
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	base, err := normalizeAPIBase(config.AppSettings.EmbyURL)
	if err != nil {
		return nil, err
	}
	apiKey := strings.TrimSpace(config.AppSettings.EmbyAPIKey)

	searchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	params := url.Values{}
	params.Set("IncludeItemTypes", "Series")
	params.Set("Recursive", "true")
	params.Set("SearchTerm", query)
	params.Set("Limit", strconv.Itoa(limit))
	params.Set("Fields", "ProviderIds,DisplayOrder")

	items, err := c.getItems(searchCtx, base, apiKey, params)
	if err != nil {
		return nil, err
	}

	seen := make(map[int]struct{}, len(items))
	results := make([]SeriesStatus, 0, len(items))
	for _, item := range items {
		tmdbID := extractTMDBID(item.ProviderIds)
		if tmdbID <= 0 {
			continue
		}
		if _, dup := seen[tmdbID]; dup {
			continue
		}
		seen[tmdbID] = struct{}{}
		hasGroup, groupID, groupName := extractEpisodeGroup(item)
		results = append(results, SeriesStatus{
			Found:           true,
			TMDBID:          tmdbID,
			ShowName:        strings.TrimSpace(item.Name),
			HasEpisodeGroup: hasGroup,
			EpisodeGroupID:  groupID,
			GroupName:       groupName,
		})
	}
	return results, nil
}

func (c *Client) getItems(ctx context.Context, base, apiKey string, params url.Values) ([]embyItem, error) {
	endpoint := base + "/Items?" + params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Emby-Token", apiKey)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("emby api returned status %d", resp.StatusCode)
	}
	var payload embyItemsResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode emby response: %w", err)
	}
	return payload.Items, nil
}

func extractTMDBID(providerIDs map[string]string) int {
	for k, v := range providerIDs {
		if strings.EqualFold(strings.TrimSpace(k), "tmdb") {
			id, err := strconv.Atoi(strings.TrimSpace(v))
			if err == nil && id > 0 {
				return id
			}
		}
	}
	return 0
}

func extractEpisodeGroup(item embyItem) (bool, string, string) {
	if len(item.ProviderIds) > 0 {
		keys := make([]string, 0, len(item.ProviderIds))
		for k := range item.ProviderIds {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			lower := strings.ToLower(strings.TrimSpace(k))
			if strings.Contains(lower, "episodegroup") || strings.Contains(lower, "episode_group") || strings.Contains(lower, "tmdbeg") {
				val := strings.TrimSpace(item.ProviderIds[k])
				if val != "" {
					return true, val, ""
				}
			}
		}
	}

	order := strings.TrimSpace(item.DisplayOrder)
	lowerOrder := strings.ToLower(order)
	if order != "" && lowerOrder != "aired" && lowerOrder != "default" {
		if strings.HasPrefix(lowerOrder, "tmdb:") {
			if id := strings.TrimSpace(order[5:]); id != "" {
				return true, id, ""
			}
		}
		if isTMDBEpisodeGroupHexID(order) {
			return true, order, ""
		}
		return true, "", "Emby 排序: " + order
	}

	return false, "", ""
}

func isTMDBEpisodeGroupHexID(s string) bool {
	if len(s) != 24 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')) {
			return false
		}
	}
	return true
}
