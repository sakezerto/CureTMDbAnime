package bypass

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"curetmdbanime/internal/model"
)

const (
	mappingFileName    = "episode_group_mappings.json"
	mappingFileVersion = 1
)

var activeMappingStore atomic.Pointer[MappingStore]

// EpisodeGroupMappingEntry 存储单个 TMDB 剧集组对某部剧的安全逐集映射。
type EpisodeGroupMappingEntry struct {
	GroupID   string                              `json:"group_id"`
	ShowID    int                                 `json:"show_id"`
	Mappings  map[string]map[string]model.IntPair `json:"mappings"`
	UpdatedAt time.Time                           `json:"updated_at"`
}

type persistedMappingState struct {
	Version int                        `json:"version"`
	Items   []EpisodeGroupMappingEntry `json:"items"`
}

// MappingStore 持久化并缓存拦截到的 TMDB 剧集组逐集映射，供 MoviePilot CTMDbA 插件在识别剧集组资源时复用。
type MappingStore struct {
	mu       sync.RWMutex
	filePath string
	entries  map[string]EpisodeGroupMappingEntry
}

func mappingEntryKey(groupID string, showID int) string {
	return fmt.Sprintf("%s:%d", strings.TrimSpace(groupID), showID)
}

func openMappingStore(dataDir string) (*MappingStore, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("episode group mapping data dir is empty")
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create episode group mapping dir: %w", err)
	}
	store := &MappingStore{
		filePath: filepath.Join(dataDir, mappingFileName),
		entries:  make(map[string]EpisodeGroupMappingEntry),
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *MappingStore) load() error {
	data, err := os.ReadFile(s.filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read episode group mapping store: %w", err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	var state persistedMappingState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("decode episode group mapping store: %w", err)
	}
	for _, item := range state.Items {
		gid := strings.TrimSpace(item.GroupID)
		if gid == "" || item.ShowID <= 0 {
			continue
		}
		item.GroupID = gid
		if item.Mappings == nil {
			item.Mappings = map[string]map[string]model.IntPair{}
		}
		s.entries[mappingEntryKey(gid, item.ShowID)] = item
	}
	return nil
}

func cloneNestedMapping(src map[string]map[string]model.IntPair) map[string]map[string]model.IntPair {
	out := make(map[string]map[string]model.IntPair, len(src))
	for seasonKey, eps := range src {
		epCopy := make(map[string]model.IntPair, len(eps))
		for epKey, target := range eps {
			epCopy[epKey] = target
		}
		out[seasonKey] = epCopy
	}
	return out
}

func (s *MappingStore) saveLocked() error {
	items := make([]EpisodeGroupMappingEntry, 0, len(s.entries))
	for _, item := range s.entries {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].GroupID != items[j].GroupID {
			return items[i].GroupID < items[j].GroupID
		}
		return items[i].ShowID < items[j].ShowID
	})
	payload, err := json.MarshalIndent(persistedMappingState{
		Version: mappingFileVersion,
		Items:   items,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal episode group mapping store: %w", err)
	}
	payload = append(payload, '\n')

	dir := filepath.Dir(s.filePath)
	tmpFile, err := os.CreateTemp(dir, ".episode_group_mappings.*.tmp")
	if err != nil {
		return fmt.Errorf("create temp episode group mapping store: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmpFile.Write(payload); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp episode group mapping store: %w", err)
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("chmod temp episode group mapping store: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp episode group mapping store: %w", err)
	}
	if err := os.Rename(tmpPath, s.filePath); err != nil {
		return fmt.Errorf("rename episode group mapping store: %w", err)
	}
	cleanup = false
	return nil
}

// SaveGroupMapping 保存指定剧集组对某部剧的安全逐集映射。
func SaveGroupMapping(groupID string, showID int, mappings map[string]map[string]model.IntPair) error {
	store := activeMappingStore.Load()
	if store == nil {
		return ErrNotInitialized
	}
	gid := strings.TrimSpace(groupID)
	if gid == "" || showID <= 0 {
		return ErrInvalidTMDBID
	}
	store.mu.Lock()
	defer store.mu.Unlock()

	key := mappingEntryKey(gid, showID)
	prev, existed := store.entries[key]
	store.entries[key] = EpisodeGroupMappingEntry{
		GroupID:   gid,
		ShowID:    showID,
		Mappings:  cloneNestedMapping(mappings),
		UpdatedAt: time.Now().UTC(),
	}
	if err := store.saveLocked(); err != nil {
		if existed {
			store.entries[key] = prev
		} else {
			delete(store.entries, key)
		}
		return err
	}
	return nil
}

// GetGroupMapping 查询已缓存的指定剧集组安全逐集映射。
func GetGroupMapping(groupID string, showID int) (map[string]map[string]model.IntPair, bool) {
	store := activeMappingStore.Load()
	if store == nil {
		return nil, false
	}
	gid := strings.TrimSpace(groupID)
	if gid == "" || showID <= 0 {
		return nil, false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()

	entry, ok := store.entries[mappingEntryKey(gid, showID)]
	if !ok {
		return nil, false
	}
	return cloneNestedMapping(entry.Mappings), true
}
