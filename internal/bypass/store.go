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
)

const (
	fileName    = "episode_group_bypass.json"
	fileVersion = 1
)

var (
	ErrNotInitialized = errors.New("episode group bypass store not initialized")
	ErrInvalidTMDBID  = errors.New("invalid tmdb id")

	activeStore atomic.Pointer[Store]
	lifecycleMu sync.Mutex
)

// Record 表示一条已记录使用剧集组的剧集跳过条目。
type Record struct {
	TMDBID         int       `json:"tmdb_id"`
	EpisodeGroupID string    `json:"episode_group_id,omitempty"`
	GroupName      string    `json:"group_name,omitempty"`
	RecordedAt     time.Time `json:"recorded_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type persistedState struct {
	Version int      `json:"version"`
	Items   []Record `json:"items"`
}

// Store 负责持久化并缓存需要跳过 CureTMDb 修正的剧集列表。
type Store struct {
	mu       sync.RWMutex
	filePath string
	records  map[int]Record
}

// Initialize 初始化全局剧集组跳过存储并加载已有记录。
func Initialize(dataDir string) error {
	lifecycleMu.Lock()
	defer lifecycleMu.Unlock()

	store, err := Open(dataDir)
	if err != nil {
		return err
	}
	activeStore.Store(store)
	return nil
}

// Close 清理全局剧集组跳过存储引用。
func Close() {
	lifecycleMu.Lock()
	defer lifecycleMu.Unlock()
	activeStore.Store(nil)
}

// Available 返回全局跳过存储是否已初始化。
func Available() bool {
	return activeStore.Load() != nil
}

// Count 返回当前记录的跳过剧集数量。
func Count() int {
	store := activeStore.Load()
	if store == nil {
		return 0
	}
	return store.Count()
}

// IsBypassed 检查指定 TMDB ID 是否应跳过 CureTMDb 修正。
func IsBypassed(tmdbID int) bool {
	store := activeStore.Load()
	if store == nil {
		return false
	}
	return store.IsBypassed(tmdbID)
}

// Get 获取指定 TMDB ID 的跳过记录。
func Get(tmdbID int) (Record, bool) {
	store := activeStore.Load()
	if store == nil {
		return Record{}, false
	}
	return store.Get(tmdbID)
}

// List 返回全部跳过记录（按 TMDB ID 升序）。
func List() ([]Record, error) {
	store := activeStore.Load()
	if store == nil {
		return nil, ErrNotInitialized
	}
	return store.List(), nil
}

// Record 记录或更新一条剧集组跳过记录。
func RecordBypass(tmdbID int, episodeGroupID, groupName string) (Record, bool, error) {
	store := activeStore.Load()
	if store == nil {
		return Record{}, false, ErrNotInitialized
	}
	return store.Record(tmdbID, episodeGroupID, groupName)
}

// Delete 移除指定 TMDB ID 的跳过记录。
func Delete(tmdbID int) (bool, error) {
	store := activeStore.Load()
	if store == nil {
		return false, ErrNotInitialized
	}
	return store.Delete(tmdbID)
}

// Open 在指定数据目录打开或创建持久化跳过存储。
func Open(dataDir string) (*Store, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("data directory is required")
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create bypass data directory: %w", err)
	}
	store := &Store{
		filePath: filepath.Join(dataDir, fileName),
		records:  make(map[int]Record),
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

// FilePath 返回持久化文件路径。
func (s *Store) FilePath() string {
	return s.filePath
}

func (s *Store) load() error {
	raw, err := os.ReadFile(s.filePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read bypass file %s: %w", s.filePath, err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	var state persistedState
	if err := json.Unmarshal(raw, &state); err != nil {
		return fmt.Errorf("parse bypass file %s: %w", s.filePath, err)
	}
	for _, item := range state.Items {
		if item.TMDBID <= 0 {
			continue
		}
		item.EpisodeGroupID = strings.TrimSpace(item.EpisodeGroupID)
		item.GroupName = strings.TrimSpace(item.GroupName)
		s.records[item.TMDBID] = item
	}
	return nil
}

// Count 返回当前记录数。
func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records)
}

// IsBypassed 检查指定 TMDB ID 是否在跳过列表中。
func (s *Store) IsBypassed(tmdbID int) bool {
	if tmdbID <= 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, exists := s.records[tmdbID]
	return exists
}

// Get 获取指定 TMDB ID 的跳过记录。
func (s *Store) Get(tmdbID int) (Record, bool) {
	if tmdbID <= 0 {
		return Record{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, exists := s.records[tmdbID]
	return rec, exists
}

// List 返回所有跳过记录的有序拷贝。
func (s *Store) List() []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sortedItemsLocked()
}

// Record 新增或更新一条剧集组跳过记录，仅在新增或元信息变更时落盘。
func (s *Store) Record(tmdbID int, episodeGroupID, groupName string) (Record, bool, error) {
	if tmdbID <= 0 {
		return Record{}, false, ErrInvalidTMDBID
	}
	episodeGroupID = strings.TrimSpace(episodeGroupID)
	groupName = strings.TrimSpace(groupName)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	existing, exists := s.records[tmdbID]
	if exists {
		next := existing
		changed := false
		if episodeGroupID != "" && episodeGroupID != existing.EpisodeGroupID {
			next.EpisodeGroupID = episodeGroupID
			next.GroupName = groupName
			changed = true
		} else if groupName != "" && groupName != existing.GroupName {
			next.GroupName = groupName
			changed = true
		}
		if !changed {
			return existing, false, nil
		}
		next.UpdatedAt = now
		s.records[tmdbID] = next
		if err := s.saveLocked(); err != nil {
			s.records[tmdbID] = existing
			return Record{}, false, err
		}
		return next, true, nil
	}

	created := Record{
		TMDBID:         tmdbID,
		EpisodeGroupID: episodeGroupID,
		GroupName:      groupName,
		RecordedAt:     now,
		UpdatedAt:      now,
	}
	s.records[tmdbID] = created
	if err := s.saveLocked(); err != nil {
		delete(s.records, tmdbID)
		return Record{}, false, err
	}
	return created, true, nil
}

// Delete 移除指定 TMDB ID 的跳过记录并持久化。
func (s *Store) Delete(tmdbID int) (bool, error) {
	if tmdbID <= 0 {
		return false, ErrInvalidTMDBID
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	existing, exists := s.records[tmdbID]
	if !exists {
		return false, nil
	}
	delete(s.records, tmdbID)
	if err := s.saveLocked(); err != nil {
		s.records[tmdbID] = existing
		return false, err
	}
	return true, nil
}

func (s *Store) sortedItemsLocked() []Record {
	items := make([]Record, 0, len(s.records))
	for _, rec := range s.records {
		items = append(items, rec)
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].TMDBID < items[j].TMDBID
	})
	return items
}

func (s *Store) saveLocked() error {
	payload, err := json.MarshalIndent(persistedState{
		Version: fileVersion,
		Items:   s.sortedItemsLocked(),
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal bypass state: %w", err)
	}
	payload = append(payload, '\n')

	dir := filepath.Dir(s.filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create bypass directory: %w", err)
	}
	tmpFile, err := os.CreateTemp(dir, fileName+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp bypass file: %w", err)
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
		return fmt.Errorf("write temp bypass file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("sync temp bypass file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp bypass file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0644); err != nil {
		return fmt.Errorf("chmod temp bypass file: %w", err)
	}
	if err := os.Rename(tmpPath, s.filePath); err != nil {
		return fmt.Errorf("replace bypass file: %w", err)
	}
	cleanup = false
	return nil
}
