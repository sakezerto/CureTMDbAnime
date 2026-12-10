package bypass

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestStoreRecordPersistReloadAndDelete(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if store.Count() != 0 || store.IsBypassed(85937) {
		t.Fatal("fresh store should be empty")
	}

	rec, changed, err := store.Record(85937, "5acf93e60e0a26346d0000ce", "Netflix Collections")
	if err != nil || !changed || rec.TMDBID != 85937 || rec.EpisodeGroupID != "5acf93e60e0a26346d0000ce" {
		t.Fatalf("unexpected record result: rec=%+v changed=%v err=%v", rec, changed, err)
	}
	if !store.IsBypassed(85937) || store.Count() != 1 {
		t.Fatal("show should be bypassed after record")
	}

	// 重复记录相同剧集组不应触发变更
	rec2, changed, err := store.Record(85937, "5acf93e60e0a26346d0000ce", "Netflix Collections")
	if err != nil || changed || !rec2.UpdatedAt.Equal(rec.UpdatedAt) {
		t.Fatalf("duplicate record should not change: rec=%+v changed=%v err=%v", rec2, changed, err)
	}

	// 更换剧集组应更新记录
	rec3, changed, err := store.Record(85937, "66aabbccddeeff0011223344", "BD Order")
	if err != nil || !changed || rec3.EpisodeGroupID != "66aabbccddeeff0011223344" || rec3.GroupName != "BD Order" {
		t.Fatalf("updated record mismatch: rec=%+v changed=%v err=%v", rec3, changed, err)
	}
	if !rec3.RecordedAt.Equal(rec.RecordedAt) {
		t.Fatal("updating episode group should preserve original RecordedAt")
	}

	// 添加第二条用于验证按 TMDBID 升序排列
	if _, changed, err := store.Record(1000, "group-a", "A"); err != nil || !changed {
		t.Fatalf("record second show failed: changed=%v err=%v", changed, err)
	}

	// 重新打开同一目录，验证重启后持久化生效
	reloaded, err := Open(dir)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	items := reloaded.List()
	if len(items) != 2 || items[0].TMDBID != 1000 || items[1].TMDBID != 85937 || items[1].EpisodeGroupID != "66aabbccddeeff0011223344" {
		t.Fatalf("unexpected reloaded items: %+v", items)
	}

	// 删除记录并验证持久化
	removed, err := reloaded.Delete(85937)
	if err != nil || !removed || reloaded.IsBypassed(85937) {
		t.Fatalf("delete failed: removed=%v err=%v", removed, err)
	}
	removed, err = reloaded.Delete(85937)
	if err != nil || removed {
		t.Fatalf("second delete should be false: removed=%v err=%v", removed, err)
	}

	reloadedAgain, err := Open(dir)
	if err != nil {
		t.Fatalf("second reload failed: %v", err)
	}
	if reloadedAgain.IsBypassed(85937) || !reloadedAgain.IsBypassed(1000) || reloadedAgain.Count() != 1 {
		t.Fatalf("delete was not persisted: items=%+v", reloadedAgain.List())
	}
}

func TestStoreValidationAndCorruptFile(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Record(0, "g", "n"); err == nil {
		t.Fatal("expected error for tmdbID=0")
	}
	if _, err := store.Delete(-1); err == nil {
		t.Fatal("expected error for negative tmdbID")
	}

	corruptDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(corruptDir, fileName), []byte("{not-json"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(corruptDir); err == nil {
		t.Fatal("expected error when opening corrupt bypass json")
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 1; i <= 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if _, _, err := store.Record(id, "grp", "name"); err != nil {
				t.Errorf("record %d failed: %v", id, err)
			}
			_ = store.IsBypassed(id)
			_ = store.List()
		}(i)
	}
	wg.Wait()
	if store.Count() != 20 {
		t.Fatalf("expected 20 records, got %d", store.Count())
	}
}

func TestGlobalStoreLifecycle(t *testing.T) {
	Close()
	if Available() || IsBypassed(123) || Count() != 0 {
		t.Fatal("closed global store should report unavailable")
	}
	if _, err := List(); err == nil {
		t.Fatal("expected ErrNotInitialized on closed global store")
	}
	if err := Initialize(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(Close)
	if !Available() {
		t.Fatal("global store should be available after Initialize")
	}
	if _, changed, err := RecordBypass(42, "eg1", "Arc"); err != nil || !changed || !IsBypassed(42) {
		t.Fatalf("global RecordBypass failed: changed=%v err=%v", changed, err)
	}
	if rec, ok := Get(42); !ok || rec.EpisodeGroupID != "eg1" {
		t.Fatalf("global Get failed: rec=%+v ok=%v", rec, ok)
	}
	if removed, err := Delete(42); err != nil || !removed || IsBypassed(42) {
		t.Fatalf("global Delete failed: removed=%v err=%v", removed, err)
	}
}

func TestStoreUpdateShowNameAndSyncFromEmby(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// 1. 已有自动记录（来源 episode_group）和一条手动记录（来源 manual）
	if _, _, err := store.Upsert(UpsertInput{TMDBID: 100, EpisodeGroupID: "eg-old", Source: SourceEpisodeGroup}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Upsert(UpsertInput{TMDBID: 200, ShowName: "手动固定番", Source: SourceManual}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Upsert(UpsertInput{TMDBID: 300, ShowName: "已取消剧集组番", EpisodeGroupID: "eg-300", Source: SourceEmby}); err != nil {
		t.Fatal(err)
	}

	// UpdateShowName 应仅补充已存在记录的名称
	updated, err := store.UpdateShowName(100, "葬送的芙莉莲")
	if err != nil || !updated {
		t.Fatalf("UpdateShowName expected true, got updated=%v err=%v", updated, err)
	}
	updated, err = store.UpdateShowName(999, "不存在")
	if err != nil || updated {
		t.Fatalf("UpdateShowName for non-existent should be false, got updated=%v err=%v", updated, err)
	}

	// SyncFromEmby：100 更换为 eg-new，400 新增，300 被移除，200(manual) 必须保留
	summary, err := store.SyncFromEmby([]UpsertInput{
		{TMDBID: 100, ShowName: "葬送的芙莉莲", EpisodeGroupID: "eg-new", GroupName: "BD 顺序"},
		{TMDBID: 400, ShowName: "物语系列", EpisodeGroupID: "eg-400"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Added != 1 || summary.Updated != 1 || summary.Removed != 1 {
		t.Fatalf("unexpected sync summary: %+v", summary)
	}
	if store.IsBypassed(300) {
		t.Fatal("show 300 should have been removed by Emby sync")
	}
	if !store.IsBypassed(200) {
		t.Fatal("manual show 200 must be preserved by Emby sync")
	}
	rec100, ok := store.Get(100)
	if !ok || rec100.EpisodeGroupID != "eg-new" || rec100.ShowName != "葬送的芙莉莲" || rec100.Source != SourceEmby {
		t.Fatalf("unexpected rec100 after sync: %+v", rec100)
	}
}
