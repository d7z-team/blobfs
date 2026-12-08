package blobfs

import (
	"context"
	"errors"
	"io/fs"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestCleanupSelectionMatchesCountAndDryRun(t *testing.T) {
	for _, workers := range []int{1, 4} {
		t.Run(string(rune('0'+workers)), func(t *testing.T) {
			store := openTestStore(t)
			for _, tenant := range []string{"tenant-a", "tenant-b"} {
				if err := store.MkdirAll(tenant+"/docs/deep", 0o755); err != nil {
					t.Fatal(err)
				}
				putTestBytes(t, store, tenant, "docs/deep/old", []byte("old"))
				putTestBytes(t, store, tenant, "docs/deep/keep", []byte("keep"))
			}
			store.metaMu.Lock()
			inode, err := store.resolvePathLocked("tenant-a", "docs/deep/old")
			if err != nil {
				store.metaMu.Unlock()
				t.Fatal(err)
			}
			inode.UpdatedAt = 1
			store.metaMu.Unlock()
			filter := func(info *CleanupInfo) bool {
				if info.Path == "" || info.TenantID == "" || info.Depth != 3 || info.Size == 0 || info.CreatedAt.IsZero() || info.State != fileStateActive {
					t.Errorf("incomplete cleanup info: %+v", info)
				}
				return info.TenantID == "tenant-a" && info.Path == "docs/deep/old" && info.UpdatedAt.Before(time.Unix(1, 0))
			}
			counts, err := store.CountStoreBeforeCleanup(testContext(t), filter)
			if err != nil || counts["files"] != 1 {
				t.Fatalf("count: %v %v", counts, err)
			}
			opts := &CleanupOptions{Workers: workers, Filter: filter, DryRun: true, ErrorHandler: func(err error, info *CleanupInfo) { t.Errorf("unexpected error for %s: %v", info.Path, err) }}
			if err := store.CleanupStore(testContext(t), opts); err != nil {
				t.Fatal(err)
			}
			if _, err := store.StatObject(testContext(t), "tenant-a", "docs/deep/old"); err != nil {
				t.Fatal(err)
			}
			opts.DryRun = false
			if err := store.CleanupStore(testContext(t), opts); err != nil {
				t.Fatal(err)
			}
			if _, err := store.StatObject(testContext(t), "tenant-a", "docs/deep/old"); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("selected file still exists: %v", err)
			}
			for _, target := range []struct{ tenant, path string }{{"tenant-a", "docs/deep/keep"}, {"tenant-b", "docs/deep/old"}} {
				if _, err := store.StatObject(testContext(t), target.tenant, target.path); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.Stat("tenant-a/docs/deep"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCleanupReturnsConflictAndContinues(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "a", []byte("old"))
	putTestBytes(t, store, "tenant-a", "b", []byte("delete"))
	failures := 0
	err := store.CleanupStore(testContext(t), &CleanupOptions{Workers: 1, Filter: func(info *CleanupInfo) bool {
		if info.Path == "a" {
			_, err := store.Put(context.Background(), info.TenantID, info.Path, strings.NewReader("new"), nil)
			if err != nil {
				t.Error(err)
			}
		}
		return true
	}, ErrorHandler: func(err error, info *CleanupInfo) {
		if !errors.Is(err, ErrConflict) || info.Path != "a" {
			t.Errorf("unexpected cleanup error: %v %+v", err, info)
		}
		failures++
	}})
	if !errors.Is(err, ErrConflict) || failures != 1 {
		t.Fatalf("result: %v, failures=%d", err, failures)
	}
	if got := readTestBytes(t, store, "tenant-a", "a"); string(got) != "new" {
		t.Fatalf("replacement deleted: %q", got)
	}
	if _, err := store.StatObject(testContext(t), "tenant-a", "b"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("other item not processed: %v", err)
	}
}

func TestCleanupDetectsRecreatedInodeAndSkipsMissing(t *testing.T) {
	for _, recreate := range []bool{false, true} {
		t.Run(strconv.FormatBool(recreate), func(t *testing.T) {
			store := openTestStore(t)
			putTestBytes(t, store, "tenant-a", "file", []byte("old"))
			err := store.CleanupStore(testContext(t), &CleanupOptions{Workers: 1, Filter: func(info *CleanupInfo) bool {
				if err := store.DeleteObject(context.Background(), info.TenantID, info.Path); err != nil {
					t.Error(err)
				}
				if recreate {
					if _, err := store.Put(context.Background(), info.TenantID, info.Path, strings.NewReader("new"), nil); err != nil {
						t.Error(err)
					}
				}
				return true
			}})
			if recreate {
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("recreated inode: %v", err)
				}
				if got := readTestBytes(t, store, "tenant-a", "file"); string(got) != "new" {
					t.Fatal("new inode removed")
				}
			} else if err != nil {
				t.Fatalf("already absent should be skipped: %v", err)
			}
		})
	}
}

func TestCleanupStopsGloballyAndSerializesProgress(t *testing.T) {
	store := openTestStore(t)
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		for _, name := range []string{"a", "b", "c"} {
			putTestBytes(t, store, tenant, name, []byte(name))
		}
	}
	calls := 0
	err := store.CleanupStore(testContext(t), &CleanupOptions{Workers: 4, Filter: func(*CleanupInfo) bool { return false }, ProgressCallback: func(processed, total int64, current *TenantCount) bool {
		calls++
		if processed != int64(calls) || total != 8 || current.TotalFiles != 3 {
			t.Errorf("progress: %d/%d %+v", processed, total, current)
		}
		return calls < 2
	}})
	if !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatalf("stop result: %v, calls=%d", err, calls)
	}
}

func TestCleanupNilFilterAndCancellation(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("keep"))
	if err := store.CleanupStore(testContext(t), nil); err != nil {
		t.Fatal(err)
	}
	counts, err := store.CountStoreBeforeCleanup(testContext(t), nil)
	if err != nil || counts["files"] != 0 {
		t.Fatalf("nil filter: %v %v", counts, err)
	}
	if got := readTestBytes(t, store, "tenant-a", "file"); string(got) != "keep" {
		t.Fatal("nil filter deleted file")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.CleanupStore(ctx, &CleanupOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}
