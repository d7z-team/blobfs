package blobfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
)

func collectObjectKeys(t *testing.T, store *Store, tenantID string, opts ListObjectKeysOptions) []string {
	t.Helper()
	ctx := testContext(t)
	var keys []string
	for {
		page, err := store.ListObjectKeys(ctx, tenantID, opts)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, page.Keys...)
		if page.NextCursor == "" {
			return keys
		}
		if page.NextCursor == opts.Cursor {
			t.Fatal("cursor did not advance")
		}
		opts.Cursor = page.NextCursor
	}
}

func TestListObjectKeysRangeAndCursor(t *testing.T) {
	_, store := openFaultStore(t)
	ctx := testContext(t)
	if err := store.MkdirAll("tenant/a/empty", 0o755); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a-1", "a.1", "a/x", "a/y", "a0", "aa", "é"} {
		putTestBytes(t, store, "tenant", key, nil)
	}
	putTestBytes(t, store, "other", "a-other", nil)
	file := openVFSFile(t, store, "tenant/a/z", os.O_CREATE|os.O_RDWR)
	if _, err := file.WriteString("staged"); err != nil {
		t.Fatal(err)
	}
	want := []string{"a-1", "a.1", "a/x", "a/y", "a/z", "a0", "aa", "é"}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Limit: 2}); !slices.Equal(got, want) {
		t.Fatalf("all keys = %q, want %q", got, want)
	}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "a", Limit: 1}); !slices.Equal(got, want[:len(want)-1]) {
		t.Fatalf("literal prefix = %q", got)
	}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "a/"}); !slices.Equal(got, []string{"a/x", "a/y", "a/z"}) {
		t.Fatalf("directory prefix = %q", got)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	page, err := store.ListObjectKeys(ctx, "tenant", ListObjectKeysOptions{Prefix: "a", Limit: 2})
	if err != nil || !slices.Equal(page.Keys, want[:2]) || page.NextCursor == "" {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	for _, request := range []struct {
		tenant string
		opts   ListObjectKeysOptions
	}{
		{"tenant", ListObjectKeysOptions{Limit: -1}},
		{"tenant", ListObjectKeysOptions{Limit: maxObjectKeyLimit + 1}},
		{"tenant", ListObjectKeysOptions{Cursor: "!"}},
		{"tenant", ListObjectKeysOptions{Prefix: "a/", Cursor: page.NextCursor}},
		{"other", ListObjectKeysOptions{Prefix: "a", Cursor: page.NextCursor}},
	} {
		if _, err := store.ListObjectKeys(ctx, request.tenant, request.opts); !errors.Is(err, fs.ErrInvalid) {
			t.Fatalf("invalid request %+v: %v", request, err)
		}
	}
	if err := store.DeleteObject(ctx, "tenant", "a.1"); err != nil {
		t.Fatal(err)
	}
	putTestBytes(t, store, "tenant", "a-0", nil) // A key behind the saved cursor.
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "a", Cursor: page.NextCursor, Limit: 3}); !slices.Equal(got, want[2:len(want)-1]) {
		t.Fatalf("resume after deletion = %q", got)
	}
	if err := store.DeleteTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	if page, err := store.ListObjectKeys(ctx, "tenant", ListObjectKeysOptions{}); err != nil || len(page.Keys) != 0 || page.NextCursor != "" {
		t.Fatalf("detached tenant = %+v, %v", page, err)
	}
	putTestBytes(t, store, "tenant", "a-new", nil)
	if _, err := store.ListObjectKeys(ctx, "tenant", ListObjectKeysOptions{Prefix: "a", Cursor: page.NextCursor}); !errors.Is(err, ErrConflict) {
		t.Fatalf("old tenant cursor: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.ListObjectKeys(canceled, "tenant", ListObjectKeysOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled list: %v", err)
	}
}

// objectKeyTestDirectory sets up in-memory directory entries for scan and allocation
// tests. Empty directories model ranges where no file keys can be returned.
func objectKeyTestDirectory(width int, kind string) *metadata {
	meta := newMetadata()
	meta.Tenants["tenant"] = 1
	meta.Inodes[1] = &inodeRecord{InodeID: 1, TenantID: "tenant", Kind: fileKindDir, State: fileStateActive}
	entries := make(map[string]uint64, width+1)
	meta.DirEntries[1] = entries
	for i := range width {
		id := uint64(i + 2)
		name := fmt.Sprintf("%064x", i)
		meta.Inodes[id] = &inodeRecord{InodeID: id, TenantID: "tenant", ParentInode: 1, Kind: kind, Name: name, State: fileStateActive}
		entries[name] = id
	}
	id := uint64(width + 2)
	meta.Inodes[id] = &inodeRecord{InodeID: id, TenantID: "tenant", ParentInode: 1, Kind: fileKindFile, Name: "z", State: fileStateDegraded}
	entries["z"] = id
	meta.NextInodeID = id + 1
	meta.buildDirectoryIndexes()
	return meta
}

func TestListObjectKeysScanBudget(t *testing.T) {
	meta := objectKeyTestDirectory(objectKeyScanBudget*2, fileKindDir)
	boundary := fmt.Sprintf("%064x", objectKeyScanBudget*2-1)
	parent := meta.DirEntries[1][boundary]
	leafID := meta.NextInodeID
	meta.NextInodeID++
	meta.DirEntries[parent] = map[string]uint64{"file": leafID}
	meta.Inodes[leafID] = &inodeRecord{InodeID: leafID, TenantID: "tenant", ParentInode: parent, Name: "file", Kind: fileKindFile, State: fileStateActive}
	store := &Store{cfg: DefaultConfig(), meta: meta}
	ctx := testContext(t)
	var cursor string
	for range 2 {
		page, err := store.ListObjectKeys(ctx, "tenant", ListObjectKeysOptions{Cursor: cursor})
		if err != nil || len(page.Keys) != 0 || page.NextCursor == "" || page.NextCursor == cursor {
			t.Fatalf("want empty continuation with progress: %+v, %v", page, err)
		}
		cursor = page.NextCursor
	}
	page, err := store.ListObjectKeys(ctx, "tenant", ListObjectKeysOptions{Cursor: cursor})
	if err != nil || !slices.Equal(page.Keys, []string{boundary + "/file", "z"}) || page.NextCursor != "" {
		t.Fatalf("after empty directories: %+v, %v", page, err)
	}
}

func TestListObjectKeysRecoversWideDirectory(t *testing.T) {
	fsys, store := openFaultStore(t)
	ctx := testContext(t)
	if err := store.MkdirAll("tenant/wide/nested", 0o755); err != nil {
		t.Fatal(err)
	}
	putTestBytes(t, store, "tenant", "wide/nested/old", nil)
	for i := range maxUnindexedDirectoryEntries {
		putTestBytes(t, store, "tenant", fmt.Sprintf("wide/k%03d", i), nil)
	}
	if err := forceCheckpoint(store); err != nil {
		t.Fatal(err)
	}
	fsys.failRenamesContaining("SUPER", 1)
	if err := store.Rename("tenant/wide/nested", "tenant/wide/live"); !errors.Is(err, errInjectedFSFault) {
		t.Fatalf("applied rename fault: %v", err)
	}
	fsys.failSyncsTo(store.metaLogName, 1)
	if err := store.Rename("tenant/wide/live", "tenant/wide/recovered"); !errors.Is(err, errInjectedFSFault) {
		t.Fatalf("WAL sync fault: %v", err)
	}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "wide/live/"}); !slices.Equal(got, []string{"wide/live/old"}) {
		t.Fatalf("committed namespace after failure = %q", got)
	}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "wide/recovered/"}); len(got) != 0 {
		t.Fatalf("unapplied rename visible: %q", got)
	}
	simulateCrashWithoutCheckpoint(t, store)
	store, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	store.metaMu.RLock()
	wide, err := store.resolvePathLocked("tenant", "wide")
	indexed := err == nil && store.meta.directoryKeys[wide.InodeID] != nil
	store.metaMu.RUnlock()
	if !indexed {
		t.Fatalf("wide directory index was not rebuilt: %v", err)
	}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "wide/recovered/"}); !slices.Equal(got, []string{"wide/recovered/old"}) {
		t.Fatalf("replayed namespace = %q", got)
	}
	if _, err := store.StatObject(ctx, "tenant", "wide/recovered/old"); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveAll("tenant/wide"); err != nil {
		t.Fatal(err)
	}
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{}); len(got) != 0 {
		t.Fatalf("detached subtree visible before GC: %q", got)
	}
	if err := forceCheckpoint(store); err != nil {
		t.Fatal(err)
	}
	store.metaMu.RLock()
	indexed = store.meta.directoryKeys[wide.InodeID] != nil
	store.metaMu.RUnlock()
	if indexed {
		t.Fatal("compaction retained the detached directory index")
	}
}

func TestChaosListObjectKeysNamespaceChanges(t *testing.T) {
	_, store := openFaultStore(t)
	ctx := testContext(t)
	for _, dir := range []string{"a", "a-"} {
		if err := store.MkdirAll("tenant/"+dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for i := range maxUnindexedDirectoryEntries + 2 {
		putTestBytes(t, store, "tenant", fmt.Sprintf("a/k%03d", i), nil)
	}
	readCtx, stop := context.WithCancel(ctx)
	started := make(chan struct{})
	readerDone := make(chan error, 1)
	go func() {
		defer close(readerDone)
		opts := ListObjectKeysOptions{Prefix: "a", Limit: 7}
		for i := 0; readCtx.Err() == nil; i++ {
			page, err := store.ListObjectKeys(readCtx, "tenant", opts)
			if i == 0 {
				close(started)
			}
			if err != nil {
				if readCtx.Err() == nil {
					readerDone <- err
				}
				return
			}
			if len(page.Keys) > opts.Limit || !slices.IsSorted(page.Keys) ||
				(page.NextCursor != "" && page.NextCursor == opts.Cursor) {
				readerDone <- fmt.Errorf("invalid concurrent page: %+v", page)
				return
			}
			opts.Cursor = page.NextCursor
		}
	}()
	defer func() {
		stop()
		if err := <-readerDone; err != nil {
			t.Error(err)
		}
	}()
	<-started
	rng := rand.New(rand.NewSource(42))
	order := rng.Perm(maxUnindexedDirectoryEntries + 2)
	for _, i := range order[:maxUnindexedDirectoryEntries-minIndexedDirectoryEntries+4] {
		name := fmt.Sprintf("k%03d", i)
		if i%3 == 0 {
			if err := store.Rename("tenant/a/"+name, "tenant/a-/"+name); err != nil {
				t.Fatal(err)
			}
		} else if err := store.DeleteObject(ctx, "tenant", "a/"+name); err != nil {
			t.Fatal(err)
		}
	}
	store.metaMu.RLock()
	small, err := store.resolvePathLocked("tenant", "a")
	indexed := err == nil && store.meta.directoryKeys[small.InodeID] != nil
	store.metaMu.RUnlock()
	if err != nil || indexed {
		t.Fatalf("shrunk directory retained its index: %v", err)
	}
	if err := store.Rename("tenant/a", "tenant/a."); err != nil {
		t.Fatal(err)
	}
	var want []string
	if err := store.WalkTenant(ctx, "tenant", func(entry WalkResult) bool {
		if entry.Inode.Kind == fileKindFile && strings.HasPrefix(entry.Path, "a") {
			want = append(want, entry.Path)
		}
		return true
	}, &WalkOptions{Workers: 1}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(want)
	if got := collectObjectKeys(t, store, "tenant", ListObjectKeysOptions{Prefix: "a", Limit: 7}); !slices.Equal(got, want) {
		t.Fatalf("scan after namespace changes = %q, want %q", got, want)
	}
}
