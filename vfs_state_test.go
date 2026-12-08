package blobfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"
)

func openVFSFile(t *testing.T, store *Store, path string, flags int) afero.File {
	t.Helper()
	file, err := store.OpenFile(path, flags, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func assertVFSContent(t *testing.T, file afero.File, want string) {
	t.Helper()
	data := make([]byte, len(want)+1)
	n, err := file.ReadAt(data, 0)
	if n != len(want) || !errors.Is(err, io.EOF) || string(data[:n]) != want {
		t.Fatalf("content = %q, %v; want %q and EOF", data[:n], err, want)
	}
}

func assertVFSResourcesReleased(t *testing.T, store *Store) {
	t.Helper()
	store.metaMu.RLock()
	open := len(store.vfsFiles)
	store.metaMu.RUnlock()
	if open != 0 || openWriteSessionCount(store) != 0 {
		t.Fatalf("open states=%d, sessions=%d", open, openWriteSessionCount(store))
	}
	if count := countRegularFiles(t, store.fs, filepath.Join(store.stagingDir, "sessions")); count != 0 {
		t.Fatalf("remaining staging sessions: %d", count)
	}
}

func TestVFSCreateAndSharedContentVisibility(t *testing.T) {
	store := openTestStore(t)
	writer := openVFSFile(t, store, "tenant-a/file", os.O_CREATE|os.O_RDWR)
	stat, err := store.Stat("tenant-a/file")
	if err != nil || stat.Size() != 0 {
		t.Fatalf("new file: %+v, %v", stat, err)
	}
	reader := openVFSFile(t, store, "tenant-a/file", os.O_RDONLY)
	snapshot, err := store.OpenObject(testContext(t), "tenant-a", "file")
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if _, err := writer.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != "abc" {
		t.Fatalf("live reader: %q, %v", data, err)
	}
	appender := openVFSFile(t, store, "tenant-a/file", os.O_CREATE|os.O_RDWR|os.O_APPEND)
	if _, err := appender.Write([]byte("def")); err != nil {
		t.Fatal(err)
	}
	data, err = io.ReadAll(reader)
	if err != nil || string(data) != "def" {
		t.Fatalf("read after prior EOF: %q, %v", data, err)
	}
	if pos, err := writer.Seek(0, io.SeekCurrent); err != nil || pos != 3 {
		t.Fatalf("independent writer offset: %d, %v", pos, err)
	}
	stat, err = store.Stat("tenant-a/file")
	if err != nil || stat.Size() != 6 {
		t.Fatalf("path stat: %+v, %v", stat, err)
	}
	if stat, err := reader.Stat(); err != nil || stat.Size() != 6 {
		t.Fatalf("handle stat: %+v, %v", stat, err)
	}
	entries, err := afero.ReadDir(store, "tenant-a")
	if err != nil || len(entries) != 1 || entries[0].Size() != 6 {
		t.Fatalf("directory stat: %+v, %v", entries, err)
	}
	if info, err := store.StatObject(testContext(t), "tenant-a", "file"); err != nil || info.Size != 0 {
		t.Fatalf("committed empty version: %+v, %v", info, err)
	}
	if err := appender.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := readTestBytes(t, store, "tenant-a", "file"); string(got) != "abcdef" {
		t.Fatalf("committed content: %q", got)
	}
	if data, err := io.ReadAll(snapshot); err != nil || len(data) != 0 {
		t.Fatalf("object snapshot changed: %q, %v", data, err)
	}
	for _, file := range []afero.File{writer, appender, reader} {
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSConcurrentCreate(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		t.Run(strconv.FormatBool(exclusive), func(t *testing.T) {
			_, store := openFaultStore(t)
			const workers = 12
			flags := os.O_CREATE | os.O_RDWR
			if exclusive {
				flags |= os.O_EXCL
			}
			type result struct {
				file afero.File
				err  error
			}
			results := make(chan result, workers)
			start := make(chan struct{})
			for range workers {
				go func() {
					<-start
					file, err := store.OpenFile("tenant-a/file", flags, 0o644)
					results <- result{file, err}
				}()
			}
			close(start)
			var files []afero.File
			for range workers {
				r := <-results
				if r.err == nil {
					files = append(files, r.file)
				} else if !exclusive || !errors.Is(r.err, fs.ErrExist) {
					t.Fatalf("create: %v", r.err)
				}
			}
			want := workers
			if exclusive {
				want = 1
			}
			if len(files) != want {
				t.Fatalf("successful creates=%d, want %d", len(files), want)
			}
			for i, file := range files {
				if _, err := file.WriteAt([]byte{byte('a' + i)}, int64(i)); err != nil {
					t.Fatal(err)
				}
			}
			wantData := make([]byte, len(files))
			for i, file := range files {
				wantData[i] = byte('a' + i)
				if err := file.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if got := readTestBytes(t, store, "tenant-a", "file"); !bytes.Equal(got, wantData) {
				t.Fatalf("shared create content: %q, want %q", got, wantData)
			}
			if _, err := store.OpenFile("tenant-a/file", flags|os.O_EXCL, 0o644); !errors.Is(err, fs.ErrExist) {
				t.Fatalf("exclusive open after all handles closed: %v", err)
			}
			assertVFSResourcesReleased(t, store)
		})
	}
}

func TestVFSAccessModes(t *testing.T) {
	for _, tc := range []struct {
		name        string
		flags       int
		read, write bool
	}{
		{"read", os.O_RDONLY, true, false},
		{"write", os.O_WRONLY, false, true},
		{"read write", os.O_RDWR, true, true},
		{"read create", os.O_RDONLY | os.O_CREATE, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := openTestStore(t)
			putTestBytes(t, store, "tenant-a", "file", []byte("abc"))
			file := openVFSFile(t, store, "tenant-a/file", tc.flags)
			_, readErr := file.ReadAt(make([]byte, 1), 0)
			if (readErr == nil) != tc.read || (!tc.read && !errors.Is(readErr, fs.ErrPermission)) {
				t.Fatalf("read: %v", readErr)
			}
			_, writeErr := file.WriteAt([]byte("x"), 0)
			if (writeErr == nil) != tc.write || (!tc.write && !errors.Is(writeErr, fs.ErrPermission)) {
				t.Fatalf("write: %v", writeErr)
			}
			truncateErr := file.Truncate(1)
			if (truncateErr == nil) != tc.write || (!tc.write && !errors.Is(truncateErr, fs.ErrPermission)) {
				t.Fatalf("truncate: %v", truncateErr)
			}
		})
	}
	store := openTestStore(t)
	file := openVFSFile(t, store, "tenant-a/empty", os.O_RDONLY|os.O_CREATE)
	assertVFSContent(t, file, "")
	if _, err := file.Write(nil); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("read-only zero write: %v", err)
	}
	if openWriteSessionCount(store) != 0 {
		t.Fatal("read-only create reserved a write session")
	}
	if _, err := store.OpenFile("tenant-a/invalid", os.O_WRONLY|os.O_RDWR|os.O_CREATE, 0o644); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("invalid access: %v", err)
	}
	if _, err := store.OpenFile("tenant-a/empty", os.O_RDONLY|os.O_TRUNC, 0); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("read-only truncation: %v", err)
	}
	appender := openVFSFile(t, store, "tenant-a/empty", os.O_WRONLY|os.O_APPEND)
	if _, err := appender.WriteAt([]byte("x"), 0); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("append WriteAt: %v", err)
	}
}

func TestVFSTruncateKeepsIndependentOffsets(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("0123456789"))
	writer := openVFSFile(t, store, "tenant-a/file", os.O_RDWR)
	reader := openVFSFile(t, store, "tenant-a/file", os.O_RDONLY)
	if _, err := writer.Seek(8, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := writer.Truncate(2); err != nil {
		t.Fatal(err)
	}
	if pos, err := writer.Seek(0, io.SeekCurrent); err != nil || pos != 8 {
		t.Fatalf("offset: %d, %v", pos, err)
	}
	assertVFSContent(t, reader, "01")
	if _, err := writer.Write([]byte("Z")); err != nil {
		t.Fatal(err)
	}
	assertVFSContent(t, reader, "01"+strings.Repeat("\x00", 6)+"Z")
	if err := writer.Truncate(12); err != nil {
		t.Fatal(err)
	}
	if pos, err := writer.Seek(0, io.SeekCurrent); err != nil || pos != 9 {
		t.Fatalf("extended offset: %d, %v", pos, err)
	}
	assertVFSContent(t, reader, "01"+strings.Repeat("\x00", 6)+"Z"+strings.Repeat("\x00", 3))
	truncater := openVFSFile(t, store, "tenant-a/file", os.O_RDWR|os.O_TRUNC)
	assertVFSContent(t, reader, "")
	if _, err := truncater.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	assertVFSContent(t, reader, "new")
	if pos, _ := writer.Seek(0, io.SeekCurrent); pos != 9 {
		t.Fatalf("another handle changed offset: %d", pos)
	}
}

func TestVFSRenameOpenFileAndParent(t *testing.T) {
	store := openTestStore(t)
	if err := store.MkdirAll("tenant-a/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	putTestBytes(t, store, "tenant-a", "dir/target", []byte("old"))
	oldTarget := openVFSFile(t, store, "tenant-a/dir/target", os.O_RDONLY)
	oldWriter := openVFSFile(t, store, "tenant-a/dir/target", os.O_RDWR)
	source := openVFSFile(t, store, "tenant-a/dir/temp", os.O_CREATE|os.O_RDWR)
	if _, err := source.Write([]byte("fresh")); err != nil {
		t.Fatal(err)
	}
	if err := store.Rename("tenant-a/dir/temp", "tenant-a/dir/target"); err != nil {
		t.Fatal(err)
	}
	if got := readTestBytes(t, store, "tenant-a", "dir/target"); string(got) != "fresh" {
		t.Fatalf("renamed content: %q", got)
	}
	assertVFSContent(t, oldTarget, "old")
	if _, err := oldWriter.WriteAt([]byte("stale"), 0); err != nil {
		t.Fatal(err)
	}
	if err := oldWriter.Close(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("replaced writer: %v", err)
	}
	if err := store.Rename("tenant-a/dir", "tenant-a/moved"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.WriteAt([]byte("F"), 0); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if got := readTestBytes(t, store, "tenant-a", "moved/target"); string(got) != "Fresh" {
		t.Fatalf("parent rename content: %q", got)
	}
	if _, err := store.Stat("tenant-a/dir/temp"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("old path: %v", err)
	}
	if source.Name() != "tenant-a/dir/temp" {
		t.Fatalf("handle name: %q", source.Name())
	}
	if err := oldTarget.Close(); err != nil {
		t.Fatal(err)
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSUnlinkedHandlesKeepIdentity(t *testing.T) {
	for _, kind := range []string{"file", "directory", "tenant"} {
		t.Run(kind, func(t *testing.T) {
			_, store := openFaultStore(t)
			if err := store.MkdirAll("tenant-a/dir", 0o755); err != nil {
				t.Fatal(err)
			}
			old := putTestBytes(t, store, "tenant-a", "dir/file", []byte("original"))
			writer := openVFSFile(t, store, "tenant-a/dir/file", os.O_RDWR)
			reader := openVFSFile(t, store, "tenant-a/dir/file", os.O_RDONLY)
			snapshot, err := store.OpenObject(testContext(t), "tenant-a", "dir/file")
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.Close()
			switch kind {
			case "file":
				err = store.Remove("tenant-a/dir/file")
			case "directory":
				err = store.RemoveAll("tenant-a/dir")
			case "tenant":
				err = store.DeleteTenant(testContext(t), "tenant-a")
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.Sync(); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("detached inode before GC: %v", err)
			}
			if err := store.MkdirAll("tenant-a/dir", 0o755); err != nil {
				t.Fatal(err)
			}
			fresh := putTestBytes(t, store, "tenant-a", "dir/file", []byte("replacement"))
			if old.FileID == fresh.FileID || old.Generation != fresh.Generation {
				t.Fatalf("identity fixture: old=%+v new=%+v", old, fresh)
			}
			assertVFSContent(t, reader, "original")
			if _, err := writer.WriteAt([]byte("stale"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := store.RunGC(testContext(t), GCOptions{Compact: true}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Sync(); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("unlinked sync: %v", err)
			}
			if err := writer.Close(); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("unlinked close: %v", err)
			}
			if got := readTestBytes(t, store, "tenant-a", "dir/file"); string(got) != "replacement" {
				t.Fatalf("new inode overwritten: %q", got)
			}
			if data, err := io.ReadAll(snapshot); err != nil || string(data) != "original" {
				t.Fatalf("pinned snapshot: %q, %v", data, err)
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
			assertVFSResourcesReleased(t, store)
		})
	}
}

func TestVFSObjectWritesAndMetadataCoordination(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("initial"))
	reader := openVFSFile(t, store, "tenant-a/file", os.O_RDONLY)
	writer := openVFSFile(t, store, "tenant-a/file", os.O_CREATE|os.O_RDWR)
	before, _ := store.StatObject(testContext(t), "tenant-a", "file")
	putTestBytes(t, store, "tenant-a", "file", []byte("external"))
	assertVFSContent(t, reader, "external")
	if _, err := writer.WriteAt([]byte("V"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(testContext(t), "tenant-a", "file", strings.NewReader("overwrite"), nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("dirty object write: %v", err)
	}
	if _, err := store.UpdateMetadata(testContext(t), "tenant-a", "file", map[string]string{"key": "current"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Chmod("tenant-a/file", 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.Chown("tenant-a/file", 12, 34); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(12345, 0)
	if err := store.Chtimes("tenant-a/file", mtime, mtime); err != nil {
		t.Fatal(err)
	}
	if err := writer.Sync(); err != nil {
		t.Fatal(err)
	}
	assertVFSContent(t, reader, "Vxternal")
	after, err := store.StatObject(testContext(t), "tenant-a", "file")
	if err != nil || after.FileID != before.FileID || after.Options["key"] != "current" {
		t.Fatalf("metadata: %+v, %v", after, err)
	}
	stat, err := writer.Stat()
	if err != nil || stat.Mode().Perm() != 0o600 || !stat.ModTime().Equal(mtime) {
		t.Fatalf("file metadata: %+v, %v", stat, err)
	}
	store.metaMu.RLock()
	inode := store.meta.Inodes[writer.(*blobVFSFile).state.inodeID]
	uid, gid := inode.UID, inode.GID
	store.metaMu.RUnlock()
	if uid != 12 || gid != 34 {
		t.Fatalf("ownership: %d:%d", uid, gid)
	}
	generation := after.Generation
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	after, _ = store.StatObject(testContext(t), "tenant-a", "file")
	if after.Generation != generation {
		t.Fatalf("clean close advanced generation: %d -> %d", generation, after.Generation)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSSharedSessionLimitAndLifetime(t *testing.T) {
	cfg := testConfig()
	cfg.GC.BackgroundGCInterval = 0
	cfg.MaxOpenWriteSessions = 1
	store := openTestStoreWithConfig(t, cfg)
	putTestBytes(t, store, "tenant-a", "a", bytes.Repeat([]byte("x"), 4096))
	putTestBytes(t, store, "tenant-a", "b", []byte("b"))
	reader := openVFSFile(t, store, "tenant-a/a", os.O_RDONLY)
	first := openVFSFile(t, store, "tenant-a/a", os.O_RDWR)
	second := openVFSFile(t, store, "tenant-a/a", os.O_RDWR)
	if openWriteSessionCount(store) != 1 || countRegularFiles(t, store.fs, filepath.Join(store.stagingDir, "sessions")) != 1 {
		t.Fatal("same inode allocated multiple sessions")
	}
	if _, err := store.OpenFile("tenant-a/b", os.O_RDWR, 0); !errors.Is(err, ErrTooManyOpenWriteSessions) {
		t.Fatalf("limit: %v", err)
	}
	for _, file := range []afero.File{first, second} {
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if openWriteSessionCount(store) != 1 {
		t.Fatal("reader lost its shared content ownership")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	assertVFSResourcesReleased(t, store)
	last := openVFSFile(t, store, "tenant-a/b", os.O_RDWR)
	if err := last.Close(); err != nil {
		t.Fatal(err)
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSSyncFailureResultsAndRename(t *testing.T) {
	for _, stage := range []string{"prepare", "super", "checkpoint"} {
		t.Run(stage, func(t *testing.T) {
			fsys, store := openFaultStore(t)
			writer := openVFSFile(t, store, "tenant-a/source", os.O_CREATE|os.O_RDWR)
			putTestBytes(t, store, "tenant-a", "target", []byte("target"))
			if _, err := writer.Write([]byte("new unique payload")); err != nil {
				t.Fatal(err)
			}
			switch stage {
			case "prepare":
				fsys.failWritesTo(".blob", 1)
			case "super":
				fsys.failRenamesContaining("SUPER", 1)
			case "checkpoint":
				store.metaMu.Lock()
				store.commitsSinceCheckpoint = metaCheckpointInterval - 1
				store.metaMu.Unlock()
				fsys.failSyncsTo("checkpoint_next/tenants.jsonl", 1)
			}
			if err := store.Rename("tenant-a/source", "tenant-a/target"); !errors.Is(err, errInjectedFSFault) {
				t.Fatalf("rename failure: %v", err)
			}
			if got := readTestBytes(t, store, "tenant-a", "target"); string(got) != "target" {
				t.Fatalf("target replaced on failure: %q", got)
			}
			before, _ := store.StatObject(testContext(t), "tenant-a", "source")
			if err := writer.Sync(); err != nil {
				t.Fatalf("retry sync: %v", err)
			}
			after, _ := store.StatObject(testContext(t), "tenant-a", "source")
			if stage != "prepare" && after.Generation != before.Generation {
				t.Fatal("maintenance error repeated the applied transaction")
			}
			if err := store.Rename("tenant-a/source", "tenant-a/target"); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			simulateCrashWithoutCheckpoint(t, store)
			reopened, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if got := readTestBytes(t, reopened, "tenant-a", "target"); string(got) != "new unique payload" {
				t.Fatalf("recovered replacement: %q", got)
			}
		})
	}
}

func TestVFSCloseReleasesOnFailure(t *testing.T) {
	for _, failure := range []string{"prepare", "wal", "close", "remove"} {
		t.Run(failure, func(t *testing.T) {
			fsys, store := openFaultStore(t)
			writer := openVFSFile(t, store, "tenant-a/file", os.O_CREATE|os.O_RDWR)
			if _, err := writer.Write([]byte("uncommitted value")); err != nil {
				t.Fatal(err)
			}
			wantErr := errInjectedFSFault
			switch failure {
			case "prepare":
				fsys.failWritesTo(".blob", 1)
			case "wal":
				fsys.failSyncsTo(store.metaLogName, 1)
			case "close":
				fsys.failClosesTo(".tmp", 1)
				wantErr = errInjectedCloseFault
			case "remove":
				fsys.failRemovesContaining("sessions/session-", 1)
			}
			if err := writer.Close(); !errors.Is(err, wantErr) {
				t.Fatalf("close: %v", err)
			}
			if _, err := writer.Seek(0, io.SeekStart); !errors.Is(err, afero.ErrFileClosed) {
				t.Fatalf("handle remained open: %v", err)
			}
			if err := writer.Close(); err != nil {
				t.Fatalf("repeated close: %v", err)
			}
			if openWriteSessionCount(store) != 0 {
				t.Fatal("close leaked capacity")
			}
			store.metaMu.RLock()
			open := len(store.vfsFiles)
			store.metaMu.RUnlock()
			if open != 0 {
				t.Fatal("close leaked inode state")
			}
			if failure == "wal" {
				if err := store.Close(); !errors.Is(err, errInjectedFSFault) {
					t.Fatalf("read-only close: %v", err)
				}
			} else if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			want := "uncommitted value"
			if failure == "prepare" {
				want = ""
			}
			if got := readTestBytes(t, reopened, "tenant-a", "file"); string(got) != want {
				t.Fatalf("recovery content: %q, want %q", got, want)
			}
			assertVFSResourcesReleased(t, reopened)
		})
	}
}

func TestChaosVFSIdentityAndSharedReaders(t *testing.T) {
	_, store := openFaultStore(t)
	rng := rand.New(rand.NewSource(20261208))
	for round := range 12 {
		dir := fmt.Sprintf("tenant-a/round-%d", round)
		if err := store.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		path := dir + "/file"
		writer := openVFSFile(t, store, path, os.O_CREATE|os.O_RDWR)
		if _, err := writer.Write([]byte("OLD00000")); err != nil {
			t.Fatal(err)
		}
		reader := openVFSFile(t, store, path, os.O_RDONLY)
		started := make(chan struct{})
		failures := make(chan error, 2)
		var lastSyncErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 10 {
				_, err := writer.WriteAt([]byte(fmt.Sprintf("OLD%05d", i)), 0)
				if i == 0 {
					close(started)
				}
				if err == nil {
					lastSyncErr = writer.Sync()
					err = lastSyncErr
				}
				if err != nil && !errors.Is(err, fs.ErrNotExist) {
					failures <- err
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			buffer := make([]byte, 8)
			for range 20 {
				n, err := reader.ReadAt(buffer, 0)
				if err != nil || n != 8 || !bytes.HasPrefix(buffer, []byte("OLD")) {
					failures <- fmt.Errorf("shared read %q: %w", buffer, err)
					return
				}
			}
		}()
		<-started
		kind := rng.Intn(3)
		if kind == 0 {
			if err := store.Rename(path, dir+"/moved"); err != nil {
				t.Fatal(err)
			}
		} else {
			var err error
			if kind == 1 {
				err = store.Remove(path)
			} else {
				err = store.RemoveAll(dir)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := store.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			_, rel, _, err := store.splitVFSPath(path)
			if err != nil {
				t.Fatal(err)
			}
			putTestBytes(t, store, "tenant-a", rel, []byte("NEW00000"))
		}
		if _, err := store.RunGC(testContext(t), GCOptions{Compact: true}); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		close(failures)
		for err := range failures {
			t.Fatal(err)
		}
		closeErr := writer.Close()
		if errors.Is(lastSyncErr, fs.ErrNotExist) {
			if !errors.Is(closeErr, fs.ErrNotExist) {
				t.Fatalf("dirty unlinked close: %v", closeErr)
			}
		} else if closeErr != nil {
			t.Fatalf("clean or reachable close: %v", closeErr)
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		name, want := fmt.Sprintf("round-%d/file", round), "NEW00000"
		if kind == 0 {
			name, want = fmt.Sprintf("round-%d/moved", round), "OLD00009"
		}
		if got := readTestBytes(t, store, "tenant-a", name); string(got) != want {
			t.Fatalf("identity changed: %q, want %q", got, want)
		}
		assertVFSResourcesReleased(t, store)
	}
}

func TestVFSCreateCancellationBeforeCommitReleasesPreparation(t *testing.T) {
	fsys, store := openFaultStore(t)
	if err := store.MkdirAll("tenant-a/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fsys.mu.Lock()
	fsys.writeHook = func(name string, _ []byte) {
		if strings.HasSuffix(name, ".blob") {
			cancel()
		}
	}
	fsys.mu.Unlock()
	if _, err := store.OpenFileContext(ctx, "tenant-a/dir/new", os.O_CREATE|os.O_RDWR, 0o644); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled create: %v", err)
	}
	if _, err := store.Stat("tenant-a/dir/new"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("pre-commit cancellation published the name: %v", err)
	}
	assertVFSResourcesReleased(t, store)
	if count := countRegularFiles(t, fsys, store.segmentsDir); count != 0 {
		t.Fatalf("pre-commit cancellation retained payloads: %d", count)
	}
}

func TestVFSSharedCloseRacesStoreClose(t *testing.T) {
	for range 4 {
		fsys, store := openFaultStore(t)
		first := openVFSFile(t, store, "tenant-a/file", os.O_CREATE|os.O_RDWR)
		if _, err := first.Write([]byte("base")); err != nil {
			t.Fatal(err)
		}
		if err := first.Sync(); err != nil {
			t.Fatal(err)
		}
		second := openVFSFile(t, store, "tenant-a/file", os.O_RDWR)
		reader := openVFSFile(t, store, "tenant-a/file", os.O_RDONLY)
		start := make(chan struct{})
		results := make(chan error, 4)
		var wg sync.WaitGroup
		for _, closeFile := range []afero.File{first, reader} {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; results <- closeFile.Close() }()
		}
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, err := second.WriteAt([]byte("next"), 0)
			results <- errors.Join(err, second.Close())
		}()
		go func() { defer wg.Done(); <-start; results <- store.Close() }()
		close(start)
		wg.Wait()
		close(results)
		for err := range results {
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, os.ErrClosed) && !errors.Is(err, afero.ErrFileClosed) {
				t.Fatal(err)
			}
		}
		assertVFSResourcesReleased(t, store)
		reopened, err := OpenFS(fsys, "/blobfs", testConfig())
		if err != nil {
			t.Fatal(err)
		}
		got := readTestBytes(t, reopened, "tenant-a", "file")
		if string(got) != "base" && string(got) != "next" {
			t.Fatalf("close race corrupted content: %q", got)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVFSConcurrentAppendPreservesEveryWrite(t *testing.T) {
	store := openTestStore(t)
	reader := openVFSFile(t, store, "tenant-a/file", os.O_RDONLY|os.O_CREATE)
	const writers, writes = 4, 16
	files := make([]afero.File, writers)
	for i := range files {
		files[i] = openVFSFile(t, store, "tenant-a/file", os.O_WRONLY|os.O_APPEND)
	}
	start := make(chan struct{})
	results := make(chan error, writers)
	for i, file := range files {
		go func() {
			<-start
			for range writes {
				if _, err := file.Write([]byte{byte('a' + i), '\n'}); err != nil {
					results <- err
					return
				}
			}
			results <- file.Close()
		}()
	}
	close(start)
	for range writers {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	data, err := io.ReadAll(reader)
	if err != nil || len(data) != writers*writes*2 {
		t.Fatalf("appended data: %d bytes, %v", len(data), err)
	}
	for i := range writers {
		if count := bytes.Count(data, []byte{byte('a' + i), '\n'}); count != writes {
			t.Fatalf("writer %d: %d records, want %d", i, count, writes)
		}
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSHandleContextsAreIndependent(t *testing.T) {
	store := openTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first, err := store.OpenFileContext(ctx, "tenant-a/file", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	second := openVFSFile(t, store, "tenant-a/file", os.O_RDWR)
	if _, err := first.Write([]byte("shared")); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := first.Close(); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled handle close: %v", err)
	}
	assertVFSContent(t, second, "shared")
	if err := second.Close(); err != nil {
		t.Fatalf("other handle inherited cancellation: %v", err)
	}
	if got := readTestBytes(t, store, "tenant-a", "file"); string(got) != "shared" {
		t.Fatalf("other handle commit: %q", got)
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSAppendOnlyMovesOffsetOnWrite(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("old"))
	file := openVFSFile(t, store, "tenant-a/file", os.O_RDWR|os.O_APPEND)
	if pos, err := file.Seek(0, io.SeekCurrent); err != nil || pos != 0 {
		t.Fatalf("initial append offset: %d, %v", pos, err)
	}
	buffer := make([]byte, 2)
	if n, err := file.Read(buffer); err != nil || n != 2 || string(buffer) != "ol" {
		t.Fatalf("initial append read: %q, %v", buffer, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if pos, err := file.Seek(0, io.SeekCurrent); err != nil || pos != 6 {
		t.Fatalf("append write offset: %d, %v", pos, err)
	}
	reader := openVFSFile(t, store, "tenant-a/file", os.O_RDONLY|os.O_APPEND)
	if n, err := reader.Read(buffer); err != nil || n != 2 || string(buffer) != "ol" {
		t.Fatalf("read-only append read: %q, %v", buffer, err)
	}
	assertVFSContent(t, reader, "oldnew")
	for _, handle := range []afero.File{file, reader} {
		if err := handle.Close(); err != nil {
			t.Fatal(err)
		}
	}
	assertVFSResourcesReleased(t, store)
}

func TestVFSDirectoryReadBoundsAndOwnership(t *testing.T) {
	store := openTestStore(t)
	if err := store.MkdirAll("tenant-a/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b", "c"} {
		putTestBytes(t, store, "tenant-a", "dir/"+name, []byte(name))
	}
	for _, mutate := range []bool{false, true} {
		t.Run(strconv.FormatBool(mutate), func(t *testing.T) {
			dir := openVFSFile(t, store, "tenant-a/dir", os.O_RDONLY)
			first, err := dir.Readdir(1)
			if err != nil || len(first) != 1 || first[0].Name() != "a" {
				t.Fatalf("first entry: %+v, %v", first, err)
			}
			count := math.MaxInt
			if mutate {
				_ = append(first, first[0])
				count = 2
			}
			rest, err := dir.Readdir(count)
			if err != nil || len(rest) != 2 || rest[0].Name() != "b" || rest[1].Name() != "c" {
				t.Fatalf("remaining entries: %+v, %v", rest, err)
			}
			if _, err := dir.Readdir(1); !errors.Is(err, io.EOF) {
				t.Fatalf("directory EOF: %v", err)
			}
		})
	}
}

func TestVFSRootListingUsesTenantMetadata(t *testing.T) {
	store := openTestStore(t)
	if err := store.MkdirAll("tenant-a/nested", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := store.Mkdir("tenant-b", 0o710); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(12345, 0)
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		if err := store.Chtimes(tenant, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := afero.ReadDir(store, "/")
	if err != nil || len(entries) != 2 {
		t.Fatalf("root listing: %+v, %v", entries, err)
	}
	for i, mode := range []os.FileMode{0o700, 0o710} {
		entry := entries[i]
		stat, err := store.Stat(entry.Name())
		if err != nil || !entry.IsDir() || entry.Mode().Perm() != mode || !entry.ModTime().Equal(mtime) || stat.Mode() != entry.Mode() || !stat.ModTime().Equal(entry.ModTime()) {
			t.Fatalf("tenant entry: %+v, stat=%+v, %v", entry, stat, err)
		}
	}
}

func TestVFSConcurrentTenantMkdir(t *testing.T) {
	store := openTestStore(t)
	const workers = 8
	start := make(chan struct{})
	results := make(chan error, workers)
	for range workers {
		go func() { <-start; results <- store.Mkdir("tenant-a", 0o700) }()
	}
	close(start)
	created := 0
	for range workers {
		err := <-results
		if err == nil {
			created++
		} else if !errors.Is(err, fs.ErrExist) {
			t.Fatal(err)
		}
	}
	if created != 1 {
		t.Fatalf("successful mkdirs: %d, want 1", created)
	}
}
