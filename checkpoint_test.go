package blobfs

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/afero"
)

func forceCheckpoint(store *Store) error {
	store.metaMu.Lock()
	defer store.metaMu.Unlock()
	return store.checkpointMetaLocked()
}

func TestCheckpointDurabilityOrdering(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("data"))
	fsys.trace = true
	if err := forceCheckpoint(store); err != nil {
		t.Fatal(err)
	}
	events := fsys.events
	synced := map[string]int{}
	published, super, removedLog := -1, -1, -1
	manifest := -1
	for i, event := range events {
		op, name, _ := strings.Cut(event, ":")
		switch op {
		case "sync":
			synced[name] = i
		case "remove":
			if name == "/blobfs/meta/txlog/000001.log" {
				removedLog = i
			}
		case "rename":
			if name == "/blobfs/meta/checkpoint" {
				published = i
			}
			if filepath.Base(name) == "SUPER0" || filepath.Base(name) == "SUPER1" {
				super = i
			}
			if name == "/blobfs/meta/checkpoint_next/manifest.json" {
				manifest = i
			}
		}
	}
	// Verify actual file contents are synced before the completion marker.
	for _, event := range events {
		op, name, _ := strings.Cut(event, ":")
		if op == "write" && strings.HasSuffix(name, ".jsonl") {
			index, ok := synced[name]
			if !ok || index >= manifest {
				t.Fatalf("unsynced shard before completion: %s\n%v", name, events)
			}
		}
	}
	if published < manifest || super < published || synced["/blobfs/meta/txlog"] < published {
		t.Fatalf("invalid publication order: %v", events)
	}
	// The old generation is removed only after SUPER and its directory Sync.
	if _, err := fsys.Stat("/blobfs/meta/txlog/000001.log"); !os.IsNotExist(err) {
		t.Fatalf("old log retained: %v", err)
	}
	if removedLog <= synced["/blobfs/meta"] {
		t.Fatalf("old log removed before durable SUPER: %v", events)
	}
	if synced["/blobfs/meta"] <= super {
		t.Fatalf("SUPER parent not synced: %v", events)
	}
}

func TestCheckpointFailureStagesRecoverOnReopen(t *testing.T) {
	cases := []struct {
		name   string
		inject func(*faultFS, *Store)
	}{
		{"shard-write", func(f *faultFS, _ *Store) { f.failWritesTo("tenants.jsonl", 1) }},
		{"shard-sync", func(f *faultFS, _ *Store) { f.failSyncsTo("tenants.jsonl", 1) }},
		{"shard-directory", func(f *faultFS, _ *Store) { f.failSyncsTo("checkpoint_next/inodes", 1) }},
		{"candidate-directory", func(f *faultFS, _ *Store) { f.failSyncsTo("checkpoint_next", 1) }},
		{"remove-current", func(f *faultFS, _ *Store) { f.failRemovesContaining("/meta/checkpoint", 1) }},
		{"publish", func(f *faultFS, _ *Store) { f.failRenamesContainingAfter("checkpoint_next", 2, 1) }},
		{"published-directory", func(f *faultFS, _ *Store) { f.failSyncsToAfter("/meta", 1, 1) }},
		{"new-log", func(f *faultFS, s *Store) { f.failSyncsTo(nextMetaLogName(s.metaLogName), 1) }},
		{"log-directory", func(f *faultFS, _ *Store) { f.failSyncsTo("/txlog", 1) }},
		{"super-rename", func(f *faultFS, _ *Store) { f.failRenamesContaining("SUPER", 1) }},
		{"super-directory", func(f *faultFS, _ *Store) { f.failSyncsToAfter("/meta", 2, 1) }},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			fsys, store := openFaultStore(t)
			putTestBytes(t, store, "tenant-a", "old", []byte("old data"))
			if err := forceCheckpoint(store); err != nil {
				t.Fatal(err)
			}
			putTestBytes(t, store, "tenant-a", "new", []byte("new data"))
			tt.inject(fsys, store)
			if err := forceCheckpoint(store); !errors.Is(err, errInjectedFSFault) {
				t.Fatalf("missing fault: %v", err)
			}
			simulateCrashWithoutCheckpoint(t, store)
			reopened, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			for _, name := range []string{"old", "new"} {
				if got := readTestBytes(t, reopened, "tenant-a", name); string(got) != name+" data" {
					t.Fatalf("recovery %s: %q", name, got)
				}
			}
		})
	}
}

func TestCheckpointRetryPreservesPreparedSnapshot(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "old", []byte("old"))
	if err := forceCheckpoint(store); err != nil {
		t.Fatal(err)
	}
	putTestBytes(t, store, "tenant-a", "new", []byte("new"))
	fsys.failRenamesContainingAfter("checkpoint_next", 2, 1)
	if err := forceCheckpoint(store); !errors.Is(err, errInjectedFSFault) {
		t.Fatal(err)
	}
	if _, err := fsys.Stat("/blobfs/meta/checkpoint"); !os.IsNotExist(err) {
		t.Fatalf("fixture current still present: %v", err)
	}
	// The retry must publish the saved candidate before beginning another snapshot.
	fsys.failWritesTo("tenants.jsonl", 1)
	if err := forceCheckpoint(store); !errors.Is(err, errInjectedFSFault) {
		t.Fatal(err)
	}
	simulateCrashWithoutCheckpoint(t, store)
	recovered, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if string(readTestBytes(t, recovered, "tenant-a", "old")) != "old" || string(readTestBytes(t, recovered, "tenant-a", "new")) != "new" {
		t.Fatal("retry discarded the only snapshot")
	}
}

func TestCheckpointRejectsIncompleteRecordsWithoutCleaningData(t *testing.T) {
	for _, damage := range []string{"truncate", "missing-file", "duplicate", "missing-group", "missing-meta", "missing-manifest"} {
		t.Run(damage, func(t *testing.T) {
			fsys, store := openFaultStore(t)
			putTestBytes(t, store, "tenant-a", "file", []byte("durable data"))
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			dir := "/blobfs/meta/checkpoint"
			data, err := afero.ReadFile(fsys, filepath.Join(dir, "manifest.json"))
			if err != nil {
				t.Fatal(err)
			}
			var manifest checkpointManifest
			if err := json.Unmarshal(data, &manifest); err != nil {
				t.Fatal(err)
			}
			var file string
			for _, name := range manifest.Shards["inodes"].Files {
				file = filepath.Join(dir, name)
				break
			}
			switch damage {
			case "truncate":
				err = afero.WriteFile(fsys, file, nil, 0o600)
			case "missing-file":
				err = fsys.Remove(file)
			case "duplicate":
				var row []byte
				row, err = afero.ReadFile(fsys, file)
				if err == nil {
					err = afero.WriteFile(fsys, file, append(row, row...), 0o600)
				}
			case "missing-group":
				delete(manifest.Shards, "chunks")
				err = writeJSONFile(fsys, filepath.Join(dir, "manifest.json"), manifest)
			case "missing-meta":
				err = fsys.Remove(filepath.Join(dir, "meta.json"))
			case "missing-manifest":
				err = fsys.Remove(filepath.Join(dir, "manifest.json"))
			}
			if err != nil {
				t.Fatal(err)
			}
			before := countRegularFiles(t, fsys, "/blobfs/data/segments")
			if reopened, err := OpenFS(fsys, "/blobfs", testConfig()); err == nil {
				reopened.Close()
				t.Fatal("corrupt checkpoint accepted")
			}
			if countRegularFiles(t, fsys, "/blobfs/data/segments") != before {
				t.Fatal("failed recovery deleted data")
			}
		})
	}
}

func TestInvalidCandidateKeepsCurrentCheckpoint(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("keep"))
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	dir := "/blobfs/meta/checkpoint_next"
	if err := fsys.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := afero.WriteFile(fsys, filepath.Join(dir, "manifest.json"), []byte(`{"version":2,"txid":999,"shards":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if string(readTestBytes(t, reopened, "tenant-a", "file")) != "keep" {
		t.Fatal("invalid candidate replaced complete snapshot")
	}
}

func TestCheckpointPreservesLargeTenantRootID(t *testing.T) {
	fsys := afero.NewMemMapFs()
	meta := newMetadata()
	root := uint64(1<<53) + 1
	meta.Tenants["tenant"] = root
	meta.Inodes[root] = &inodeRecord{InodeID: root, TenantID: "tenant", Kind: fileKindDir, State: fileStateActive}
	if err := saveCheckpoint(fsys, "/meta", meta); err != nil {
		t.Fatal(err)
	}
	recovered := newMetadata()
	if err := loadCheckpoint(fsys, "/meta", recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.Tenants["tenant"] != root {
		t.Fatalf("uint64 rounded: %d != %d", recovered.Tenants["tenant"], root)
	}
}

func TestShutdownMarkerRemovalMustSucceed(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("keep"))
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	fsys.failRemovesContaining(metaCleanShutdownFile, 1)
	if reopened, err := OpenFS(fsys, "/blobfs", testConfig()); !errors.Is(err, errInjectedFSFault) {
		if reopened != nil {
			reopened.Close()
		}
		t.Fatalf("marker fault: %v", err)
	}
	reopened, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if string(readTestBytes(t, reopened, "tenant-a", "file")) != "keep" {
		t.Fatal("marker failure changed data")
	}
}

func TestCandidateRecoveryRenameFailurePreservesSnapshot(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("keep"))
	fsys.failRenamesContainingAfter("checkpoint_next", 2, 1)
	if err := forceCheckpoint(store); !errors.Is(err, errInjectedFSFault) {
		t.Fatal(err)
	}
	simulateCrashWithoutCheckpoint(t, store)
	fsys.failRenamesContaining("checkpoint_next", 1)
	if reopened, err := OpenFS(fsys, "/blobfs", testConfig()); !errors.Is(err, errInjectedFSFault) {
		if reopened != nil {
			reopened.Close()
		}
		t.Fatalf("recovery rename fault: %v", err)
	}
	if _, err := readCheckpointDir(fsys, "/blobfs/meta/checkpoint_next"); err != nil {
		t.Fatalf("failed recovery discarded candidate: %v", err)
	}
	reopened, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if string(readTestBytes(t, reopened, "tenant-a", "file")) != "keep" {
		t.Fatal("candidate retry lost data")
	}
}

type checkpointReadFailureFS struct {
	afero.Fs
	path string
}

func (f *checkpointReadFailureFS) Open(name string) (afero.File, error) {
	if name == f.path {
		return nil, os.ErrPermission
	}
	return f.Fs.Open(name)
}

func TestCheckpointReadFailurePreservesPreparedState(t *testing.T) {
	for _, operation := range []string{"save", "open"} {
		t.Run(operation, func(t *testing.T) {
			fsys, store := openFaultStore(t)
			putTestBytes(t, store, "tenant-a", "old", []byte("old"))
			if err := forceCheckpoint(store); err != nil {
				t.Fatal(err)
			}
			putTestBytes(t, store, "tenant-a", "new", []byte("new"))
			fsys.failRenamesContainingAfter("checkpoint_next", 2, 1)
			if err := forceCheckpoint(store); !errors.Is(err, errInjectedFSFault) {
				t.Fatal(err)
			}
			wrapper := &checkpointReadFailureFS{Fs: fsys, path: "/blobfs/meta/checkpoint_next/manifest.json"}
			var err error
			if operation == "save" {
				store.fs = wrapper
				fsys.failWritesTo("tenants.jsonl", 1)
				err = forceCheckpoint(store)
				fsys.failWritesTo("", 0)
				simulateCrashWithoutCheckpoint(t, store)
			} else {
				simulateCrashWithoutCheckpoint(t, store)
				var opened *Store
				opened, err = OpenFS(wrapper, "/blobfs", testConfig())
				if opened != nil {
					_ = opened.Close()
				}
			}
			if !errors.Is(err, os.ErrPermission) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("filesystem error classification: %v", err)
			}
			if _, err := readCheckpointDir(fsys, "/blobfs/meta/checkpoint_next"); err != nil {
				t.Fatalf("candidate changed after failed read: %v", err)
			}
			reopened, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			for _, name := range []string{"old", "new"} {
				if string(readTestBytes(t, reopened, "tenant-a", name)) != name {
					t.Fatal("prepared snapshot lost data")
				}
			}
		})
	}
}
