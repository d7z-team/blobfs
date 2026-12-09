package blobfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/afero"
)

func TestTornLogTruncatedBeforeFurtherWrites(t *testing.T) {
	for _, payloadTail := range []bool{false, true} {
		t.Run(map[bool]string{false: "header", true: "payload"}[payloadTail], func(t *testing.T) {
			fsys, store := openFaultStore(t)
			putTestBytes(t, store, "tenant-a", "before", []byte("before"))
			path := filepath.Join(store.metaDir, "txlog", store.metaLogName)
			simulateCrashWithoutCheckpoint(t, store)
			data, err := afero.ReadFile(fsys, path)
			if err != nil {
				t.Fatal(err)
			}
			valid := len(data)
			tail := []byte{1, 2, 3}
			if payloadTail {
				tail = make([]byte, 14)
				binary.LittleEndian.PutUint32(tail, metaFrameMagic)
				binary.LittleEndian.PutUint32(tail[4:], 20)
			}
			if err := afero.WriteFile(fsys, path, append(data, tail...), 0o600); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			info, err := fsys.Stat(path)
			if err != nil || info.Size() != int64(valid) {
				t.Fatalf("tail retained: %+v %v", info, err)
			}
			health, err := reopened.Health(testContext(t))
			if err != nil || health.State != HealthDegraded {
				t.Fatalf("warning lost: %+v %v", health, err)
			}
			putTestBytes(t, reopened, "tenant-a", "after", []byte("after"))
			simulateCrashWithoutCheckpoint(t, reopened)
			recovered, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer recovered.Close()
			for _, name := range []string{"before", "after"} {
				if string(readTestBytes(t, recovered, "tenant-a", name)) != name {
					t.Fatal("repeated crash lost data")
				}
			}
		})
	}
}

func TestReplayCountsOnlyTransactionsAfterCheckpoint(t *testing.T) {
	fsys := afero.NewMemMapFs()
	path := "/active.log"
	file, err := fsys.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	for txID := uint64(1); txID <= 3; txID++ {
		if err := writeMetaTx(file, metaTx{TxID: txID}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := file.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	meta := newMetadata()
	meta.TxID = 2
	report, err := replayMetaLog(fsys, path, meta)
	if err != nil || meta.TxID != 3 || report.AppliedTransactions != 1 || len(report.ReplayWarnings) != 1 {
		t.Fatalf("replayed through %d, report %+v, error %v", meta.TxID, report, err)
	}
}

func TestTornLogTruncateFailurePreservesRecoveryInput(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("keep"))
	path := filepath.Join(store.metaDir, "txlog", store.metaLogName)
	simulateCrashWithoutCheckpoint(t, store)
	data, err := afero.ReadFile(fsys, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := afero.WriteFile(fsys, path, append(data, 1), 0o600); err != nil {
		t.Fatal(err)
	}
	fsys.truncateFailures = 1
	// The replay reader closes first, then the append handle closes on failure.
	fsys.failClosesTo(path, 2)
	if reopened, err := OpenFS(fsys, "/blobfs", testConfig()); !errors.Is(err, errInjectedFSFault) || !errors.Is(err, errInjectedCloseFault) {
		if reopened != nil {
			reopened.Close()
		}
		t.Fatalf("want both truncate and close faults, got %v", err)
	}
	reopened, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if string(readTestBytes(t, reopened, "tenant-a", "file")) != "keep" {
		t.Fatal("failed open changed data")
	}
}

func TestWALFailureBlocksWritesAndCheckpointUntilReopen(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "old", []byte("old"))
	path := filepath.Join(store.metaDir, "txlog", store.metaLogName)
	fsys.failSyncsTo(path, 1)
	if _, err := store.Put(testContext(t), "tenant-a", "uncertain", strings.NewReader("uncertain"), nil); !errors.Is(err, errInjectedFSFault) {
		t.Fatal(err)
	}
	before, err := afero.ReadFile(fsys, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(testContext(t), "tenant-a", "blocked", strings.NewReader("blocked"), nil); !errors.Is(err, errInjectedFSFault) {
		t.Fatalf("write did not stop: %v", err)
	}
	if err := forceCheckpoint(store); !errors.Is(err, errInjectedFSFault) {
		t.Fatalf("checkpoint did not stop: %v", err)
	}
	if string(readTestBytes(t, store, "tenant-a", "old")) != "old" {
		t.Fatal("committed snapshot should remain readable")
	}
	health, err := store.Health(testContext(t))
	if err != nil || health.Writable || health.State != HealthReadOnly {
		t.Fatalf("failed WAL health: %+v %v", health, err)
	}
	if err := store.Close(); !errors.Is(err, errInjectedFSFault) {
		t.Fatalf("close should preserve error: %v", err)
	}
	after, err := afero.ReadFile(fsys, path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("close discarded uncertain WAL: %v", err)
	}
	reopened, err := OpenFS(fsys, "/blobfs", testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if string(readTestBytes(t, reopened, "tenant-a", "uncertain")) != "uncertain" {
		t.Fatal("durable ambiguous write lost")
	}
}

func TestGCCommitFailureKeepsMovedPayload(t *testing.T) {
	for _, failure := range []string{"sync", "super"} {
		t.Run(failure, func(t *testing.T) {
			fsys, store := openFaultStore(t)
			store.cfg.Chunking = ChunkingConfig{Algorithm: "FastCDC", MinSize: 4, AvgSize: 4, MaxSize: 4}
			putTestBytes(t, store, "tenant-a", "file", []byte("aaaabbbbcccc"))
			putTestBytes(t, store, "tenant-a", "file", []byte("aaaa"))
			fsys.mu.Lock()
			fsys.writeHook = func(name string, data []byte) {
				if strings.HasSuffix(name, ".log") && bytes.Contains(data, []byte(`"segment_id":"0000000000000002"`)) && bytes.Contains(data, []byte(`"put_chunk"`)) {
					if failure == "sync" {
						fsys.failSyncsTo(name, 1)
					} else {
						fsys.failRenamesContaining("SUPER", 1)
					}
				}
			}
			fsys.mu.Unlock()
			if _, err := store.RunGC(testContext(t), GCOptions{Compact: true}); !errors.Is(err, errInjectedFSFault) {
				t.Fatalf("GC fault not reached: %v", err)
			}
			fsys.mu.Lock()
			fsys.writeHook = nil
			fsys.mu.Unlock()
			simulateCrashWithoutCheckpoint(t, store)
			reopened, err := OpenFS(fsys, "/blobfs", testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if string(readTestBytes(t, reopened, "tenant-a", "file")) != "aaaa" {
				t.Fatal("GC deleted a WAL-referenced segment")
			}
			if _, err := reopened.RunGC(testContext(t), GCOptions{Compact: true}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRecoveryRejectsTransactionGapsAndMissingSnapshot(t *testing.T) {
	fsys, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("keep"))
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	before := countRegularFiles(t, fsys, "/blobfs/data/segments")
	if err := fsys.RemoveAll("/blobfs/meta/checkpoint"); err != nil {
		t.Fatal(err)
	}
	if reopened, err := OpenFS(fsys, "/blobfs", testConfig()); !errors.Is(err, ErrCorrupt) {
		if reopened != nil {
			reopened.Close()
		}
		t.Fatalf("missing snapshot: %v", err)
	}
	if countRegularFiles(t, fsys, "/blobfs/data/segments") != before {
		t.Fatal("failed recovery cleaned payloads")
	}
	log, err := fsys.OpenFile("/gap.log", os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeMetaTx(log, metaTx{TxID: 2}); err != nil {
		t.Fatal(err)
	}
	log.Close()
	if _, err := replayMetaLog(fsys, "/gap.log", newMetadata()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("transaction gap accepted: %v", err)
	}
}

type shortWriteFile struct {
	afero.File
	call, shortOn int
}

func (f *shortWriteFile) Write(data []byte) (int, error) {
	f.call++
	if f.call == f.shortOn {
		return f.File.Write(data[:len(data)/2])
	}
	return f.File.Write(data)
}

func TestMetaFrameWriterRejectsShortAndOversizedWrites(t *testing.T) {
	fsys := afero.NewMemMapFs()
	for _, call := range []int{1, 2} {
		file, err := fsys.OpenFile("/short", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeMetaTx(&shortWriteFile{File: file, shortOn: call}, metaTx{TxID: 1}); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("short write %d: %v", call, err)
		}
		file.Close()
	}
	file, err := fsys.OpenFile("/oversized", os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	tx := metaTx{TxID: 1, Ops: []metaOp{{Type: "put_inode", Inode: &inodeRecord{Options: map[string]string{"large": strings.Repeat("x", maxMetaFrameSize)}}}}}
	if err := writeMetaTx(file, tx); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized: %v", err)
	}
	if info, err := file.Stat(); err != nil || info.Size() != 0 {
		t.Fatalf("oversized frame touched WAL: %+v %v", info, err)
	}
}

func TestRefCountWarningsSurviveCheckpointAndConcurrentReads(t *testing.T) {
	_, store := openFaultStore(t)
	var wg sync.WaitGroup
	for action := 0; action < 3; action++ {
		wg.Add(1)
		go func(action int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				switch action {
				case 0:
					store.metaMu.Lock()
					appendRefCountWarning(&store.refCountWarnings, "warning")
					store.metaMu.Unlock()
				case 1:
					_, _ = store.GetRefCountWarnings(testContext(t))
				case 2:
					_, _ = store.Diagnose(testContext(t), DiagnoseOptions{})
				}
			}
		}(action)
	}
	wg.Wait()
	if err := forceCheckpoint(store); err != nil {
		t.Fatal(err)
	}
	warnings, err := store.GetRefCountWarnings(testContext(t))
	if err != nil || len(warnings) != 100 {
		t.Fatal("checkpoint erased unresolved warnings")
	}
	if err := store.ClearRefCountWarnings(testContext(t)); err != nil {
		t.Fatal(err)
	}
	warnings, err = store.GetRefCountWarnings(testContext(t))
	if err != nil || len(warnings) != 0 {
		t.Fatal("explicit clear failed")
	}
}
