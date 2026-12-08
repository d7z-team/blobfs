package blobfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestChaosCheckpointFaultsAndRepeatedRecovery(t *testing.T) {
	for _, seed := range []int64{7, 41} {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			fsys, store := openFaultStore(t)
			defer func() { _ = store.Close() }()
			expected := map[string]string{}
			for step := 0; step < 12; step++ {
				name := fmt.Sprintf("file-%d", rng.Intn(4))
				value := fmt.Sprintf("seed-%d-step-%d", seed, step)
				putTestBytes(t, store, "tenant-a", name, []byte(value))
				expected[name] = value
				switch rng.Intn(6) {
				case 0:
					fsys.failSyncsTo("tenants.jsonl", 1)
				case 1:
					fsys.failRenamesContainingAfter("checkpoint_next", 2, 1)
				case 2:
					fsys.failSyncsTo(nextMetaLogName(store.metaLogName), 1)
				case 3:
					fsys.failRenamesContaining("SUPER", 1)
				case 4:
					fsys.failSyncsToAfter("/meta", 2, 1)
				}
				if err := forceCheckpoint(store); err != nil && !errors.Is(err, errInjectedFSFault) {
					t.Fatalf("step %d: %v", step, err)
				}
				simulateCrashWithoutCheckpoint(t, store)
				var err error
				store, err = OpenFS(fsys, "/blobfs", testConfig())
				if err != nil {
					t.Fatalf("step %d reopen: %v", step, err)
				}
				for name, value := range expected {
					if got := readTestBytes(t, store, "tenant-a", name); string(got) != value {
						t.Fatalf("step %d %s: %q != %q", step, name, got, value)
					}
				}
			}
		})
	}
}

func TestChaosLeaseSnapshotsCleanupAndGC(t *testing.T) {
	_, store := openFaultStore(t)
	rng := rand.New(rand.NewSource(37))
	type opened struct {
		reader *ObjectReader
		handle *LeaseHandle
		data   string
	}
	var readers []opened
	current := "initial"
	putTestBytes(t, store, "tenant-a", "file", []byte(current))
	defer func() {
		for _, entry := range readers {
			_ = entry.reader.Close()
		}
	}()
	for step := 0; step < 30; step++ {
		switch rng.Intn(5) {
		case 0:
			reader, handle, err := store.OpenObjectWithLease(testContext(t), "tenant-a", "file", &LeaseOptions{AutoRenew: false, TTL: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			readers = append(readers, opened{reader, handle, current})
		case 1:
			current = fmt.Sprintf("version-%d", step)
			putTestBytes(t, store, "tenant-a", "file", []byte(current))
		case 2:
			updated := fmt.Sprintf("cleanup-replacement-%d", step)
			err := store.CleanupStore(testContext(t), &CleanupOptions{Workers: 1, Filter: func(info *CleanupInfo) bool {
				_, err := store.Put(testContext(t), info.TenantID, info.Path, strings.NewReader(updated), nil)
				if err != nil {
					t.Error(err)
				}
				return true
			}})
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("concurrent replacement: %v", err)
			}
			current = updated
		case 3:
			if len(readers) > 0 {
				index := rng.Intn(len(readers))
				if err := readers[index].handle.Renew(testContext(t), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
		case 4:
			if len(readers) > 0 {
				index := rng.Intn(len(readers))
				if err := readers[index].reader.Close(); err != nil {
					t.Fatal(err)
				}
				readers = append(readers[:index], readers[index+1:]...)
			}
		}
		if _, err := store.RunGC(testContext(t), GCOptions{Compact: true}); err != nil {
			t.Fatal(err)
		}
		if string(readTestBytes(t, store, "tenant-a", "file")) != current {
			t.Fatal("current object changed")
		}
		for _, entry := range readers {
			if _, err := entry.reader.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(entry.reader)
			if err != nil || !bytes.Equal(data, []byte(entry.data)) {
				t.Fatalf("pinned snapshot: %q != %q: %v", data, entry.data, err)
			}
		}
	}
}

func TestLeaseOpenRacingStoreClose(t *testing.T) {
	_, store := openFaultStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("data"))
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		for i := 0; i < 100; i++ {
			reader, _, err := store.OpenObjectWithLease(testContext(t), "tenant-a", "file", nil)
			if err != nil {
				if errors.Is(err, os.ErrClosed) || errors.Is(err, ErrReaderClosed) {
					done <- nil
					return
				}
				done <- err
				return
			}
			_ = reader.Close()
		}
		done <- nil
	}()
	<-started
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	store.leaseMu.Lock()
	defer store.leaseMu.Unlock()
	if store.leaseCount != 0 || len(store.leases) != 0 {
		t.Fatal("closing store leaked leases")
	}
}
