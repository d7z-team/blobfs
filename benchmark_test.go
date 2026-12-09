package blobfs

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"
)

func BenchmarkSmallObjectPut(b *testing.B) {
	for _, disk := range []bool{false, true} {
		b.Run(map[bool]string{false: "memory", true: "disk"}[disk], func(b *testing.B) {
			var fsys afero.Fs = afero.NewMemMapFs()
			base := "/blobfs"
			if disk {
				fsys = afero.NewOsFs()
				base = b.TempDir()
			}
			cfg := DefaultConfig()
			cfg.Chunking = ChunkingConfig{Algorithm: "FastCDC", MinSize: 512, AvgSize: 1024, MaxSize: 4096}
			store, err := OpenFS(fsys, base, cfg)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			data := make([]byte, 4096)
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				data[0], data[1] = byte(i), byte(i>>8)
				if _, err := store.Put(context.Background(), "tenant", strconv.Itoa(i), bytes.NewReader(data), nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkCheckpoint(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			fsys := afero.NewMemMapFs()
			meta := checkpointBenchmarkMetadata(size)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := saveCheckpoint(fsys, "/meta", meta); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkVFSPartialUpdate(b *testing.B) {
	cfg := DefaultConfig()
	cfg.Chunking = ChunkingConfig{Algorithm: "FastCDC", MinSize: 64 << 10, AvgSize: 256 << 10, MaxSize: 1 << 20}
	store, err := OpenFS(afero.NewMemMapFs(), "/blobfs", cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })
	if _, err := store.Put(context.Background(), "tenant", "file", bytes.NewReader(bytes.Repeat([]byte("content"), 1<<20)), nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		file, err := store.OpenFile("tenant/file", os.O_RDWR, 0)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := file.WriteAt([]byte(fmt.Sprintf("%08d", i)), 0); err != nil {
			b.Fatal(err)
		}
		if err := file.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWalkTenantSnapshot(b *testing.B) {
	store, err := OpenFS(afero.NewMemMapFs(), "/blobfs", DefaultConfig())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })
	for _, tenant := range []string{"small", "large"} {
		if err := store.MkdirAll(tenant, 0o755); err != nil {
			b.Fatal(err)
		}
	}
	store.metaMu.Lock()
	parent := store.meta.Tenants["large"]
	store.meta.DirEntries[parent] = map[string]uint64{}
	for i := 0; i < 10000; i++ {
		id := store.nextInodeIDLocked()
		name := strconv.Itoa(i)
		store.meta.Inodes[id] = &inodeRecord{InodeID: id, TenantID: "large", ParentInode: parent, Name: name, Kind: fileKindFile, State: fileStateActive}
		store.meta.DirEntries[parent][name] = id
	}
	store.metaMu.Unlock()
	for _, tenant := range []string{"small", "large", ""} {
		b.Run(map[string]string{"small": "small", "large": "large", "": "all"}[tenant], func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := store.takeWalkSnapshot(context.Background(), tenant, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func checkpointBenchmarkMetadata(size int) *metadata {
	meta := newMetadata()
	meta.Tenants["tenant"] = 1
	meta.Inodes[1] = &inodeRecord{InodeID: 1, TenantID: "tenant", Kind: fileKindDir, State: fileStateActive}
	meta.DirEntries[1] = map[string]uint64{}
	for i := 0; i < size; i++ {
		id := uint64(i + 2)
		name := strconv.Itoa(i)
		meta.Inodes[id] = &inodeRecord{InodeID: id, TenantID: "tenant", ParentInode: 1, Name: name, Kind: fileKindFile, State: fileStateActive, FileHash: strings.Repeat("a", 64), ManifestID: strings.Repeat("b", 64), Size: 4096, Options: map[string]string{"kind": "benchmark"}}
		meta.DirEntries[1][name] = id
	}
	return meta
}

func BenchmarkCheckpointLoad(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			fsys := afero.NewMemMapFs()
			if err := saveCheckpoint(fsys, "/meta", checkpointBenchmarkMetadata(size)); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := readCheckpointDir(fsys, "/meta/checkpoint"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLeasedObjectOpen(b *testing.B) {
	for _, segments := range []int{1, 64} {
		b.Run(strconv.Itoa(segments), func(b *testing.B) {
			cfg := DefaultConfig()
			cfg.SegmentSize = 128
			cfg.Chunking = ChunkingConfig{Algorithm: "FastCDC", MinSize: 64, AvgSize: 64, MaxSize: 64}
			store, err := OpenFS(afero.NewMemMapFs(), "/blobfs", cfg)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			data := make([]byte, segments*64)
			if _, err := rand.New(rand.NewSource(11)).Read(data); err != nil {
				b.Fatal(err)
			}
			if _, err := store.Put(context.Background(), "tenant", "file", bytes.NewReader(data), nil); err != nil {
				b.Fatal(err)
			}
			opts := &LeaseOptions{TTL: time.Hour, AutoRenew: false}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				reader, _, err := store.OpenObjectWithLease(context.Background(), "tenant", "file", opts)
				if err != nil {
					b.Fatal(err)
				}
				if err := reader.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkVFSSharedOpen(b *testing.B) {
	for _, handles := range []int{1, 16} {
		b.Run(strconv.Itoa(handles), func(b *testing.B) {
			store, err := OpenFS(afero.NewMemMapFs(), "/blobfs", DefaultConfig())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			data := bytes.Repeat([]byte("shared-content-"), 1<<17)
			if _, err := store.Put(context.Background(), "tenant", "file", bytes.NewReader(data), nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				files := make([]afero.File, handles)
				for j := range files {
					files[j], err = store.OpenFile("tenant/file", os.O_RDWR, 0)
					if err != nil {
						b.Fatal(err)
					}
				}
				for _, file := range files {
					if err := file.Close(); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkVFSDirectorySnapshot(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			store, err := OpenFS(afero.NewMemMapFs(), "/blobfs", DefaultConfig())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			if err := store.MkdirAll("tenant/dir", 0o755); err != nil {
				b.Fatal(err)
			}
			if _, err := store.Put(context.Background(), "tenant", "dir/0", strings.NewReader(""), nil); err != nil {
				b.Fatal(err)
			}
			store.metaMu.Lock()
			original, err := store.resolvePathLocked("tenant", "dir/0")
			if err != nil {
				store.metaMu.Unlock()
				b.Fatal(err)
			}
			for i := 1; i < size; i++ {
				inode := cloneInode(original)
				inode.InodeID, inode.Name = store.nextInodeIDLocked(), strconv.Itoa(i)
				store.meta.Inodes[inode.InodeID] = inode
				store.meta.DirEntries[inode.ParentInode][inode.Name] = inode.InodeID
			}
			manifest := store.meta.Manifests[original.ManifestID]
			manifest.RefCount = size
			for _, ref := range manifest.Chunks {
				store.meta.Chunks[ref.ChunkID].RefCount = size
			}
			store.metaMu.Unlock()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dir, err := store.Open("tenant/dir")
				if err != nil {
					b.Fatal(err)
				}
				entries, readErr := dir.Readdir(-1)
				closeErr := dir.Close()
				if readErr != nil || closeErr != nil || len(entries) != size {
					b.Fatalf("snapshot: %d entries, %v, %v", len(entries), readErr, closeErr)
				}
			}
		})
	}
}

func BenchmarkListObjectKeys(b *testing.B) {
	ctx := context.Background()
	for _, width := range []int{32, 1000, 10000, 100000} {
		store := &Store{cfg: DefaultConfig(), meta: objectKeyTestDirectory(width, fileKindFile)}
		opts := ListObjectKeysOptions{Prefix: strings.Repeat("0", 59), Limit: 100}
		cursors := []string{""}
		if width > maxObjectKeyLimit {
			seek := opts
			seek.Limit = maxObjectKeyLimit
			for range (width / seek.Limit) * 9 / 10 {
				page, err := store.ListObjectKeys(ctx, "tenant", seek)
				if err != nil || page.NextCursor == "" {
					b.Fatalf("establish late cursor: %v", err)
				}
				seek.Cursor = page.NextCursor
			}
			cursors = append(cursors, seek.Cursor)
		}
		for i, cursor := range cursors {
			opts.Cursor = cursor
			b.Run(fmt.Sprintf("%d/%s", width, []string{"first", "late"}[i]), func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					page, err := store.ListObjectKeys(ctx, "tenant", opts)
					if err != nil || len(page.Keys) != min(width, opts.Limit) {
						b.Fatalf("page size = %d, %v", len(page.Keys), err)
					}
				}
			})
		}
	}
	for _, depth := range []int{0, 32} {
		b.Run(fmt.Sprintf("sparse/depth=%d", depth), func(b *testing.B) {
			meta := objectKeyTestDirectory(objectKeyScanBudget*2, fileKindDir)
			if depth > 0 {
				entries := meta.DirEntries[1]
				parentID := uint64(1)
				for range depth {
					id := meta.NextInodeID
					meta.NextInodeID++
					meta.Inodes[id] = &inodeRecord{InodeID: id, TenantID: "tenant", ParentInode: parentID, Kind: fileKindDir, Name: "dir", State: fileStateActive}
					meta.DirEntries[parentID] = map[string]uint64{"dir": id}
					parentID = id
				}
				meta.DirEntries[parentID] = entries
				for _, id := range entries {
					meta.Inodes[id].ParentInode = parentID
				}
				meta.buildDirectoryIndexes()
			}
			store := &Store{cfg: DefaultConfig(), meta: meta}
			opts := ListObjectKeysOptions{Prefix: strings.Repeat("dir/", depth)}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				page, err := store.ListObjectKeys(ctx, "tenant", opts)
				if err != nil || len(page.Keys) != 0 || page.NextCursor == "" {
					b.Fatalf("want empty continuation: %+v, %v", page, err)
				}
			}
		})
	}
}

func BenchmarkObjectKeyIndexBuild(b *testing.B) {
	for _, width := range []int{10000, 100000} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			meta := objectKeyTestDirectory(width, fileKindFile)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				meta.buildDirectoryIndexes()
			}
		})
	}
}

func BenchmarkListObjectKeysConcurrentRename(b *testing.B) {
	for _, mode := range []string{"idle", "page", "snapshot"} {
		b.Run(mode, func(b *testing.B) {
			store, err := OpenFS(afero.NewMemMapFs(), "/blobfs", DefaultConfig())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			store.meta = objectKeyTestDirectory(10000, fileKindFile)
			if err := forceCheckpoint(store); err != nil {
				b.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				defer close(done)
				close(started)
				opts := ListObjectKeysOptions{Limit: 100}
				for ctx.Err() == nil {
					var err error
					switch mode {
					case "page":
						var page ObjectKeyPage
						page, err = store.ListObjectKeys(ctx, "tenant", opts)
						opts.Cursor = page.NextCursor
					case "snapshot":
						_, err = store.takeWalkSnapshot(ctx, "tenant", false)
					default:
						return
					}
					if err != nil {
						if ctx.Err() == nil {
							done <- err
						}
						return
					}
				}
			}()
			<-started
			samples := make([]time.Duration, b.N)
			from, to := "tenant/"+strings.Repeat("0", 64), "tenant/moved"
			b.ResetTimer()
			for i := range b.N {
				start := time.Now()
				if err := store.Rename(from, to); err != nil {
					b.Fatal(err)
				}
				samples[i] = time.Since(start)
				from, to = to, from
			}
			b.StopTimer()
			cancel()
			if err := <-done; err != nil {
				b.Fatal(err)
			}
			slices.Sort(samples)
			b.ReportMetric(float64(samples[(len(samples)-1)*95/100]), "p95-ns/rename")
		})
	}
}
