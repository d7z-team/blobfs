# BlobFS

[![CI](https://github.com/d7z-team/blobfs/actions/workflows/ci.yml/badge.svg)](https://github.com/d7z-team/blobfs/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/go-1.23.3-00ADD8?logo=go)](https://go.dev/dl/)
[![Go Reference](https://pkg.go.dev/badge/gopkg.d7z.net/blobfs.svg)](https://pkg.go.dev/gopkg.d7z.net/blobfs)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)

BlobFS is a local content-addressed storage library for Go. It stores file data as deduplicated chunks in append-only segment files, keeps metadata in a crash-recoverable transaction log, and exposes both object-style APIs and an `afero.Fs` virtual filesystem.

## Features

- Content-addressed chunks with SHA-256 verification on reads.
- FastCDC-style streaming chunking for large files.
- Tenant-scoped or global deduplication.
- Append-only segment storage with zstd compression and CRC32C records.
- Metadata transaction log, validated v2 sharded checkpoints, and recovery APIs.
- Tombstone deletes, mark/sweep GC, and segment compaction.
- Range reads, metadata-only updates, and explicit directory records.
- `afero.Fs` and tenant-rooted `io/fs` support.
- Bounded object key pages by tenant, prefix, and cursor.
- Atomic object lease reservation, snapshot walks, and generation-checked file cleanup.

## Install

```sh
go get gopkg.d7z.net/blobfs
```

BlobFS requires Go 1.23.3 or newer.

## Quick Start

```go
package main

import (
	"bytes"
	"context"
	"io"
	"log"

	"gopkg.d7z.net/blobfs"
)

func main() {
	ctx := context.Background()

	store, err := blobfs.Open("./blobfs-data", blobfs.DefaultConfig())
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	if err := store.MkdirAll("tenant-a/docs", 0o755); err != nil {
		log.Fatal(err)
	}

	_, err = store.Put(ctx, "tenant-a", "docs/hello.txt", bytes.NewReader([]byte("hello blobfs")), nil)
	if err != nil {
		log.Fatal(err)
	}

	r, err := store.OpenObject(ctx, "tenant-a", "docs/hello.txt")
	if err != nil {
		log.Fatal(err)
	}
	defer r.Close()

	data, err := io.ReadAll(r)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s", data)
}
```

## API Overview

```go
store, err := blobfs.Open(path, blobfs.DefaultConfig())
store, err := blobfs.OpenFS(fs, path, blobfs.DefaultConfig())

put, err := store.Put(ctx, tenantID, path, reader, metadata)
info, err := store.StatObject(ctx, tenantID, path)
reader, err := store.OpenObject(ctx, tenantID, path)
rangeReader, err := store.OpenRange(ctx, tenantID, path, offset, length)
info, err = store.UpdateMetadata(ctx, tenantID, path, metadata)
err = store.DeleteObject(ctx, tenantID, path)
page, err := store.ListObjectKeys(ctx, tenantID, blobfs.ListObjectKeysOptions{Prefix: "docs/"})

health, err := store.Health(ctx)
stats, err := store.Stats(ctx)
diagnose, err := store.Diagnose(ctx, blobfs.DiagnoseOptions{})
repair, err := store.Repair(ctx, blobfs.RepairOptions{DryRun: true})
```

`Store` implements `afero.Fs`, so existing afero helpers can use tenant-prefixed paths such as `tenant-a/docs/file.txt`. `TenantFS(tenantID)` exposes a read-only `io/fs` view rooted at one tenant.

VFS creates publish names immediately, and handles for one inode share live writes with independent offsets. Writable handles commit pending writes on Sync or Close. Close releases the handle even when committing fails. Dirty-file Rename commits the source before replacing the target. Object readers remain immutable snapshots, and Put returns `ErrConflict` while that inode has pending VFS writes.

`ListObjectKeys` reads ordered pages of tenant-relative file keys. Start with an empty `Cursor` and continue with each `NextCursor` for the same tenant and prefix, even when a page has no keys. The scan ends when `NextCursor` is empty.

`WalkAll` and `WalkTenant` expose exported `WalkResult` snapshots with tenant-relative paths. `CleanupStore` and `CountStoreBeforeCleanup` select regular files using the same filter information; dry-run evaluates filters without deleting files. Cleanup checks inode identity and generation before deletion. Progress callbacks run serially; walk, filter, and error callbacks can run concurrently.

A write error can occur after its transaction has reached the log. Put and GC retain possibly referenced segment files so recovery can resolve the result. WAL I/O failures block further metadata writes and checkpointing until the store is reopened; existing committed snapshots remain readable. Background GC is disabled by default.

On Linux, the kernel releases a native store's lock when its process exits, allowing the next instance to recover automatically. If an earlier version left a `meta/LOCK` file, clear it once after the old process has stopped. See [process locking and restart](./DOCS.md#进程锁与重启).

## Documentation

See [DOCS.md](./DOCS.md) for storage layout, metadata design, GC, recovery, VFS semantics, and configuration details.

## Test

```sh
make fmt lint test
make race
make cover
make vet
go test -run '^$' -bench . -benchmem ./...
```

`make lint` uses golangci-lint v2.6.0 and Go 1.25.3 by default. It caches the checker under `GOCACHE`. Go verifies any automatic toolchain download against the checksum database.

## License

BlobFS is licensed under the [Apache License 2.0](./LICENSE).
