// Package blobfs provides a content-addressed blob store with a small
// filesystem-style namespace.
//
// A Store keeps metadata in a write-ahead log and stores file content in
// immutable compressed segments. Objects are addressed by tenant and path, and
// duplicate chunks are shared according to the configured deduplication scope.
//
// The package exposes two API styles. Object APIs such as Put, OpenObject, and
// DeleteObject are explicit and context-aware. The Store also implements
// afero.Fs for callers that prefer filesystem operations over tenant/path
// object calls. VFS handles share live content by inode with independent offsets.
// Creation publishes the name immediately. Writable handles commit pending
// writes on Sync or Close. File Close always releases the handle. Dirty-file
// Rename commits the source before replacing the target. Object readers retain
// immutable snapshots, and Put conflicts with pending VFS writes.
//
// Garbage collection runs automatically in the background when
// BackgroundGCInterval is configured, or can be triggered manually via RunGC.
// Namespace operations make paths visible or unreachable immediately, while
// unreachable metadata and physical segment files are reclaimed by GC.
//
// ListObjectKeys pages through the current tenant namespace in key order.
// WalkAll and WalkTenant visit exported WalkResult snapshots. CleanupStore
// selects regular files from a snapshot and checks inode generation before
// deleting them. Cleanup progress callbacks are serialized.
//
// Metadata uses v2 sharded checkpoints and a transaction log. Linux native
// stores use a process lock that the kernel releases on exit. Open truncates
// crash-torn tails before appending and counts replayed transactions toward
// the next checkpoint. WAL I/O failures require reopening before further writes.
// Transactions with uncertain outcomes retain their segment files for replay.
//
// A minimal object workflow:
//
//	ctx := context.Background()
//	store, err := blobfs.Open("/var/lib/blobfs", blobfs.DefaultConfig())
//	if err != nil {
//		return err
//	}
//	defer store.Close()
//
//	if err := store.MkdirAll("tenant-a/docs", 0o755); err != nil {
//		return err
//	}
//	if _, err := store.Put(ctx, "tenant-a", "docs/readme.txt", input, nil); err != nil {
//		return err
//	}
//	reader, err := store.OpenObject(ctx, "tenant-a", "docs/readme.txt")
//	if err != nil {
//		return err
//	}
//	defer reader.Close()
package blobfs
