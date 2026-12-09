package blobfs

import (
	"context"
	"errors"
	"io/fs"
	"sync"
	"time"
)

// CleanupOptions controls snapshot selection, deletion, and progress reporting.
type CleanupOptions struct {
	Workers          int
	BatchSize        int // Capacity of the callback queue after taking the snapshot.
	Filter           func(*CleanupInfo) bool
	ErrorHandler     func(error, *CleanupInfo)
	ProgressCallback func(processed, total int64, current *TenantCount) bool
	DryRun           bool
}

// CleanupInfo describes one file snapshot passed to cleanup callbacks.
type CleanupInfo struct {
	TenantID  string
	Path      string
	Inode     inodeRecord
	Depth     int
	Size      int64
	CreatedAt time.Time
	UpdatedAt time.Time
	State     string
}

// CleanupStore removes matching file objects from a namespace snapshot.
// Directories are traversed but never removed. DryRun evaluates the same filter.
// ProgressCallback is serialized; Filter and ErrorHandler may run concurrently.
// Errors are reported per object and the first execution error is returned.
func (s *Store) CleanupStore(ctx context.Context, opts *CleanupOptions) error {
	if err := s.beginOp(ctx); err != nil {
		return err
	}
	defer s.endOp()
	if opts == nil {
		opts = &CleanupOptions{}
	}
	snapshot, err := s.takeWalkSnapshot(ctx, "", false)
	if err != nil {
		return err
	}
	var callbackMu sync.Mutex
	var firstError sync.Once
	var executionErr error
	var processed int64
	stopped := false
	err = dispatchWalk(ctx, snapshot, func(result WalkResult) bool {
		if opts.ProgressCallback != nil {
			callbackMu.Lock()
			if stopped {
				callbackMu.Unlock()
				return false
			}
			processed++
			current := *snapshot.counts[result.TenantID]
			stopped = !opts.ProgressCallback(processed, int64(len(snapshot.entries)), &current)
			proceed := !stopped
			callbackMu.Unlock()
			if !proceed {
				return false
			}
		}
		info := selectCleanupObject(result, opts.Filter)
		if info == nil || opts.DryRun {
			return true
		}
		err := s.deleteObject(ctx, info.TenantID, info.Path, &result.Inode)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			firstError.Do(func() { executionErr = err })
			if opts.ErrorHandler != nil {
				opts.ErrorHandler(err, info)
			}
		}
		return true
	}, normalizeWalkOptions(&WalkOptions{Workers: opts.Workers, BatchSize: opts.BatchSize}))
	return errors.Join(executionErr, err)
}

// selectCleanupObject keeps dry-run, execution, and estimation filters identical.
func selectCleanupObject(result WalkResult, filter func(*CleanupInfo) bool) *CleanupInfo {
	if result.Inode.Kind != fileKindFile || filter == nil {
		return nil
	}
	info := &CleanupInfo{TenantID: result.TenantID, Path: result.Path, Inode: result.Inode, Depth: result.Depth, Size: result.Inode.Size, CreatedAt: time.Unix(0, result.Inode.CreatedAt), UpdatedAt: time.Unix(0, result.Inode.UpdatedAt), State: result.Inode.State}
	if !filter(info) {
		return nil
	}
	return info
}

// CountStoreBeforeCleanup counts matching file objects with the same complete
// filter information as CleanupStore.
func (s *Store) CountStoreBeforeCleanup(ctx context.Context, filter func(*CleanupInfo) bool) (map[string]int64, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	snapshot, err := s.takeWalkSnapshot(ctx, "", false)
	if err != nil {
		return nil, err
	}
	counts := map[string]int64{"files": 0}
	for _, result := range snapshot.entries {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		if selectCleanupObject(result, filter) != nil {
			counts["files"]++
		}
	}
	return counts, nil
}
