package blobfs

import (
	"context"
	"os"
	"runtime"
	"sort"
	"sync"
)

// TenantCount reports namespace counts for one tenant.
type TenantCount struct {
	TenantID       string
	TotalInodes    int64
	TotalDirs      int64
	TotalFiles     int64
	TotalBytes     int64
	EstimatedTotal int64
}

// WalkResult is one inode snapshot with its tenant-relative path.
// A tenant root has Path "" and Depth 0. Options are copied into the snapshot.
type WalkResult struct {
	TenantID string
	Path     string
	Inode    inodeRecord
	Depth    int
}

// WalkFunc handles a snapshot entry. Callbacks may run concurrently; false
// cancels the entire traversal and causes context.Canceled to be returned.
type WalkFunc func(result WalkResult) bool

// WalkOptions controls callback concurrency, queue capacity, and visibility.
type WalkOptions struct {
	Workers        int
	BatchSize      int // Capacity of the callback queue after taking the snapshot.
	IncludeDeleted bool
}

type walkSnapshot struct {
	entries []WalkResult
	counts  map[string]*TenantCount
}

func (s *Store) takeWalkSnapshot(ctx context.Context, tenantID string, includeDeleted bool) (*walkSnapshot, error) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	snapshot := &walkSnapshot{counts: map[string]*TenantCount{}}
	tenants := []string{tenantID}
	if tenantID == "" {
		tenants = make([]string, 0, len(s.meta.Tenants))
		for tenant := range s.meta.Tenants {
			tenants = append(tenants, tenant)
		}
		sort.Strings(tenants)
	}
	for _, tenant := range tenants {
		rootID := s.meta.Tenants[tenant]
		if rootID == 0 {
			continue
		}
		count := &TenantCount{TenantID: tenant}
		snapshot.counts[tenant] = count
		type entry struct {
			id    uint64
			path  string
			depth int
		}
		queue := []entry{{id: rootID}}
		visited := map[uint64]bool{}
		for head := 0; head < len(queue); head++ {
			if err := contextError(ctx); err != nil {
				return nil, err
			}
			item := queue[head]
			if visited[item.id] {
				continue
			}
			visited[item.id] = true
			inode := s.meta.Inodes[item.id]
			if inode == nil || (!includeDeleted && !inodeVisibleState(inode.State)) {
				continue
			}
			inodeCopy := *inode
			inodeCopy.Options = copyOptions(inode.Options)
			snapshot.entries = append(snapshot.entries, WalkResult{TenantID: tenant, Path: item.path, Inode: inodeCopy, Depth: item.depth})
			count.TotalInodes++
			if inode.Kind == fileKindDir {
				count.TotalDirs++
				for _, name := range sortedNames(s.meta.DirEntries[item.id]) {
					path := name
					if item.path != "" {
						path = item.path + "/" + name
					}
					queue = append(queue, entry{id: s.meta.DirEntries[item.id][name], path: path, depth: item.depth + 1})
				}
			} else {
				count.TotalFiles++
				count.TotalBytes += inode.Size
			}
		}
	}
	total := int64(len(snapshot.entries))
	for _, count := range snapshot.counts {
		count.EstimatedTotal = total
	}
	return snapshot, nil
}

func normalizeWalkOptions(opts *WalkOptions) WalkOptions {
	var result WalkOptions
	if opts != nil {
		result = *opts
	}
	if result.Workers <= 0 {
		result.Workers = runtime.NumCPU()
	}
	if result.BatchSize <= 0 {
		result.BatchSize = 10000
	}
	return result
}

// CountAll counts visible, reachable entries across all tenants.
func (s *Store) CountAll(ctx context.Context) (map[string]*TenantCount, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	snapshot, err := s.takeWalkSnapshot(ctx, "", false)
	if err != nil {
		return nil, err
	}
	return snapshot.counts, nil
}

// WalkAll visits a consistent namespace snapshot across all tenants.
func (s *Store) WalkAll(ctx context.Context, fn WalkFunc, opts *WalkOptions) error {
	if err := s.beginOp(ctx); err != nil {
		return err
	}
	defer s.endOp()
	if fn == nil {
		return os.ErrInvalid
	}
	options := normalizeWalkOptions(opts)
	snapshot, err := s.takeWalkSnapshot(ctx, "", options.IncludeDeleted)
	if err != nil {
		return err
	}
	return dispatchWalk(ctx, snapshot, fn, options)
}

// WalkTenant snapshots and visits only one tenant's reachable subtree.
func (s *Store) WalkTenant(ctx context.Context, tenantID string, fn WalkFunc, opts *WalkOptions) error {
	if err := s.beginOp(ctx); err != nil {
		return err
	}
	defer s.endOp()
	if fn == nil {
		return os.ErrInvalid
	}
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return err
	}
	options := normalizeWalkOptions(opts)
	snapshot, err := s.takeWalkSnapshot(ctx, tenantID, options.IncludeDeleted)
	if err != nil {
		return err
	}
	return dispatchWalk(ctx, snapshot, fn, options)
}

func dispatchWalk(ctx context.Context, snapshot *walkSnapshot, fn WalkFunc, opts WalkOptions) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if len(snapshot.entries) == 0 {
		return ctx.Err()
	}
	work := make(chan WalkResult, min(opts.BatchSize, len(snapshot.entries)))
	var wg sync.WaitGroup
	for range min(opts.Workers, len(snapshot.entries)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case item, ok := <-work:
					if !ok || ctx.Err() != nil {
						return
					}
					if !fn(item) {
						cancel()
						return
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(work)
		for _, item := range snapshot.entries {
			select {
			case <-ctx.Done():
				return
			case work <- item:
			}
		}
	}()
	wg.Wait()
	return ctx.Err()
}

// collectReachableInodesLocked marks the namespace without copying records.
// Caller holds metaMu.
func collectReachableInodesLocked(meta *metadata, inodeID uint64, reachable map[uint64]bool) {
	if inodeID == 0 || reachable[inodeID] {
		return
	}

	queue := []uint64{inodeID}
	for len(queue) > 0 {
		currID := queue[0]
		queue = queue[1:]
		if reachable[currID] {
			continue
		}

		inode := meta.Inodes[currID]
		if inode == nil || !inodeVisibleState(inode.State) {
			continue
		}
		reachable[currID] = true

		if inode.Kind != fileKindDir {
			continue
		}
		for _, childID := range meta.DirEntries[currID] {
			queue = append(queue, childID)
		}
	}
}
