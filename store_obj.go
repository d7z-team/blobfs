package blobfs

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	pathpkg "path"
	"strings"
	"time"
)

// ObjectInfo describes a file snapshot, including its state and user metadata.
type ObjectInfo struct {
	FileID     string
	TenantID   string
	Path       string
	Size       int64
	FileHash   string
	ManifestID string
	State      string
	Readable   bool
	Writable   bool
	Reason     string
	Generation uint64
	CreatedAt  time.Time
	UpdatedAt  time.Time
	Options    map[string]string
}

// StatObject returns metadata for an active file object without opening its content.
func (s *Store) StatObject(ctx context.Context, tenantID, path string) (*ObjectInfo, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return nil, pathError("stat", tenantID, err)
	}
	path, err := normalizePath(path, s.cfg)
	if err != nil {
		return nil, pathError("stat", path, err)
	}
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	inode, err := s.resolvePathLocked(tenantID, path)
	if err != nil {
		return nil, pathError("stat", path, err)
	}
	if inode.Kind != fileKindFile {
		return nil, pathError("stat", path, ErrIsDir)
	}
	info := objectInfoFromInode(inode, path)
	return &info, nil
}

// UpdateMetadata replaces user options on an active file without changing its content.
func (s *Store) UpdateMetadata(ctx context.Context, tenantID, path string, options map[string]string) (*ObjectInfo, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return nil, pathError("update metadata", tenantID, err)
	}
	path, err := normalizePath(path, s.cfg)
	if err != nil {
		return nil, pathError("update metadata", path, err)
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	inode, err := s.resolvePathLocked(tenantID, path)
	if err != nil {
		return nil, pathError("update metadata", path, err)
	}
	if inode.Kind != fileKindFile {
		return nil, pathError("update metadata", path, ErrIsDir)
	}
	next := cloneInode(inode)
	now := nowUnix()
	next.Options = copyOptions(options)
	next.Generation++
	next.MetadataGeneration++
	next.UpdatedAt = now
	next.CTime = now
	if err := s.commitMetaLocked([]metaOp{{Type: "put_inode", Inode: next}}); err != nil {
		return nil, err
	}
	info := objectInfoFromInode(next, path)
	return &info, nil
}

// DeleteObject removes one active file from the namespace and releases its references.
func (s *Store) DeleteObject(ctx context.Context, tenantID, path string) error {
	return s.deleteObject(ctx, tenantID, path, nil)
}

func (s *Store) deleteObject(ctx context.Context, tenantID, path string, expected *inodeRecord) error {
	if err := s.beginOp(ctx); err != nil {
		return err
	}
	defer s.endOp()
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return pathError("delete", tenantID, err)
	}
	path, err := normalizePath(path, s.cfg)
	if err != nil {
		return pathError("delete", path, err)
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	inode, err := s.resolvePathLocked(tenantID, path)
	if err != nil {
		return pathError("delete", path, err)
	}
	if inode.Kind != fileKindFile {
		return pathError("delete", path, ErrIsDir)
	}
	if expected != nil && (inode.InodeID != expected.InodeID || inode.Generation != expected.Generation) {
		return pathError("delete", path, ErrConflict)
	}
	parentID, name, err := s.resolveParentLocked(tenantID, path)
	if err != nil {
		return pathError("delete", path, err)
	}
	now := nowUnix()
	next := cloneInode(inode)
	next.State = fileStateDeleted
	next.DeletedAt = now
	next.UpdatedAt = now
	next.CTime = now
	next.Generation++
	ops := []metaOp{
		{Type: "put_inode", Inode: next},
		{Type: "delete_dirent", ParentID: parentID, Name: name},
	}
	addDeletedManifestOpsLocked(s.meta, inode.ManifestID, &ops, now, &s.refCountWarnings)
	return s.commitMetaLocked(ops)
}

// DeleteTenant immediately detaches the tenant namespace. Child inodes, manifests,
// chunks, and segment files are reclaimed asynchronously by GC.
func (s *Store) DeleteTenant(ctx context.Context, tenantID string) error {
	if err := s.beginOp(ctx); err != nil {
		return err
	}
	defer s.endOp()
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return err
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	rootID := s.meta.Tenants[tenantID]
	if rootID == 0 {
		return fs.ErrNotExist
	}
	root := s.meta.Inodes[rootID]
	if root == nil || root.State != fileStateActive {
		return fs.ErrNotExist
	}
	now := nowUnix()
	next := cloneInode(root)
	next.State = fileStateDeleted
	next.DeletedAt = now
	next.UpdatedAt = now
	next.Generation++
	return s.commitMetaLocked([]metaOp{
		{Type: "del_tenant", TenantID: tenantID},
		{Type: "put_inode", Inode: next},
	})
}

func (s *Store) nextInodeIDLocked() uint64 {
	id := s.meta.NextInodeID
	s.meta.NextInodeID++
	return id
}

func (s *Store) visibleInodeLocked(id uint64) *inodeRecord {
	inode := s.meta.Inodes[id]
	if inode == nil || !inodeVisibleState(inode.State) {
		return nil
	}
	return inode
}

func (s *Store) resolvePathLocked(tenantID, path string) (*inodeRecord, error) {
	rootID := s.meta.Tenants[tenantID]
	if rootID == 0 {
		return nil, fs.ErrNotExist
	}
	current := s.visibleInodeLocked(rootID)
	if current == nil {
		return nil, fs.ErrNotExist
	}
	if path == "" {
		return current, nil
	}
	for _, name := range strings.Split(path, "/") {
		if current.Kind != fileKindDir {
			return nil, ErrNotDir
		}
		childID := s.meta.DirEntries[current.InodeID][name]
		if childID == 0 {
			return nil, fs.ErrNotExist
		}
		current = s.visibleInodeLocked(childID)
		if current == nil {
			return nil, fs.ErrNotExist
		}
	}
	return current, nil
}

func (s *Store) resolveParentLocked(tenantID, path string) (uint64, string, error) {
	parent, name := pathpkg.Split(path)
	parent = strings.TrimSuffix(parent, "/")
	rootID := s.meta.Tenants[tenantID]
	if rootID == 0 {
		return 0, "", fs.ErrNotExist
	}
	if parent == "" {
		return rootID, name, nil
	}
	inode, err := s.resolvePathLocked(tenantID, parent)
	if err != nil {
		return 0, "", err
	}
	if inode.Kind != fileKindDir {
		return 0, "", ErrNotDir
	}
	return inode.InodeID, name, nil
}

func (s *Store) ensureTenantRoot(tenantID string, perm os.FileMode) error {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.meta.Tenants[tenantID] != 0 {
		return nil
	}
	return s.createTenantRootLocked(tenantID, perm)
}

func (s *Store) createTenantRootLocked(tenantID string, perm os.FileMode) error {
	now := nowUnix()
	root := &inodeRecord{
		InodeID:             s.nextInodeIDLocked(),
		TenantID:            tenantID,
		Kind:                fileKindDir,
		Name:                "",
		State:               fileStateActive,
		Mode:                uint32(os.ModeDir | directoryMode(perm)),
		Generation:          1,
		MetadataGeneration:  1,
		NamespaceGeneration: 1,
		CreatedAt:           now,
		UpdatedAt:           now,
		CTime:               now,
		MTime:               now,
		ModTime:             now,
	}
	return s.commitMetaLocked([]metaOp{
		{Type: "put_tenant", TenantID: tenantID, ChildID: root.InodeID},
		{Type: "put_inode", Inode: root},
	})
}

func objectInfoFromInode(inode *inodeRecord, path string) ObjectInfo {
	return ObjectInfo{
		FileID:     inodeFileID(inode.InodeID),
		TenantID:   inode.TenantID,
		Path:       path,
		Size:       inode.Size,
		FileHash:   inode.FileHash,
		ManifestID: inode.ManifestID,
		State:      inode.State,
		Readable:   inode.State == fileStateActive,
		Writable:   inode.State == fileStateActive,
		Reason:     inode.DegradedReason,
		Generation: inode.Generation,
		CreatedAt:  time.Unix(0, inode.CreatedAt),
		UpdatedAt:  time.Unix(0, inode.UpdatedAt),
		Options:    copyOptions(inode.Options),
	}
}

func inodeFileID(id uint64) string {
	return fmt.Sprintf("inode-%016d", id)
}

func (s *Store) pathForInodeLocked(id uint64) (string, error) {
	var parts []string
	seen := map[uint64]bool{}
	for {
		if seen[id] {
			return "", fmt.Errorf("inode parent cycle at inode %d", id)
		}
		seen[id] = true
		inode := s.meta.Inodes[id]
		if inode == nil {
			return "", fmt.Errorf("inode %d not found", id)
		}
		if inode.ParentInode == 0 {
			break
		}
		parts = append(parts, inode.Name)
		id = inode.ParentInode
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "/"), nil
}

// resolveOpenInodeLocked rejects an unlinked inode even while its old record or
// parent chain is retained for GC. Caller holds metaMu.
func (s *Store) resolveOpenInodeLocked(id uint64) (*inodeRecord, string, error) {
	inode := s.visibleInodeLocked(id)
	if inode == nil {
		return nil, "", fs.ErrNotExist
	}
	path, err := s.pathForInodeLocked(id)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	current, err := s.resolvePathLocked(inode.TenantID, path)
	if err != nil || current.InodeID != id {
		return nil, "", fs.ErrNotExist
	}
	return current, path, nil
}
