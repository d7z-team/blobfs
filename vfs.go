package blobfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/spf13/afero"
)

const defaultVFSMode = 0o644

var _ afero.Fs = (*Store)(nil)

// Create opens name for writing, creating or truncating it with the default file mode.
func (s *Store) Create(name string) (afero.File, error) {
	return s.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_RDWR, defaultVFSMode)
}

// Open opens name read-only through the afero.Fs interface.
func (s *Store) Open(name string) (afero.File, error) {
	return s.OpenFile(name, os.O_RDONLY, 0)
}

// OpenFile opens name using afero-compatible flags and permissions.
func (s *Store) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	return s.OpenFileContext(s.ctx, name, flag, perm)
}

// OpenFileContext opens a VFS file and uses ctx for reads needed during open and for later Sync/Close commits.
func (s *Store) OpenFileContext(ctx context.Context, name string, flag int, perm os.FileMode) (afero.File, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	access := flag & (os.O_WRONLY | os.O_RDWR)
	if access == os.O_WRONLY|os.O_RDWR {
		return nil, pathError("open", name, fs.ErrInvalid)
	}
	writable, readable := access != os.O_RDONLY, access != os.O_WRONLY
	if flag&os.O_TRUNC != 0 && !writable {
		return nil, pathError("open", name, fs.ErrPermission)
	}
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	if root || path == "" {
		if writable || flag&os.O_CREATE != 0 {
			return nil, pathError("open", name, fs.ErrInvalid)
		}
		return s.openDirFile(name, tenantID, path, root)
	}
	var state *vfsFileState
	for {
		inode, current, err := s.lockVFSPath(ctx, tenantID, path)
		if err != nil {
			return nil, pathError("open", name, err)
		}
		if inode == nil {
			s.unlockVFSPath(current)
			if flag&os.O_CREATE == 0 {
				return nil, notExist("open", name)
			}
			state, err = s.createVFSFile(ctx, tenantID, path, perm, writable)
			if errors.Is(err, fs.ErrExist) && flag&os.O_EXCL == 0 {
				continue
			}
			if err != nil {
				return nil, pathError("open", name, err)
			}
			break
		}
		if flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0 {
			s.unlockVFSPath(current)
			return nil, exists("open", name)
		}
		if inode.Kind == fileKindDir {
			s.unlockVFSPath(current)
			if writable {
				return nil, pathError("open", name, ErrIsDir)
			}
			return s.openDirFile(name, tenantID, path, false)
		}
		if inode.State == fileStateDegraded || (writable && s.metaWriteErr != nil) {
			err := s.metaWriteErr
			if inode.State == fileStateDegraded {
				err = ErrObjectDegraded
			}
			s.unlockVFSPath(current)
			return nil, err
		}
		state = current
		if state == nil {
			state = &vfsFileState{store: s, inodeID: inode.InodeID, tenantID: tenantID}
			if err := state.refreshSnapshotLocked(inode); err != nil {
				s.metaMu.Unlock()
				return nil, err
			}
			state.mu.Lock()
			s.vfsFiles[inode.InodeID] = state
		}
		state.refs++
		s.metaMu.Unlock()
		break
	}
	// state.mu remains held from lookup through initialization and registration.
	if writable {
		err = state.ensureSessionLocked(ctx, flag&os.O_TRUNC != 0)
	}
	file := &blobVFSFile{
		store: s, ctx: ctx, name: name, state: state,
		readable: readable, writable: writable, append: flag&os.O_APPEND != 0,
	}
	if err == nil {
		err = s.registerHandle(file)
	}
	if err != nil {
		err = errors.Join(err, state.releaseLocked())
	}
	state.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return file, nil
}

// Mkdir creates a single directory. Creating a tenant root is supported by
// passing the tenant name as name.
func (s *Store) Mkdir(name string, perm os.FileMode) error {
	if err := s.beginOp(s.ctx); err != nil {
		return err
	}
	defer s.endOp()
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return pathError("mkdir", name, err)
	}
	if root {
		return exists("mkdir", name)
	}
	if path == "" {
		s.metaMu.Lock()
		defer s.metaMu.Unlock()
		if s.visibleInodeLocked(s.meta.Tenants[tenantID]) != nil {
			return exists("mkdir", name)
		}
		return s.createTenantRootLocked(tenantID, perm)
	}
	if err := s.ensureTenantRoot(tenantID, 0o755); err != nil {
		return err
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	parentID, base, err := s.resolveParentLocked(tenantID, path)
	if err != nil {
		return pathError("mkdir", name, err)
	}
	if child := s.meta.DirEntries[parentID][base]; child != 0 && s.visibleInodeLocked(child) != nil {
		return exists("mkdir", name)
	}
	now := nowUnix()
	inode := &inodeRecord{
		InodeID:             s.nextInodeIDLocked(),
		TenantID:            tenantID,
		Kind:                fileKindDir,
		ParentInode:         parentID,
		Name:                base,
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
		{Type: "put_inode", Inode: inode},
		{Type: "put_dirent", ParentID: parentID, Name: base, ChildID: inode.InodeID},
	})
}

// MkdirAll creates a directory and any missing parent directories.
func (s *Store) MkdirAll(name string, perm os.FileMode) error {
	if err := s.beginOp(s.ctx); err != nil {
		return err
	}
	defer s.endOp()
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return pathError("mkdir", name, err)
	}
	if root {
		return nil
	}
	if err := s.ensureTenantRoot(tenantID, perm); err != nil {
		return err
	}
	if path == "" {
		return nil
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	currentID := s.meta.Tenants[tenantID]
	now := nowUnix()
	pendingDirs := map[uint64]*inodeRecord{}
	ops := []metaOp{}
	for _, part := range strings.Split(path, "/") {
		current := s.visibleInodeLocked(currentID)
		if current == nil {
			current = pendingDirs[currentID]
		}
		if current == nil || current.Kind != fileKindDir {
			return pathError("mkdir", name, ErrNotDir)
		}
		childID := s.meta.DirEntries[currentID][part]
		if childID != 0 {
			child := s.visibleInodeLocked(childID)
			if child == nil {
				return pathError("mkdir", name, fs.ErrNotExist)
			}
			if child.Kind != fileKindDir {
				return pathError("mkdir", name, ErrNotDir)
			}
			currentID = childID
			continue
		}
		inode := &inodeRecord{
			InodeID:             s.nextInodeIDLocked(),
			TenantID:            tenantID,
			Kind:                fileKindDir,
			ParentInode:         currentID,
			Name:                part,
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
		pendingDirs[inode.InodeID] = inode
		ops = append(ops, metaOp{Type: "put_inode", Inode: inode}, metaOp{Type: "put_dirent", ParentID: currentID, Name: part, ChildID: inode.InodeID})
		currentID = inode.InodeID
	}
	return s.commitMetaLocked(ops)
}

// Remove deletes a single file or empty directory from the namespace.
func (s *Store) Remove(name string) error {
	if err := s.beginOp(s.ctx); err != nil {
		return err
	}
	defer s.endOp()
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return pathError("remove", name, err)
	}
	if root || path == "" {
		return pathError("remove", name, fs.ErrInvalid)
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	inode, err := s.resolvePathLocked(tenantID, path)
	if err != nil {
		return pathError("remove", name, err)
	}
	if inode.Kind == fileKindDir && len(s.meta.DirEntries[inode.InodeID]) > 0 {
		return pathError("remove", name, ErrNotEmpty)
	}
	parentID, base, err := s.resolveParentLocked(tenantID, path)
	if err != nil {
		return pathError("remove", name, err)
	}
	now := nowUnix()
	next := cloneInode(inode)
	next.State = fileStateDeleted
	next.DeletedAt = now
	next.UpdatedAt = now
	next.CTime = now
	next.Generation++
	ops := []metaOp{{Type: "put_inode", Inode: next}, {Type: "delete_dirent", ParentID: parentID, Name: base}}
	if inode.Kind == fileKindFile {
		addDeletedManifestOpsLocked(s.meta, inode.ManifestID, &ops, now, nil)
	}
	return s.commitMetaLocked(ops)
}

// RemoveAll detaches a path from the namespace. Directory descendants become
// unreachable immediately and are reclaimed later by GC instead of being walked
// synchronously.
func (s *Store) RemoveAll(name string) error {
	if err := s.beginOp(s.ctx); err != nil {
		return err
	}
	defer s.endOp()
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return pathError("remove", name, err)
	}
	if root {
		return pathError("remove", name, fs.ErrInvalid)
	}
	if path == "" {
		return pathError("remove", name, fs.ErrInvalid)
	}
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	inode, err := s.resolvePathLocked(tenantID, path)
	if err != nil {
		return pathError("remove", name, err)
	}
	parentID, base, err := s.resolveParentLocked(tenantID, path)
	if err != nil {
		return pathError("remove", name, err)
	}
	now := nowUnix()
	ops := []metaOp{{Type: "delete_dirent", ParentID: parentID, Name: base}}
	// RemoveAll is an immediate namespace detach. For huge directory trees we do
	// not synchronously walk every descendant; unreachable child inodes and their
	// chunk references are reclaimed by GC.
	next := cloneInode(inode)
	next.State = fileStateDeleted
	next.DeletedAt = now
	next.UpdatedAt = now
	next.Generation++
	ops = append(ops, metaOp{Type: "put_inode", Inode: next})
	if inode.Kind == fileKindFile {
		addDeletedManifestOpsLocked(s.meta, inode.ManifestID, &ops, now, nil)
	}
	return s.commitMetaLocked(ops)
}

// Rename moves or replaces a file or directory within one tenant namespace.
func (s *Store) Rename(oldname, newname string) error {
	if err := s.beginOp(s.ctx); err != nil {
		return err
	}
	defer s.endOp()
	oldTenant, oldPath, oldRoot, err := s.splitVFSPath(oldname)
	if err != nil {
		return pathError("rename", oldname, err)
	}
	newTenant, newPath, newRoot, err := s.splitVFSPath(newname)
	if err != nil {
		return pathError("rename", newname, err)
	}
	if oldRoot || newRoot || oldPath == "" || newPath == "" {
		return pathError("rename", oldname, fs.ErrInvalid)
	}
	if oldTenant != newTenant {
		return pathError("rename", newname, fs.ErrInvalid)
	}
	source, state, err := s.lockVFSPath(s.ctx, oldTenant, oldPath)
	if err != nil {
		return err
	}
	defer s.unlockVFSPath(state)
	if source == nil {
		return notExist("rename", oldname)
	}
	if oldPath == newPath {
		return nil
	}
	if state != nil && state.dirty {
		s.metaMu.Unlock()
		err := state.syncLocked(s.ctx)
		s.metaMu.Lock()
		if err != nil {
			return err
		}
		current, err := s.resolvePathLocked(oldTenant, oldPath)
		if err != nil || current.InodeID != state.inodeID {
			return notExist("rename", oldname)
		}
		source = current
	}
	oldParentID, oldBase, err := s.resolveParentLocked(oldTenant, oldPath)
	if err != nil {
		return pathError("rename", oldname, err)
	}
	newParentID, newBase, err := s.resolveParentLocked(newTenant, newPath)
	if err != nil {
		return pathError("rename", newname, err)
	}
	if oldParentID == newParentID && oldBase == newBase {
		return nil
	}
	if source.Kind == fileKindDir && s.isDescendantLocked(newParentID, source.InodeID) {
		return pathError("rename", newname, fs.ErrInvalid)
	}
	targetID := s.meta.DirEntries[newParentID][newBase]
	target := s.visibleInodeLocked(targetID)
	now := nowUnix()
	ops := []metaOp{{Type: "delete_dirent", ParentID: oldParentID, Name: oldBase}}
	if target != nil {
		if source.Kind == fileKindDir {
			if target.Kind != fileKindDir {
				return pathError("rename", newname, ErrNotDir)
			}
			if len(s.meta.DirEntries[target.InodeID]) > 0 {
				return pathError("rename", newname, ErrNotEmpty)
			}
		} else if target.Kind == fileKindDir {
			return pathError("rename", newname, ErrIsDir)
		}
		tombstone := cloneInode(target)
		tombstone.State = fileStateDeleted
		tombstone.DeletedAt = now
		tombstone.UpdatedAt = now
		tombstone.Generation++
		ops = append(ops, metaOp{Type: "put_inode", Inode: tombstone})
		if target.Kind == fileKindFile {
			addDeletedManifestOpsLocked(s.meta, target.ManifestID, &ops, now, nil)
		}
	}
	next := cloneInode(source)
	next.ParentInode = newParentID
	next.Name = newBase
	next.Generation++
	next.MetadataGeneration++
	next.NamespaceGeneration++
	next.CTime = now
	next.UpdatedAt = now
	ops = append(ops, metaOp{Type: "put_inode", Inode: next}, metaOp{Type: "put_dirent", ParentID: newParentID, Name: newBase, ChildID: source.InodeID})
	return s.commitMetaLocked(ops)
}

// Stat returns metadata for a VFS path.
func (s *Store) Stat(name string) (os.FileInfo, error) {
	if err := s.beginOp(s.ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	if root {
		return blobFileInfo{name: "/", mode: os.ModeDir | 0o755, modTime: time.Now(), isDir: true}, nil
	}
	inode, state, err := s.lockVFSPath(s.ctx, tenantID, path)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	defer s.unlockVFSPath(state)
	if inode == nil {
		return nil, notExist("stat", name)
	}
	info := fileInfoFromInode(inode)
	if state != nil {
		info.size, info.modTime = state.size, state.modTime
	}
	if path == "" {
		info.name = tenantID
	}
	return info, nil
}

// Name returns the filesystem name used by afero.
func (s *Store) Name() string {
	return "blobfs"
}

// Chmod updates the VFS mode bits for a path.
func (s *Store) Chmod(name string, mode os.FileMode) error {
	return s.updateVFSMetadata("chmod", name, func(inode *inodeRecord) {
		if inode.Kind == fileKindDir {
			inode.Mode = uint32(os.ModeDir | directoryMode(mode))
		} else {
			inode.Mode = uint32(s.regularFileMode(mode))
		}
	})
}

// Chown updates stored UID/GID metadata for a path.
func (s *Store) Chown(name string, uid, gid int) error {
	return s.updateVFSMetadata("chown", name, func(inode *inodeRecord) {
		inode.UID = uid
		inode.GID = gid
	})
}

// Chtimes updates stored access and modification times for a path.
func (s *Store) Chtimes(name string, atime, mtime time.Time) error {
	return s.updateVFSMetadata("chtimes", name, func(inode *inodeRecord) {
		inode.ATime = atime.UnixNano()
		inode.ModTime = mtime.UnixNano()
		inode.MTime = inode.ModTime
	})
}

func (s *Store) updateVFSMetadata(op, name string, edit func(*inodeRecord)) error {
	if err := s.beginOp(s.ctx); err != nil {
		return err
	}
	defer s.endOp()
	tenantID, path, root, err := s.splitVFSPath(name)
	if err != nil {
		return pathError(op, name, err)
	}
	if root {
		return nil
	}
	inode, state, err := s.lockVFSPath(s.ctx, tenantID, path)
	if err != nil {
		return pathError(op, name, err)
	}
	defer s.unlockVFSPath(state)
	if inode == nil {
		return notExist(op, name)
	}
	next := cloneInode(inode)
	edit(next)
	now := nowUnix()
	next.Generation++
	next.MetadataGeneration++
	next.CTime = now
	next.UpdatedAt = now
	err = s.commitMetaLocked([]metaOp{{Type: "put_inode", Inode: next}})
	var commitErr metadataCommitError
	if state != nil && (err == nil || (errors.As(err, &commitErr) && commitErr.applied)) {
		state.mode = fileInfoFromInode(next).mode
		if op == "chtimes" {
			state.modTime = fileInfoFromInode(next).modTime
		}
	}
	return err
}

// openDirFile snapshots attributes and names together, then reads live file
// sizes outside metaMu to preserve the content → metadata lock order.
func (s *Store) openDirFile(name, tenantID, path string, root bool) (afero.File, error) {
	info := blobFileInfo{mode: os.ModeDir | 0o755, modTime: time.Now(), isDir: true}
	var entries []os.FileInfo
	type activeEntry struct {
		index int
		state *vfsFileState
	}
	var active []activeEntry
	s.metaMu.RLock()
	if root {
		tenants := make([]string, 0, len(s.meta.Tenants))
		for tenant := range s.meta.Tenants {
			tenants = append(tenants, tenant)
		}
		sort.Strings(tenants)
		for _, tenant := range tenants {
			if inode := s.visibleInodeLocked(s.meta.Tenants[tenant]); inode != nil {
				entry := fileInfoFromInode(inode)
				entry.name = tenant
				entries = append(entries, entry)
			}
		}
	} else {
		dir, err := s.resolvePathLocked(tenantID, path)
		if err != nil {
			s.metaMu.RUnlock()
			return nil, pathError("open", name, err)
		}
		if dir.Kind != fileKindDir {
			s.metaMu.RUnlock()
			return nil, pathError("open", name, ErrNotDir)
		}
		info = fileInfoFromInode(dir)
		for _, childName := range sortedNames(s.meta.DirEntries[dir.InodeID]) {
			child := s.visibleInodeLocked(s.meta.DirEntries[dir.InodeID][childName])
			if child == nil {
				continue
			}
			entry := fileInfoFromInode(child)
			entry.name = childName
			entries = append(entries, entry)
			if state := s.vfsFiles[child.InodeID]; state != nil {
				active = append(active, activeEntry{len(entries) - 1, state})
			}
		}
	}
	s.metaMu.RUnlock()
	for _, current := range active {
		current.state.mu.Lock()
		entry := entries[current.index].(blobFileInfo)
		entry.size, entry.modTime = current.state.size, current.state.modTime
		entries[current.index] = entry
		current.state.mu.Unlock()
	}
	file := &blobVFSFile{store: s, name: name, mode: info.mode, modTime: info.modTime, isDir: true, entries: entries}
	if err := s.registerHandle(file); err != nil {
		_ = file.close(false)
		return nil, err
	}
	return file, nil
}

func (s *Store) isDescendantLocked(nodeID, ancestorID uint64) bool {
	seen := map[uint64]bool{}
	for nodeID != 0 {
		if nodeID == ancestorID {
			return true
		}
		if seen[nodeID] {
			return true
		}
		seen[nodeID] = true
		inode := s.meta.Inodes[nodeID]
		if inode == nil {
			return false
		}
		nodeID = inode.ParentInode
	}
	return false
}

func (s *Store) regularFileMode(mode os.FileMode) os.FileMode {
	if mode == 0 {
		mode = defaultVFSMode
	}
	mode = mode.Perm()
	if !s.cfg.AllowExecutableFiles {
		mode &^= 0o111
	}
	return mode
}

func directoryMode(mode os.FileMode) os.FileMode {
	if mode == 0 {
		mode = 0o755
	}
	return mode.Perm()
}

func (s *Store) splitVFSPath(name string) (tenantID, path string, root bool, err error) {
	name = strings.ReplaceAll(filepath.ToSlash(name), "\\", "/")
	if name == "" || name == "." || name == "/" {
		return "", "", true, nil
	}
	if len(name) > 1 && name[1] == ':' {
		return "", "", false, fs.ErrInvalid
	}
	parts := strings.Split(name, "/")
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			return "", "", false, fs.ErrInvalid
		}
		clean = append(clean, part)
	}
	if len(clean) == 0 {
		return "", "", true, nil
	}
	tenantID = clean[0]
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return "", "", false, err
	}
	if len(clean) == 1 {
		return tenantID, "", false, nil
	}
	path, err = normalizePath(strings.Join(clean[1:], "/"), s.cfg)
	if err != nil {
		return "", "", false, err
	}
	return tenantID, path, false, nil
}
