package blobfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/spf13/afero"
)

// vfsFileState owns the content of one open inode. refs and table membership
// use metaMu; all content fields use mu. Only file handles own references.
type vfsFileState struct {
	mu                sync.Mutex
	store             *Store
	inodeID           uint64
	tenantID          string
	refs              int
	mode              os.FileMode
	size              int64
	modTime           time.Time
	contentGeneration uint64
	dirty             bool
	reader            *ObjectReader
	session           afero.File
	sessionName       string
}

// lockVFSPath returns with metaMu and, when present, the content lock held.
// Never wait for a content lock while holding metaMu: a final close or another
// namespace operation may have replaced the table entry while we waited.
func (s *Store) lockVFSPath(ctx context.Context, tenantID, path string) (*inodeRecord, *vfsFileState, error) {
	for {
		if err := contextError(ctx); err != nil {
			return nil, nil, err
		}
		s.metaMu.Lock()
		inode, err := s.resolvePathLocked(tenantID, path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil, nil
		}
		if err != nil {
			s.metaMu.Unlock()
			return nil, nil, err
		}
		state := s.vfsFiles[inode.InodeID]
		if state == nil {
			return inode, nil, nil
		}
		s.metaMu.Unlock()
		state.mu.Lock()
		s.metaMu.Lock()
		current, err := s.resolvePathLocked(tenantID, path)
		if err == nil && current.InodeID == state.inodeID && s.vfsFiles[state.inodeID] == state {
			return current, state, nil
		}
		s.metaMu.Unlock()
		state.mu.Unlock()
	}
}

func (s *Store) unlockVFSPath(state *vfsFileState) {
	s.metaMu.Unlock()
	if state != nil {
		state.mu.Unlock()
	}
}

// refreshSnapshotLocked follows a committed content change. The caller holds
// both the content lock and metaMu. An existing session remains reserved but is
// refreshed from this snapshot before its next mutation.
func (v *vfsFileState) refreshSnapshotLocked(inode *inodeRecord) error {
	reader, err := v.store.snapshotReaderLocked(inode, "", 0, -1)
	if err != nil {
		return err
	}
	if v.reader != nil {
		_ = v.reader.Close()
	}
	v.reader = reader
	info := fileInfoFromInode(inode)
	v.mode, v.size, v.modTime = info.mode, info.size, info.modTime
	v.contentGeneration = inode.ContentGeneration
	v.dirty = false
	return nil
}

func (v *vfsFileState) closeSessionLocked() error {
	if v.session == nil {
		return nil
	}
	err := v.session.Close()
	if removeErr := v.store.fs.Remove(v.sessionName); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
		err = errors.Join(err, removeErr)
	}
	v.session, v.sessionName = nil, ""
	v.store.writeSessionMu.Lock()
	v.store.openWriteSessions--
	v.store.writeSessionMu.Unlock()
	return err
}

func (v *vfsFileState) ensureSessionLocked(ctx context.Context, truncate bool) (err error) {
	if err := contextError(ctx); err != nil {
		return err
	}
	created := v.session == nil
	if created {
		v.session, v.sessionName, err = v.store.createWriteSession()
		if err != nil {
			return err
		}
	}
	defer func() {
		if err != nil && created {
			err = errors.Join(err, v.closeSessionLocked())
		}
	}()
	if truncate || v.reader != nil {
		if err := v.session.Truncate(0); err != nil {
			return err
		}
	}
	if !truncate && v.reader != nil {
		if _, err := v.reader.Seek(0, io.SeekStart); err != nil {
			return err
		}
		buffer := make([]byte, 32<<10)
		var offset int64
		for {
			if err := contextError(ctx); err != nil {
				return err
			}
			n, readErr := v.reader.Read(buffer)
			if n > 0 {
				written, writeErr := v.session.WriteAt(buffer[:n], offset)
				if writeErr != nil {
					return writeErr
				}
				if written != n {
					return io.ErrShortWrite
				}
				offset += int64(n)
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				return readErr
			}
		}
	}
	if v.reader != nil {
		_ = v.reader.Close()
		v.reader = nil
	}
	if truncate {
		v.size = 0
		v.modTime = time.Now()
		v.dirty = true
	}
	return nil
}

func (v *vfsFileState) readAtLocked(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fs.ErrInvalid
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= v.size {
		return 0, io.EOF
	}
	var n int
	var err error
	if v.reader != nil {
		if _, err := v.reader.Seek(off, io.SeekStart); err != nil {
			return 0, err
		}
		n, err = io.ReadFull(v.reader, p)
		if errors.Is(err, io.ErrUnexpectedEOF) {
			err = io.EOF
		}
	} else {
		n, err = v.session.ReadAt(p, off)
	}
	if n < len(p) && err == nil {
		err = io.EOF
	}
	return n, err
}

func (v *vfsFileState) syncLocked(ctx context.Context) error {
	if err := v.store.beginOp(ctx); err != nil {
		return err
	}
	defer v.store.endOp()
	v.store.metaMu.RLock()
	_, path, err := v.store.resolveOpenInodeLocked(v.inodeID)
	if err == nil {
		err = v.store.metaWriteErr
	}
	v.store.metaMu.RUnlock()
	if err != nil || !v.dirty {
		return err
	}
	prepared, err := v.store.prepareObject(ctx, v.tenantID, path, io.NewSectionReader(v.session, 0, v.size))
	if err != nil {
		return err
	}
	inode, err := v.store.finishPreparedObject(ctx, prepared, putCommitOptions{
		inodeID: v.inodeID, expectedContentGeneration: v.contentGeneration, modTime: v.modTime.UnixNano(),
	})
	if inode != nil {
		v.mode = fileInfoFromInode(inode).mode
		v.contentGeneration = inode.ContentGeneration
		v.dirty = false
	}
	return err
}

func (v *vfsFileState) releaseLocked() error {
	v.store.metaMu.Lock()
	v.refs--
	last := v.refs == 0
	if last {
		delete(v.store.vfsFiles, v.inodeID)
	}
	v.store.metaMu.Unlock()
	if !last {
		return nil
	}
	var err error
	if v.reader != nil {
		err = v.reader.Close()
		v.reader = nil
	}
	return errors.Join(err, v.closeSessionLocked())
}

// createVFSFile publishes a real empty file and its open state together. All
// fallible session/content preparation happens before publishing the name.
func (s *Store) createVFSFile(ctx context.Context, tenantID, path string, perm os.FileMode, writable bool) (_ *vfsFileState, err error) {
	v := &vfsFileState{store: s, tenantID: tenantID}
	if writable {
		v.session, v.sessionName, err = s.createWriteSession()
		if err != nil {
			return nil, err
		}
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, v.closeSessionLocked())
		}
	}()
	if err := s.ensureTenantRoot(tenantID, 0o755); err != nil {
		return nil, err
	}
	prepared, err := s.prepareObject(ctx, tenantID, path, strings.NewReader(""))
	if err != nil {
		return nil, err
	}
	defer s.releasePreparedPins(prepared)
	defer func() {
		var commitErr metadataCommitError
		if err != nil && !errors.As(err, &commitErr) {
			err = errors.Join(err, s.removePreparedSegments(prepared))
		}
	}()
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	parentID, name, err := s.resolveParentLocked(tenantID, path)
	if err != nil {
		return nil, err
	}
	if s.visibleInodeLocked(s.meta.DirEntries[parentID][name]) != nil {
		return nil, fs.ErrExist
	}
	inode, err := s.commitPreparedObjectLocked(ctx, prepared, putCommitOptions{mode: perm})
	if err != nil {
		return nil, err
	}
	v.inodeID, v.refs = inode.InodeID, 1
	info := fileInfoFromInode(inode)
	v.mode, v.size, v.modTime = info.mode, info.size, info.modTime
	v.contentGeneration = inode.ContentGeneration
	if !writable {
		if err := v.refreshSnapshotLocked(inode); err != nil {
			// The empty inode was already applied; preserve its payload.
			return nil, metadataCommitError{err: err, applied: true}
		}
	}
	v.mu.Lock()
	s.vfsFiles[v.inodeID] = v
	return v, nil
}

func (s *Store) createWriteSession() (afero.File, string, error) {
	s.writeSessionMu.Lock()
	if s.openWriteSessions >= s.cfg.MaxOpenWriteSessions {
		s.writeSessionMu.Unlock()
		return nil, "", ErrTooManyOpenWriteSessions
	}
	s.openWriteSessions++
	s.writeSessionMu.Unlock()
	created := false
	defer func() {
		if !created {
			s.writeSessionMu.Lock()
			s.openWriteSessions--
			s.writeSessionMu.Unlock()
		}
	}()
	for i := 0; i < 100; i++ {
		name := filepath.Join(s.stagingDir, "sessions", "session-"+strconv.FormatInt(nowUnix(), 10)+"-"+strconv.Itoa(i)+".tmp")
		if err := s.fs.MkdirAll(filepath.Dir(name), 0o700); err != nil {
			return nil, "", err
		}
		file, err := s.fs.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if os.IsExist(err) {
			continue
		}
		if err == nil {
			created = true
		}
		return file, name, err
	}
	return nil, "", errors.New("create write session: exhausted name attempts")
}
