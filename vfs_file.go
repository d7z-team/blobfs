package blobfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/spf13/afero"
)

type blobVFSFile struct {
	mu       sync.Mutex
	store    *Store
	ctx      context.Context
	name     string
	state    *vfsFileState
	offset   int64
	readable bool
	writable bool
	append   bool
	closed   bool
	isDir    bool
	mode     os.FileMode
	modTime  time.Time
	entries  []os.FileInfo
	dirPos   int
}

// Close commits pending shared writes for writable handles and always releases
// the handle. Use Sync before Close when a recoverable failure needs a retry.
func (f *blobVFSFile) Close() error {
	return f.close(true)
}

func (f *blobVFSFile) close(syncDirty bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	var err error
	if f.state != nil {
		f.state.mu.Lock()
		if syncDirty && f.writable && f.state.dirty {
			err = f.state.syncLocked(f.ctx)
		}
		err = errors.Join(err, f.state.releaseLocked())
		f.state.mu.Unlock()
		f.state = nil
	}
	f.entries = nil
	f.closed = true
	f.store.unregisterHandle(f)
	return err
}

func (f *blobVFSFile) forceCloseFromStore() error {
	return f.close(false)
}

func (f *blobVFSFile) Read(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, err := f.readAtLocked(p, f.offset)
	f.offset += int64(n)
	if errors.Is(err, io.EOF) && n > 0 {
		err = nil
	}
	return n, err
}

func (f *blobVFSFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.readAtLocked(p, off)
}

func (f *blobVFSFile) readAtLocked(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, afero.ErrFileClosed
	}
	if f.isDir {
		return 0, fs.ErrInvalid
	}
	if !f.readable {
		return 0, fs.ErrPermission
	}
	f.state.mu.Lock()
	defer f.state.mu.Unlock()
	return f.state.readAtLocked(p, off)
}

func (f *blobVFSFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writeLocked(p, f.offset, true)
}

func (f *blobVFSFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writeLocked(p, off, false)
}

func (f *blobVFSFile) writeLocked(p []byte, off int64, sequential bool) (int, error) {
	if f.closed {
		return 0, afero.ErrFileClosed
	}
	if f.isDir || !f.writable {
		return 0, fs.ErrPermission
	}
	if off < 0 || (!sequential && f.append) {
		return 0, fs.ErrInvalid
	}
	if len(p) == 0 {
		return 0, nil
	}
	v := f.state
	v.mu.Lock()
	defer v.mu.Unlock()
	if sequential && f.append {
		off = v.size
	}
	end := off + int64(len(p))
	if end < off || end > f.store.cfg.MaxFileSize {
		return 0, ErrTooLarge
	}
	if err := v.ensureSessionLocked(f.ctx, false); err != nil {
		return 0, err
	}
	n, err := v.session.WriteAt(p, off)
	if n > 0 {
		v.size = max(v.size, off+int64(n))
		v.dirty, v.modTime = true, time.Now()
		if sequential {
			f.offset = off + int64(n)
		}
	}
	if n < len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func (f *blobVFSFile) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, afero.ErrFileClosed
	}
	var size int64
	if f.state != nil {
		f.state.mu.Lock()
		size = f.state.size
		f.state.mu.Unlock()
	}
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.offset + offset
	case io.SeekEnd:
		next = size + offset
	default:
		return 0, os.ErrInvalid
	}
	if next < 0 {
		return 0, os.ErrInvalid
	}
	f.offset = next
	return next, nil
}

func (f *blobVFSFile) Name() string {
	return f.name
}

func (f *blobVFSFile) Readdir(count int) ([]os.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, afero.ErrFileClosed
	}
	if !f.isDir {
		return nil, os.ErrInvalid
	}
	if f.dirPos >= len(f.entries) && count > 0 {
		return nil, io.EOF
	}
	remaining := len(f.entries) - f.dirPos
	if count <= 0 || count >= remaining {
		entries := f.entries[f.dirPos:]
		f.entries, f.dirPos = nil, 0
		return entries, nil
	}
	end := f.dirPos + count
	entries := slices.Clone(f.entries[f.dirPos:end])
	f.dirPos = end
	return entries, nil
}

func (f *blobVFSFile) Readdirnames(n int) ([]string, error) {
	entries, err := f.Readdir(n)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

func (f *blobVFSFile) ReadDir(n int) ([]fs.DirEntry, error) {
	infos, err := f.Readdir(n)
	if err != nil {
		return nil, err
	}
	entries := make([]fs.DirEntry, 0, len(infos))
	for _, info := range infos {
		entries = append(entries, fs.FileInfoToDirEntry(info))
	}
	return entries, nil
}

func (f *blobVFSFile) Stat() (os.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, afero.ErrFileClosed
	}
	if f.isDir {
		return blobFileInfo{name: filepath.Base(f.name), mode: f.mode | os.ModeDir, modTime: f.modTime, isDir: true}, nil
	}
	f.state.mu.Lock()
	defer f.state.mu.Unlock()
	f.store.metaMu.RLock()
	if inode := f.store.meta.Inodes[f.state.inodeID]; inode != nil {
		f.state.mode = fileInfoFromInode(inode).mode
	}
	f.store.metaMu.RUnlock()
	return blobFileInfo{name: filepath.Base(f.name), size: f.state.size, mode: f.state.mode, modTime: f.state.modTime}, nil
}

func (f *blobVFSFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return afero.ErrFileClosed
	}
	if !f.writable || f.isDir {
		return nil
	}
	f.state.mu.Lock()
	defer f.state.mu.Unlock()
	return f.state.syncLocked(f.ctx)
}

func (f *blobVFSFile) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return afero.ErrFileClosed
	}
	if f.isDir || size < 0 {
		return fs.ErrInvalid
	}
	if !f.writable {
		return fs.ErrPermission
	}
	if size > f.store.cfg.MaxFileSize {
		return ErrTooLarge
	}
	v := f.state
	v.mu.Lock()
	defer v.mu.Unlock()
	if size == 0 {
		return v.ensureSessionLocked(f.ctx, true)
	}
	if err := v.ensureSessionLocked(f.ctx, false); err != nil {
		return err
	}
	if err := v.session.Truncate(size); err != nil {
		return err
	}
	v.size, v.dirty, v.modTime = size, true, time.Now()
	return nil
}

func (f *blobVFSFile) WriteString(s string) (int, error) {
	return f.Write([]byte(s))
}

type blobFileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
	isDir   bool
}

func fileInfoFromInode(inode *inodeRecord) blobFileInfo {
	mode := os.FileMode(inode.Mode)
	if mode == 0 {
		if inode.Kind == fileKindDir {
			mode = os.ModeDir | 0o755
		} else {
			mode = defaultVFSMode
		}
	}
	isDir := inode.Kind == fileKindDir
	if isDir {
		mode |= os.ModeDir
	}
	modTime := time.Unix(0, inode.MTime)
	if inode.MTime == 0 {
		modTime = time.Unix(0, inode.ModTime)
	}
	if inode.ModTime == 0 && inode.MTime == 0 {
		modTime = time.Unix(0, inode.UpdatedAt)
	}
	return blobFileInfo{
		name:    inode.Name,
		size:    inode.Size,
		mode:    mode,
		modTime: modTime,
		isDir:   isDir,
	}
}

func (i blobFileInfo) Name() string       { return i.name }
func (i blobFileInfo) Size() int64        { return i.size }
func (i blobFileInfo) Mode() os.FileMode  { return i.mode }
func (i blobFileInfo) ModTime() time.Time { return i.modTime }
func (i blobFileInfo) IsDir() bool        { return i.isDir }
func (i blobFileInfo) Sys() any           { return nil }
