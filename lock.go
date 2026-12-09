package blobfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/spf13/afero"
)

const storeLockName = "LOCK"

type storeLock struct {
	file       afero.File
	removePath string // Set for exclusive-create locks.
}

func isNativeLinuxFS(filesystem afero.Fs) bool {
	switch filesystem.(type) {
	case afero.OsFs, *afero.OsFs:
		return supportsNativeStoreLock
	default:
		return false
	}
}

func createExclusiveLock(filesystem afero.Fs, path string) (storeLock, error) {
	file, err := filesystem.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return storeLock{}, err
	}
	return storeLock{file: file, removePath: path}, nil
}

func (l *storeLock) release(filesystem afero.Fs) error {
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	if l.removePath == "" {
		return err
	}
	if removeErr := filesystem.Remove(l.removePath); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
		return errors.Join(err, removeErr)
	}
	return errors.Join(err, syncDir(filesystem, filepath.Dir(l.removePath)))
}

// RemoveStaleLock checks a native store lock or removes a legacy lock file.
// Before removing a legacy lock, ensure its previous owner has stopped.
func RemoveStaleLock(baseDir string) error {
	baseDir, err := filepath.Abs(baseDir)
	if err != nil {
		return err
	}
	return RemoveFSStaleLock(afero.NewOsFs(), baseDir)
}

// RemoveFSStaleLock checks a native store lock or removes a legacy lock file.
// A Linux native lock is probed and left in place. Pass the native backend to
// probe it. Before removing a legacy lock, ensure its previous owner has stopped.
func RemoveFSStaleLock(filesystem afero.Fs, baseDir string) error {
	if filesystem == nil {
		return ErrNilFilesystem
	}
	path := filepath.Join(baseDir, "meta", storeLockName)
	info, err := filesystem.Stat(path)
	if err == nil {
		if info.IsDir() {
			return probeNativeLock(filesystem, path)
		}
		err = filesystem.Remove(path)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
