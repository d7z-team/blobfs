package blobfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"github.com/spf13/afero"
)

const supportsNativeStoreLock = true

func acquireStoreLock(filesystem afero.Fs, path string) (storeLock, error) {
	if !isNativeLinuxFS(filesystem) {
		return createExclusiveLock(filesystem, path)
	}
	// Legacy writers create LOCK as a regular file. The directory reserves the
	// same name for the new protocol without treating an old writer as stale.
	if err := os.Mkdir(path, 0o700); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return storeLock{}, err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return storeLock{}, err
		}
		if !info.IsDir() {
			return storeLock{}, exists("lock legacy store", path)
		}
	}
	file, err := flockStoreOwner(path, os.O_CREATE)
	if err != nil {
		return storeLock{}, err
	}
	// Persist the owner entry before recovery. Publishing SUPER syncs meta.
	if err := syncDir(filesystem, path); err != nil {
		return storeLock{}, errors.Join(err, file.Close())
	}
	return storeLock{file: file}, nil
}

func probeNativeLock(filesystem afero.Fs, path string) error {
	if !isNativeLinuxFS(filesystem) {
		return pathError("probe native store lock", path, fs.ErrInvalid)
	}
	file, err := flockStoreOwner(path, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return file.Close()
}

func flockStoreOwner(lockDir string, flags int) (*os.File, error) {
	path := filepath.Join(lockDir, "owner")
	file, err := os.OpenFile(path, flags|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil {
		if !info.Mode().IsRegular() {
			err = fs.ErrInvalid
		} else {
			for {
				err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
				if !errors.Is(err, syscall.EINTR) {
					break
				}
			}
		}
	}
	if err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = fs.ErrExist
		}
		return nil, pathError("lock store", path, err)
	}
	return file, nil
}
