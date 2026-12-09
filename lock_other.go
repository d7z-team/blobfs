//go:build !linux

package blobfs

import (
	"io/fs"

	"github.com/spf13/afero"
)

const supportsNativeStoreLock = false

func acquireStoreLock(filesystem afero.Fs, path string) (storeLock, error) {
	return createExclusiveLock(filesystem, path)
}

func probeNativeLock(_ afero.Fs, path string) error {
	return pathError("probe native store lock", path, fs.ErrInvalid)
}
