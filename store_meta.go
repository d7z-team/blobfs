package blobfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/afero"
)

type metadataCommitError struct {
	err     error
	applied bool
}

func (e metadataCommitError) Error() string {
	return e.err.Error()
}

func (e metadataCommitError) Unwrap() error {
	return e.err
}

func (s *Store) commitMetaLocked(ops []metaOp) (err error) {
	attempted, applied := false, false
	defer func() {
		if err != nil && attempted {
			err = metadataCommitError{err: err, applied: applied}
		}
	}()
	if s.metaWriteErr != nil {
		return s.metaWriteErr
	}
	if len(ops) == 0 {
		return nil
	}
	txid := s.meta.TxID + 1
	tx := metaTx{TxID: txid, Ops: ops}
	attempted = true
	if err := writeMetaTx(s.metaLog, tx); err != nil {
		if errors.Is(err, ErrTooLarge) {
			attempted = false
		} else {
			s.metaWriteErr = err
		}
		return err
	}
	for _, op := range tx.Ops {
		applyMetaOp(s.meta, op)
	}
	if tx.TxID > s.meta.TxID {
		s.meta.TxID = tx.TxID
	}
	applied = true
	s.commitsSinceCheckpoint++
	if err := saveSuperBlock(s.fs, s.metaDir, s.meta.TxID, s.metaLogName); err != nil {
		s.lastCheckpointErr = err
		return err
	}
	s.lastCheckpointErr = nil
	if s.commitsSinceCheckpoint >= metaCheckpointInterval ||
		(time.Since(s.lastCheckpointTime) >= metaCheckpointMaxAge && s.commitsSinceCheckpoint > 0) {
		if err := s.checkpointMetaLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) checkpointMetaLocked() error {
	if s.metaWriteErr != nil {
		return s.metaWriteErr
	}
	if s.metaLog == nil {
		return fs.ErrClosed
	}
	compactMetadata(s.meta)
	if err := saveCheckpoint(s.fs, s.metaDir, s.meta); err != nil {
		s.lastCheckpointErr = err
		return err
	}
	newLog, newName, err := s.createMetaLogGenerationLocked(nextMetaLogName(s.metaLogName))
	if err != nil {
		s.lastCheckpointErr = err
		return err
	}
	if err := newLog.Sync(); err != nil {
		_ = newLog.Close()
		_ = s.fs.Remove(filepath.Join(metaTxLogDir(s.metaDir), newName))
		s.lastCheckpointErr = err
		return err
	}
	if err := syncDir(s.fs, metaTxLogDir(s.metaDir)); err != nil {
		_ = newLog.Close()
		s.lastCheckpointErr = err
		return err
	}
	if err := saveSuperBlock(s.fs, s.metaDir, s.meta.TxID, newName); err != nil {
		_ = newLog.Close()
		// Rename may have succeeded before its directory Sync failed.
		// Keep both generations and stop writes until Open resolves the pointer.
		s.metaWriteErr = err
		s.lastCheckpointErr = err
		return err
	}
	oldLog := s.metaLog
	oldName := s.metaLogName
	s.metaLog = newLog
	s.metaLogName = newName
	s.commitsSinceCheckpoint = 0
	s.lastCheckpointTime = time.Now()
	s.lastCheckpointErr = nil
	var cleanupErr error
	if oldLog != nil {
		cleanupErr = errors.Join(cleanupErr, oldLog.Close())
	}
	if oldName != "" && oldName != newName {
		if err := s.fs.Remove(filepath.Join(metaTxLogDir(s.metaDir), oldName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	if cleanupErr != nil {
		s.lastCheckpointErr = cleanupErr
	}
	return cleanupErr
}

func (s *Store) createMetaLogGenerationLocked(startName string) (afero.File, string, error) {
	txlogDir := metaTxLogDir(s.metaDir)
	if err := s.fs.MkdirAll(txlogDir, 0o755); err != nil {
		return nil, "", err
	}
	name := startName
	for i := 0; i < 1000; i++ {
		path := filepath.Join(txlogDir, name)
		file, err := s.fs.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_WRONLY, 0o600)
		if os.IsExist(err) {
			name = nextMetaLogName(name)
			continue
		}
		return file, name, err
	}
	return nil, "", errors.New("create metadata log generation: exhausted attempts")
}
