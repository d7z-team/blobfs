package blobfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/spf13/afero"
)

// Store manages BlobFS metadata, content-addressed chunks, and segment files.
type Store struct {
	fs          afero.Fs
	baseDir     string
	metaDir     string
	segmentsDir string
	stagingDir  string
	lockPath    string
	lockFile    afero.File
	cfg         Config

	// Lock order: VFS handle → VFS content → metaMu → leaseMu → pinMu.
	// Lease and pin locks may be acquired independently. Lookup releases metaMu
	// before waiting for a VFS content lock.
	vfsFiles               map[uint64]*vfsFileState // metaMu protects membership and references
	metaMu                 sync.RWMutex
	meta                   *metadata
	metaLog                afero.File
	metaLogName            string
	commitsSinceCheckpoint int
	lastCheckpointTime     time.Time
	lastCheckpointErr      error
	metaWriteErr           error
	recoveryWarnings       []metadataReplayWarning

	pinMu sync.Mutex
	pins  map[string]int

	writeSessionMu    sync.Mutex
	openWriteSessions int

	backgroundMu        sync.Mutex
	lastBackgroundGCAt  time.Time
	lastBackgroundGC    *GCResult
	lastBackgroundGCErr error

	handleMu sync.Mutex
	handles  map[storeHandle]struct{}

	leaseMu     sync.Mutex
	leases      map[string]map[string]*segmentLease
	leaseCount  int
	nextLeaseID uint64

	refCountWarnings []string

	lifeMu  sync.Mutex
	closing bool
	bgRuns  bool
	opWG    sync.WaitGroup
	bgWG    sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelFunc

	closeOnce sync.Once
	closed    chan struct{}
}

// Open opens a store on the local operating system filesystem.
func Open(baseDir string, cfg Config) (*Store, error) {
	baseDir, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, err
	}
	return OpenFS(afero.NewOsFs(), baseDir, cfg)
}

// OpenFS opens a store rooted at baseDir on the provided afero filesystem.
func OpenFS(fs afero.Fs, baseDir string, cfg Config) (_ *Store, openErr error) {
	if fs == nil {
		return nil, ErrNilFilesystem
	}
	baseDir = filepath.Clean(baseDir)
	cfg = normalizeConfig(cfg)
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	storeCtx, cancel := context.WithCancel(context.Background())
	store := &Store{
		fs:          fs,
		baseDir:     baseDir,
		metaDir:     filepath.Join(baseDir, "meta"),
		segmentsDir: filepath.Join(baseDir, "data", "segments"),
		stagingDir:  filepath.Join(baseDir, "data", "staging"),
		lockPath:    filepath.Join(baseDir, "meta", "LOCK"),
		cfg:         cfg,
		pins:        map[string]int{},
		vfsFiles:    map[uint64]*vfsFileState{},
		handles:     map[storeHandle]struct{}{},
		leases:      map[string]map[string]*segmentLease{},
		ctx:         storeCtx,
		cancel:      cancel,
		closed:      make(chan struct{}),
	}
	defer func() {
		if openErr == nil {
			return
		}
		cancel()
		if store.metaLog != nil {
			_ = store.metaLog.Close()
		}
		if store.lockFile != nil {
			_ = store.lockFile.Close()
			_ = fs.Remove(store.lockPath)
		}
	}()
	if err := mkdirAllSync(fs, store.metaDir, 0o755); err != nil {
		return nil, err
	}
	lockFile, err := fs.OpenFile(store.lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	store.lockFile = lockFile
	if err := mkdirAllSync(fs, store.segmentsDir, 0o755); err != nil {
		return nil, err
	}
	if err := mkdirAllSync(fs, store.stagingDir, 0o700); err != nil {
		return nil, err
	}
	var loadReport metadataLoadReport
	store.meta, store.metaLogName, loadReport, err = loadMetadata(fs, store.metaDir)
	if err != nil {
		return nil, err
	}
	store.recoveryWarnings = append([]metadataReplayWarning(nil), loadReport.ReplayWarnings...)
	markerErr := fs.Remove(filepath.Join(store.metaDir, metaCleanShutdownFile))
	cleanShutdown := markerErr == nil
	if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
		return nil, markerErr
	}
	if cleanShutdown {
		if err := syncDir(fs, store.metaDir); err != nil {
			return nil, err
		}
	}
	txlogDir := metaTxLogDir(store.metaDir)
	if err := fs.MkdirAll(txlogDir, 0o755); err != nil {
		return nil, err
	}
	logPath := filepath.Join(txlogDir, store.metaLogName)
	metaLog, err := fs.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	store.metaLog = metaLog
	if len(loadReport.ReplayWarnings) > 0 {
		if err := metaLog.Truncate(loadReport.ValidLogBytes); err != nil {
			return nil, err
		}
		// afero append handles may retain the pre-truncation offset.
		if _, err := metaLog.Seek(0, io.SeekEnd); err != nil {
			return nil, err
		}
	}
	if err := metaLog.Sync(); err != nil {
		return nil, err
	}
	if err := syncDir(fs, txlogDir); err != nil {
		return nil, err
	}
	if !cleanShutdown {
		if err := store.cleanupStagingAndOrphans(); err != nil {
			return nil, err
		}
	}
	store.lastCheckpointTime = time.Now()
	if err := saveSuperBlock(store.fs, store.metaDir, store.meta.TxID, store.metaLogName); err != nil {
		return nil, err
	}
	if store.cfg.GC.BackgroundGCInterval > 0 {
		store.startBackgroundGC()
	}
	return store, nil
}

func (s *Store) startBackgroundGC() {
	ticker := time.NewTicker(s.cfg.GC.BackgroundGCInterval)
	s.bgWG.Add(1)
	s.bgRuns = true

	go func() {
		defer func() {
			ticker.Stop()
			s.lifeMu.Lock()
			s.bgRuns = false
			s.lifeMu.Unlock()
			s.bgWG.Done()
		}()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				result, err := s.RunGC(s.ctx, GCOptions{Compact: true})
				s.backgroundMu.Lock()
				s.lastBackgroundGCAt = time.Now()
				if result != nil {
					copyResult := *result
					s.lastBackgroundGC = &copyResult
				} else {
					s.lastBackgroundGC = nil
				}
				s.lastBackgroundGCErr = err
				s.backgroundMu.Unlock()
			}
		}
	}()
}

func (s *Store) beginOp(ctx context.Context) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	s.lifeMu.Lock()
	if s.closing {
		s.lifeMu.Unlock()
		return os.ErrClosed
	}
	s.opWG.Add(1)
	s.lifeMu.Unlock()
	if err := contextError(ctx); err != nil {
		s.endOp()
		return err
	}
	return nil
}

func (s *Store) endOp() {
	s.opWG.Done()
}

type storeHandle interface {
	forceCloseFromStore() error
}

func (s *Store) registerHandle(handle storeHandle) error {
	s.lifeMu.Lock()
	if s.closing {
		s.lifeMu.Unlock()
		return os.ErrClosed
	}
	s.handleMu.Lock()
	s.handles[handle] = struct{}{}
	s.handleMu.Unlock()
	s.lifeMu.Unlock()
	return nil
}

func (s *Store) unregisterHandle(handle storeHandle) {
	s.handleMu.Lock()
	delete(s.handles, handle)
	s.handleMu.Unlock()
}

func (s *Store) closeHandles() error {
	s.handleMu.Lock()
	handles := make([]storeHandle, 0, len(s.handles))
	for handle := range s.handles {
		handles = append(handles, handle)
	}
	s.handleMu.Unlock()

	var err error
	for _, handle := range handles {
		err = errors.Join(err, handle.forceCloseFromStore())
	}
	return err
}

// Close stops background work, waits for in-flight operations, checkpoints
// metadata, closes resources, and removes the process lock.
// It discards pending VFS writes; use file Sync or Close to commit them first.
func (s *Store) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.lifeMu.Lock()
		s.closing = true
		if s.cancel != nil {
			s.cancel()
		}
		close(s.closed)
		s.lifeMu.Unlock()

		s.bgWG.Wait()
		s.opWG.Wait()
		closeErr = errors.Join(closeErr, s.closeHandles())

		s.metaMu.Lock()
		closeErr = errors.Join(closeErr, s.checkpointMetaLocked())
		if s.metaLog != nil {
			closeErr = errors.Join(closeErr, s.metaLog.Close())
			s.metaLog = nil
		}
		s.metaMu.Unlock()
		// Attempt final clean-up before writing the shutdown marker.
		// If clean-up succeeds the marker tells the next open to skip the recovery scan.
		if closeErr == nil {
			if cErr := s.cleanupStagingAndOrphans(); cErr != nil {
				closeErr = errors.Join(closeErr, cErr)
			} else {
				if mErr := writeFileAtomicSync(s.fs, filepath.Join(s.metaDir, metaCleanShutdownFile), []byte("1"), 0o600); mErr != nil {
					closeErr = errors.Join(closeErr, mErr)
				}
			}
		}
		if s.lockFile != nil {
			closeErr = errors.Join(closeErr, s.lockFile.Close())
			if err := s.fs.Remove(s.lockPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
				closeErr = errors.Join(closeErr, err)
			} else {
				closeErr = errors.Join(closeErr, syncDir(s.fs, s.metaDir))
			}
			s.lockFile = nil
		}
	})
	return closeErr
}
