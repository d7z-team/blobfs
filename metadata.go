package blobfs

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/afero"
)

const (
	fileStateActive   = "ACTIVE"
	fileStateDegraded = "DEGRADED"
	fileStateDeleted  = "DELETED"

	manifestStateActive   = "ACTIVE"
	manifestStateDegraded = "DEGRADED"
	manifestStateDeleted  = "DELETED"

	chunkStateActive           = "ACTIVE"
	chunkStateGarbageCandidate = "GARBAGE_CANDIDATE"
	chunkStateMissing          = "MISSING"
	chunkStateDeleted          = "DELETED"

	segmentStateSealed     = "SEALED"
	segmentStateCompacting = "COMPACTING"
	segmentStateMissing    = "MISSING"
	segmentStateDeleted    = "DELETED"

	chunkingSingle  = "SINGLE"
	chunkingFastCDC = "FASTCDC"

	fileKindFile = "FILE"
	fileKindDir  = "DIR"
)

const (
	metaFormatVersion      = 2
	metaLogFile            = "000001.log"
	metaCheckpointInterval = 128
	metaCheckpointMaxAge   = 30 * time.Second
	metaCleanShutdownFile  = "CLEAN_SHUTDOWN"
	metaFrameMagic         = uint32(0x324d4642)
	maxMetaFrameSize       = 64 << 20
	maxRecentGCRuns        = 1024
	maxRefCountWarnings    = 1024
)

type inodeRecord struct {
	InodeID             uint64            `json:"inode_id"`
	TenantID            string            `json:"tenant_id"`
	Kind                string            `json:"kind"`
	ParentInode         uint64            `json:"parent_inode,omitempty"`
	Name                string            `json:"name"`
	Size                int64             `json:"size,omitempty"`
	FileHash            string            `json:"file_hash,omitempty"`
	ManifestID          string            `json:"manifest_id,omitempty"`
	State               string            `json:"state"`
	Options             map[string]string `json:"options,omitempty"`
	Mode                uint32            `json:"mode,omitempty"`
	ModTime             int64             `json:"mod_time,omitempty"`
	UID                 int               `json:"uid,omitempty"`
	GID                 int               `json:"gid,omitempty"`
	Generation          uint64            `json:"generation"`
	ContentGeneration   uint64            `json:"content_generation,omitempty"`
	MetadataGeneration  uint64            `json:"metadata_generation,omitempty"`
	NamespaceGeneration uint64            `json:"namespace_generation,omitempty"`
	CTime               int64             `json:"ctime,omitempty"`
	MTime               int64             `json:"mtime,omitempty"`
	ATime               int64             `json:"atime,omitempty"`
	CreatedAt           int64             `json:"created_at"`
	UpdatedAt           int64             `json:"updated_at"`
	DegradedAt          int64             `json:"degraded_at,omitempty"`
	DegradedReason      string            `json:"degraded_reason,omitempty"`
	DeletedAt           int64             `json:"deleted_at,omitempty"`
}

type manifestRecord struct {
	ManifestID     string          `json:"manifest_id"`
	TenantID       string          `json:"tenant_id"`
	FileSize       int64           `json:"file_size"`
	FileHash       string          `json:"file_hash"`
	ChunkCount     int             `json:"chunk_count"`
	ChunkingType   string          `json:"chunking_type"`
	State          string          `json:"state"`
	RefCount       int             `json:"ref_count"`
	Chunks         []manifestChunk `json:"chunks,omitempty"`
	CreatedAt      int64           `json:"created_at"`
	LastLiveAt     int64           `json:"last_live_at,omitempty"`
	DegradedAt     int64           `json:"degraded_at,omitempty"`
	DegradedReason string          `json:"degraded_reason,omitempty"`
	DeletedAt      int64           `json:"deleted_at,omitempty"`
}

type manifestChunk struct {
	ManifestID string `json:"manifest_id,omitempty"`
	Index      int    `json:"chunk_index"`
	ChunkID    string `json:"chunk_id"`
	FileOffset int64  `json:"file_offset"`
	ChunkSize  int64  `json:"chunk_size"`
}

type chunkRecord struct {
	ChunkID            string `json:"chunk_id"`
	TenantID           string `json:"tenant_id"`
	RawSize            int64  `json:"raw_size"`
	StoredSize         int64  `json:"stored_size"`
	RefCount           int    `json:"ref_count"`
	State              string `json:"state"`
	SegmentID          string `json:"segment_id,omitempty"`
	SegmentOffset      int64  `json:"segment_offset,omitempty"`
	SegmentLength      int64  `json:"segment_length,omitempty"`
	ChecksumCRC32C     uint32 `json:"checksum_crc32c,omitempty"`
	Compression        string `json:"compression,omitempty"`
	CreatedAt          int64  `json:"created_at"`
	LastSeenAt         int64  `json:"last_seen_at"`
	GarbageSeenCount   int    `json:"garbage_seen_count,omitempty"`
	GarbageCandidateAt int64  `json:"garbage_candidate_at,omitempty"`
	MissingAt          int64  `json:"missing_at,omitempty"`
	MissingReason      string `json:"missing_reason,omitempty"`
	DeletedAt          int64  `json:"deleted_at,omitempty"`
}

type segmentRecord struct {
	SegmentID     string `json:"segment_id"`
	RelativePath  string `json:"relative_path"`
	WriteOffset   int64  `json:"write_offset"`
	TotalBytes    int64  `json:"total_bytes"`
	State         string `json:"state"`
	CreatedAt     int64  `json:"created_at"`
	SealedAt      int64  `json:"sealed_at,omitempty"`
	CompactedAt   int64  `json:"compacted_at,omitempty"`
	MissingAt     int64  `json:"missing_at,omitempty"`
	MissingReason string `json:"missing_reason,omitempty"`
	DeletedAt     int64  `json:"deleted_at,omitempty"`
}

type gcRun struct {
	Epoch        int64  `json:"epoch"`
	State        string `json:"state"`
	StartedAt    int64  `json:"started_at"`
	FinishedAt   int64  `json:"finished_at,omitempty"`
	SafetyCutoff int64  `json:"safety_cutoff"`
	Notes        string `json:"notes,omitempty"`
}

type gcMetadata struct {
	TotalRuns int64   `json:"total_runs"`
	LastEpoch int64   `json:"last_epoch"`
	Recent    []gcRun `json:"recent,omitempty"`
}

type metadata struct {
	Version        int                          `json:"-"`
	TxID           uint64                       `json:"-"`
	NextInodeID    uint64                       `json:"-"`
	NextSegmentSeq int64                        `json:"-"`
	NextGCEpoch    int64                        `json:"-"`
	Tenants        map[string]uint64            `json:"-"`
	Inodes         map[uint64]*inodeRecord      `json:"-"`
	DirEntries     map[uint64]map[string]uint64 `json:"-"`
	Manifests      map[string]*manifestRecord   `json:"-"`
	Chunks         map[string]*chunkRecord      `json:"-"`
	Segments       map[string]*segmentRecord    `json:"-"`
	GC             gcMetadata                   `json:"-"`
	directoryKeys  directoryKeyIndexes
}

type metaTx struct {
	TxID uint64   `json:"txid"`
	Ops  []metaOp `json:"ops"`
}

type metaOp struct {
	Type     string          `json:"type"`
	TenantID string          `json:"tenant_id,omitempty"`
	ParentID uint64          `json:"parent_id,omitempty"`
	Name     string          `json:"name,omitempty"`
	ChildID  uint64          `json:"child_id,omitempty"`
	Inode    *inodeRecord    `json:"inode,omitempty"`
	Manifest *manifestRecord `json:"manifest,omitempty"`
	Chunk    *chunkRecord    `json:"chunk,omitempty"`
	Segment  *segmentRecord  `json:"segment,omitempty"`
	GCRun    *gcRun          `json:"gc_run,omitempty"`
}

type metadataLoadReport struct {
	ReplayWarnings      []metadataReplayWarning
	ValidLogBytes       int64
	AppliedTransactions int
}

type metadataReplayWarning struct {
	Path   string
	Offset int64
	Bytes  int
	Reason string
}

type metaSuperBlock struct {
	FormatVersion  int    `json:"format_version"`
	CheckpointTxID uint64 `json:"checkpoint_txid"`
	LogFile        string `json:"log_file"`
	CRC            uint32 `json:"crc"`
}

func newMetadata() *metadata {
	return &metadata{
		Version:        metaFormatVersion,
		NextInodeID:    1,
		NextSegmentSeq: 1,
		NextGCEpoch:    1,
		Tenants:        map[string]uint64{},
		Inodes:         map[uint64]*inodeRecord{},
		DirEntries:     map[uint64]map[string]uint64{},
		Manifests:      map[string]*manifestRecord{},
		Chunks:         map[string]*chunkRecord{},
		Segments:       map[string]*segmentRecord{},
	}
}

func metaTxLogDir(metaDir string) string {
	return filepath.Join(metaDir, "txlog")
}

func loadMetadata(fs afero.Fs, metaDir string) (*metadata, string, metadataLoadReport, error) {
	meta := newMetadata()
	if err := fs.MkdirAll(metaTxLogDir(metaDir), 0o755); err != nil {
		return nil, "", metadataLoadReport{}, err
	}
	if err := migrateIfNeeded(fs, metaDir); err != nil {
		return nil, "", metadataLoadReport{}, err
	}
	if err := loadCheckpoint(fs, metaDir, meta); err != nil {
		return nil, "", metadataLoadReport{}, err
	}
	super, err := loadMetaSuperBlock(fs, metaDir)
	if err != nil {
		return nil, "", metadataLoadReport{}, err
	}
	logFile := super.LogFile
	if logFile == "" {
		logFile = metaLogFile
	}
	report, err := replayMetaLog(fs, filepath.Join(metaTxLogDir(metaDir), logFile), meta)
	if err != nil {
		return nil, "", metadataLoadReport{}, err
	}
	if meta.TxID < super.CheckpointTxID {
		return nil, "", report, fmt.Errorf("%w: metadata only recovered through transaction %d, want at least %d", ErrCorrupt, meta.TxID, super.CheckpointTxID)
	}
	recoverInProgressMetadata(meta)
	recomputeMetaCounters(meta)
	meta.buildDirectoryIndexes()
	return meta, logFile, report, nil
}

func replayMetaLog(fs afero.Fs, path string, meta *metadata) (metadataLoadReport, error) {
	var report metadataLoadReport
	file, err := fs.Open(path)
	if os.IsNotExist(err) {
		return report, nil
	}
	if err != nil {
		return report, err
	}
	defer file.Close()
	var offset int64
	for {
		var header [12]byte
		n, err := io.ReadFull(file, header[:])
		if err != nil {
			if errors.Is(err, io.EOF) {
				return report, nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				report.ReplayWarnings = append(report.ReplayWarnings, metadataReplayWarning{
					Path:   path,
					Offset: offset,
					Bytes:  n,
					Reason: "partial metadata log frame header ignored",
				})
				return report, nil
			}
			return report, err
		}
		if binary.LittleEndian.Uint32(header[0:4]) != metaFrameMagic {
			return report, fmt.Errorf("%w: invalid metadata log frame magic at %d", ErrCorrupt, offset)
		}
		size := binary.LittleEndian.Uint32(header[4:8])
		wantCRC := binary.LittleEndian.Uint32(header[8:12])
		if size == 0 || size > maxMetaFrameSize {
			return report, fmt.Errorf("%w: invalid metadata log frame size", ErrCorrupt)
		}
		offset += int64(len(header))
		payload := make([]byte, size)
		n, err = io.ReadFull(file, payload)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				report.ReplayWarnings = append(report.ReplayWarnings, metadataReplayWarning{
					Path:   path,
					Offset: offset,
					Bytes:  n,
					Reason: "partial metadata log frame payload ignored",
				})
				return report, nil
			}
			return report, err
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			return report, fmt.Errorf("%w: metadata log frame checksum mismatch", ErrCorrupt)
		}
		var tx metaTx
		if err := json.Unmarshal(payload, &tx); err != nil {
			return report, fmt.Errorf("%w: metadata transaction: %w", ErrCorrupt, err)
		}
		report.ValidLogBytes = offset + int64(size)
		if tx.TxID <= meta.TxID {
			offset += int64(size)
			continue
		}
		if tx.TxID != meta.TxID+1 {
			return report, fmt.Errorf("%w: metadata transaction gap: want %d got %d", ErrCorrupt, meta.TxID+1, tx.TxID)
		}
		applyMetaTx(meta, tx)
		report.AppliedTransactions++
		offset += int64(size)
	}
}

func writeMetaTx(file afero.File, tx metaTx) error {
	if file == nil {
		return fs.ErrClosed
	}
	payload, err := json.Marshal(tx)
	if err != nil {
		return err
	}
	if len(payload) > maxMetaFrameSize {
		return ErrTooLarge
	}
	var header [12]byte
	binary.LittleEndian.PutUint32(header[0:4], metaFrameMagic)
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[8:12], crc32.ChecksumIEEE(payload))
	if n, err := file.Write(header[:]); err != nil {
		return err
	} else if n != len(header) {
		return io.ErrShortWrite
	}
	if n, err := file.Write(payload); err != nil {
		return err
	} else if n != len(payload) {
		return io.ErrShortWrite
	}
	return file.Sync()
}

func applyMetaTx(meta *metadata, tx metaTx) {
	firstDirChange := len(tx.Ops)
	for i, op := range tx.Ops {
		applyMetaOp(meta, op)
		if i < firstDirChange && (op.Type == "put_dirent" || op.Type == "delete_dirent") {
			firstDirChange = i
		}
	}
	meta.updateDirectoryIndexes(tx.Ops[firstDirChange:])
	if tx.TxID > meta.TxID {
		meta.TxID = tx.TxID
	}
}

func applyMetaOp(meta *metadata, op metaOp) {
	switch op.Type {
	case "put_tenant":
		meta.Tenants[op.TenantID] = op.ChildID
	case "del_tenant":
		delete(meta.Tenants, op.TenantID)
	case "put_inode":
		if op.Inode != nil {
			inode := *op.Inode
			inode.Options = copyOptions(inode.Options)
			meta.Inodes[inode.InodeID] = &inode
		}
	case "put_dirent":
		if meta.DirEntries[op.ParentID] == nil {
			meta.DirEntries[op.ParentID] = map[string]uint64{}
		}
		meta.DirEntries[op.ParentID][op.Name] = op.ChildID
	case "delete_dirent":
		if entries := meta.DirEntries[op.ParentID]; entries != nil {
			delete(entries, op.Name)
			if len(entries) == 0 {
				delete(meta.DirEntries, op.ParentID)
			}
		}
	case "put_manifest":
		if op.Manifest != nil {
			manifest := *op.Manifest
			manifest.Chunks = append([]manifestChunk(nil), op.Manifest.Chunks...)
			meta.Manifests[manifest.ManifestID] = &manifest
		}
	case "put_chunk":
		if op.Chunk != nil {
			chunk := *op.Chunk
			meta.Chunks[chunk.ChunkID] = &chunk
		}
	case "put_segment":
		if op.Segment != nil {
			seg := *op.Segment
			meta.Segments[seg.SegmentID] = &seg
		}
	case "append_gcrun":
		if op.GCRun != nil {
			meta.GC.TotalRuns++
			if op.GCRun.Epoch > meta.GC.LastEpoch {
				meta.GC.LastEpoch = op.GCRun.Epoch
			}
			meta.GC.Recent = append(meta.GC.Recent, *op.GCRun)
			trimRecentGCRuns(meta)
		}
	case "put_gcrun":
		if op.GCRun != nil {
			if op.GCRun.Epoch > meta.GC.LastEpoch {
				meta.GC.LastEpoch = op.GCRun.Epoch
			}
			for i := range meta.GC.Recent {
				if meta.GC.Recent[i].Epoch == op.GCRun.Epoch {
					meta.GC.Recent[i] = *op.GCRun
					return
				}
			}
			meta.GC.TotalRuns++
			meta.GC.Recent = append(meta.GC.Recent, *op.GCRun)
			trimRecentGCRuns(meta)
		}
	}
}

func recomputeMetaCounters(meta *metadata) {
	meta.Version = metaFormatVersion
	ensureMetaMaps(meta)
	if meta.NextInodeID == 0 {
		meta.NextInodeID = 1
	}
	if meta.NextSegmentSeq == 0 {
		meta.NextSegmentSeq = 1
	}
	if meta.NextGCEpoch == 0 {
		meta.NextGCEpoch = 1
	}
	for id := range meta.Inodes {
		if id >= meta.NextInodeID {
			meta.NextInodeID = id + 1
		}
	}
	for _, seg := range meta.Segments {
		if seg == nil {
			continue
		}
		seq, err := strconv.ParseInt(seg.SegmentID, 10, 64)
		if err != nil {
			continue
		}
		if seq >= meta.NextSegmentSeq {
			meta.NextSegmentSeq = seq + 1
		}
	}
	if meta.GC.TotalRuns < int64(len(meta.GC.Recent)) {
		meta.GC.TotalRuns = int64(len(meta.GC.Recent))
	}
	for _, run := range meta.GC.Recent {
		if run.Epoch >= meta.NextGCEpoch {
			meta.NextGCEpoch = run.Epoch + 1
		}
		if run.Epoch > meta.GC.LastEpoch {
			meta.GC.LastEpoch = run.Epoch
		}
	}
	if meta.GC.LastEpoch >= meta.NextGCEpoch {
		meta.NextGCEpoch = meta.GC.LastEpoch + 1
	}
	trimRecentGCRuns(meta)
}

func ensureMetaMaps(meta *metadata) {
	if meta.Tenants == nil {
		meta.Tenants = map[string]uint64{}
	}
	if meta.Inodes == nil {
		meta.Inodes = map[uint64]*inodeRecord{}
	}
	if meta.DirEntries == nil {
		meta.DirEntries = map[uint64]map[string]uint64{}
	}
	if meta.Manifests == nil {
		meta.Manifests = map[string]*manifestRecord{}
	}
	if meta.Chunks == nil {
		meta.Chunks = map[string]*chunkRecord{}
	}
	if meta.Segments == nil {
		meta.Segments = map[string]*segmentRecord{}
	}
}

func recoverInProgressMetadata(meta *metadata) {
	for _, seg := range meta.Segments {
		if seg == nil {
			continue
		}
		if seg.State == segmentStateCompacting {
			seg.State = segmentStateSealed
		}
	}
}

// migrateFunc converts metadata from version N to N+1.
type migrateFunc func(fs afero.Fs, metaDir string) error

// migrationChain maps from-version to the migration step that upgrades it.
// Add new entries here when introducing a new format version.
var migrationChain = map[int]migrateFunc{
	1: migrateV1ToV2,
}

func migrateIfNeeded(fs afero.Fs, metaDir string) error {
	super, err := loadMetaSuperBlock(fs, metaDir)
	if err != nil {
		return err
	}
	from := super.FormatVersion
	if from == 0 {
		return nil
	}
	for v := from; v < metaFormatVersion; v++ {
		fn, ok := migrationChain[v]
		if !ok {
			return fmt.Errorf("no migration from version %d", v)
		}
		if err := fn(fs, metaDir); err != nil {
			return fmt.Errorf("migrate V%d→V%d: %w", v, v+1, err)
		}
	}
	return nil
}

func loadMetaSuperBlock(fs afero.Fs, metaDir string) (metaSuperBlock, error) {
	var best metaSuperBlock
	var haveValid bool
	var firstInvalid error
	for _, name := range []string{"SUPER0", "SUPER1"} {
		data, err := afero.ReadFile(fs, filepath.Join(metaDir, name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return metaSuperBlock{}, err
		}
		super, err := decodeMetaSuperBlock(data)
		if err != nil {
			if firstInvalid == nil {
				firstInvalid = err
			}
			continue
		}
		if !haveValid || super.CheckpointTxID >= best.CheckpointTxID {
			best = super
			haveValid = true
		}
	}
	if haveValid {
		return best, nil
	}
	if firstInvalid != nil {
		return metaSuperBlock{}, firstInvalid
	}
	return metaSuperBlock{FormatVersion: metaFormatVersion, LogFile: metaLogFile}, nil
}

func decodeMetaSuperBlock(data []byte) (metaSuperBlock, error) {
	var super metaSuperBlock
	if err := json.Unmarshal(data, &super); err != nil {
		return metaSuperBlock{}, err
	}
	if super.FormatVersion < 1 || super.FormatVersion > metaFormatVersion {
		return metaSuperBlock{}, errors.New("unsupported metadata superblock version")
	}
	if super.LogFile == "" || filepath.Base(super.LogFile) != super.LogFile || !strings.HasSuffix(super.LogFile, ".log") {
		return metaSuperBlock{}, errors.New("invalid metadata superblock log file")
	}
	wantCRC := super.CRC
	super.CRC = 0
	payload, err := json.Marshal(super)
	if err != nil {
		return metaSuperBlock{}, err
	}
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return metaSuperBlock{}, errors.New("metadata superblock checksum mismatch")
	}
	super.CRC = wantCRC
	return super, nil
}

func saveSuperBlock(fs afero.Fs, metaDir string, txid uint64, logFile string) error {
	if logFile == "" || filepath.Base(logFile) != logFile || !strings.HasSuffix(logFile, ".log") {
		return errors.New("invalid metadata log file")
	}
	super := metaSuperBlock{
		FormatVersion:  metaFormatVersion,
		CheckpointTxID: txid,
		LogFile:        logFile,
	}
	payload, err := json.Marshal(super)
	if err != nil {
		return err
	}
	super.CRC = crc32.ChecksumIEEE(payload)
	payload, err = json.Marshal(super)
	if err != nil {
		return err
	}
	name := "SUPER0"
	if txid%2 == 1 {
		name = "SUPER1"
	}
	return writeFileAtomicSync(fs, filepath.Join(metaDir, name), payload, 0o600)
}

func nextMetaLogName(current string) string {
	if current == "" {
		return metaLogFile
	}
	base := strings.TrimSuffix(current, ".log")
	n, err := strconv.Atoi(base)
	if err != nil || n < 1 {
		return metaLogFile
	}
	return fmt.Sprintf("%06d.log", n+1)
}

func trimRecentGCRuns(meta *metadata) {
	if len(meta.GC.Recent) > maxRecentGCRuns {
		meta.GC.Recent = append([]gcRun(nil), meta.GC.Recent[len(meta.GC.Recent)-maxRecentGCRuns:]...)
	}
}

func compactMetadata(meta *metadata) {
	ensureMetaMaps(meta)
	for parentID := range meta.DirEntries {
		inode := meta.Inodes[parentID]
		if inode == nil || !inodeVisibleState(inode.State) || inode.Kind != fileKindDir {
			delete(meta.DirEntries, parentID)
			delete(meta.directoryKeys, parentID)
		}
	}

	referencedInodes := map[uint64]bool{}
	for _, rootID := range meta.Tenants {
		if rootID != 0 {
			referencedInodes[rootID] = true
		}
	}
	for _, entries := range meta.DirEntries {
		for _, childID := range entries {
			if childID != 0 {
				referencedInodes[childID] = true
			}
		}
	}
	for id, inode := range meta.Inodes {
		if inode == nil || (inode.State == fileStateDeleted && !referencedInodes[id]) {
			delete(meta.Inodes, id)
		}
	}

	activeManifestRefs := map[string]bool{}
	for _, inode := range meta.Inodes {
		if inode != nil && inodeVisibleState(inode.State) && inode.Kind == fileKindFile && inode.ManifestID != "" {
			activeManifestRefs[inode.ManifestID] = true
		}
	}
	for id, manifest := range meta.Manifests {
		if manifest == nil || (manifest.State == manifestStateDeleted && manifest.RefCount <= 0 && !activeManifestRefs[id]) {
			delete(meta.Manifests, id)
			continue
		}
		// Clean up orphaned ACTIVE manifests (zero refcount, no inode pointing to them).
		if manifest != nil && manifest.RefCount <= 0 && !activeManifestRefs[id] &&
			manifest.State != manifestStateDegraded {
			delete(meta.Manifests, id)
		}
	}

	for id, chunk := range meta.Chunks {
		if chunk == nil {
			delete(meta.Chunks, id)
			continue
		}
		if chunk.State == chunkStateDeleted && chunk.RefCount <= 0 {
			seg := meta.Segments[chunk.SegmentID]
			if seg == nil || seg.State == segmentStateDeleted {
				delete(meta.Chunks, id)
			}
		}
	}
	segmentRefs := map[string]bool{}
	for _, chunk := range meta.Chunks {
		if chunk != nil && chunk.SegmentID != "" {
			segmentRefs[chunk.SegmentID] = true
		}
	}
	for id, seg := range meta.Segments {
		if seg == nil || (seg.State == segmentStateDeleted && !segmentRefs[id]) {
			delete(meta.Segments, id)
		}
	}
	trimRecentGCRuns(meta)
}

func writeFileAtomicSync(fs afero.Fs, path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := fs.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for i := 0; i < 100; i++ {
		tempName := filepath.Join(dir, ".tmp-"+filepath.Base(path)+"-"+time.Now().Format("20060102150405.000000000")+"-"+strconv.Itoa(i))
		file, err := fs.OpenFile(tempName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if n, writeErr := file.Write(data); writeErr != nil || n != len(data) {
			err = writeErr
			if err == nil {
				err = io.ErrShortWrite
			}
			_ = file.Close()
			_ = fs.Remove(tempName)
			return err
		}
		if err = file.Sync(); err != nil {
			_ = file.Close()
			_ = fs.Remove(tempName)
			return err
		}
		if err = file.Close(); err != nil {
			_ = fs.Remove(tempName)
			return err
		}
		if err = fs.Rename(tempName, path); err != nil {
			_ = fs.Remove(tempName)
			return err
		}
		return syncDir(fs, dir)
	}
	return errors.New("create atomic metadata temp: exhausted attempts")
}

var metadataTempPattern = regexp.MustCompile(`^\.tmp-(SUPER[01]|CLEAN_SHUTDOWN)-[0-9]{14}\.[0-9]{9}-(0|[1-9][0-9]?)$`)

// cleanupMetadataTemps runs on the native filesystem under the store lock.
// It handles only unpublished files from the top-level atomic metadata writes.
func cleanupMetadataTemps(filesystem afero.Fs, metaDir string) (err error) {
	dir, err := filesystem.Open(metaDir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	removed := false
	for {
		entries, readErr := dir.Readdir(128)
		for _, entry := range entries {
			if !entry.Mode().IsRegular() || !metadataTempPattern.MatchString(entry.Name()) {
				continue
			}
			path := filepath.Join(metaDir, entry.Name())
			if removeErr := filesystem.Remove(path); removeErr == nil {
				removed = true
			} else if err == nil && !errors.Is(removeErr, fs.ErrNotExist) {
				err = fmt.Errorf("remove metadata temp %s: %w", path, removeErr)
			}
		}
		if readErr != nil || len(entries) == 0 {
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				err = errors.Join(err, readErr)
			}
			break
		}
	}
	if removed {
		err = errors.Join(err, dir.Sync())
	}
	return err
}

func inodeVisibleState(state string) bool {
	return state == fileStateActive || state == fileStateDegraded
}

func chunkReadableState(state string) bool {
	return state == chunkStateActive || state == chunkStateGarbageCandidate
}

func cloneInode(inode *inodeRecord) *inodeRecord {
	next := *inode
	next.Options = copyOptions(inode.Options)
	return &next
}

func cloneManifest(manifest *manifestRecord) *manifestRecord {
	next := *manifest
	next.Chunks = append([]manifestChunk(nil), manifest.Chunks...)
	return &next
}

func copyOptions(options map[string]string) map[string]string {
	if options == nil {
		return map[string]string{}
	}
	copied := make(map[string]string, len(options))
	for k, v := range options {
		copied[k] = v
	}
	return copied
}

func sortedNames(entries map[string]uint64) []string {
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func nowUnix() int64 {
	return time.Now().UnixNano()
}
