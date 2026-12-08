package blobfs

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/spf13/afero"
)

const (
	metaCheckpointShards  = 256
	metaCheckpointDir     = "checkpoint"
	metaCheckpointNextDir = "checkpoint_next"
)

type checkpointManifest struct {
	Version int                        `json:"version"`
	TxID    uint64                     `json:"txid"`
	Shards  map[string]checkpointShard `json:"shards"`
}
type checkpointShard struct {
	Count int               `json:"count"`
	Files map[string]string `json:"files"`
}
type checkpointMeta struct {
	Version        int        `json:"version"`
	NextInodeID    uint64     `json:"next_inode_id"`
	NextSegmentSeq int64      `json:"next_segment_seq"`
	NextGCEpoch    int64      `json:"next_gc_epoch"`
	GC             gcMetadata `json:"gc"`
}
type dirEntryLine struct {
	P uint64 `json:"p"`
	N string `json:"n"`
	C uint64 `json:"c"`
}

type checkpointFile struct {
	file   afero.File
	buffer *bufio.Writer
	name   string
	count  int
}
type checkpointWriter struct {
	fs    afero.Fs
	dir   string
	group string
	files [metaCheckpointShards]checkpointFile
}

type checkpointReader struct {
	fs     afero.Fs
	dir    string
	groups map[string]checkpointShard
}

func (w *checkpointWriter) write(shard int, record any) error {
	var err error
	out := &w.files[shard]
	if out.file == nil {
		out.name = fmt.Sprintf("%02x.jsonl", shard)
		if w.group == "tenants" {
			out.name = "tenants.jsonl"
		}
		out.file, err = w.fs.OpenFile(filepath.Join(w.dir, out.name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		out.buffer = bufio.NewWriter(out.file)
	}
	if err := json.NewEncoder(out.buffer).Encode(record); err != nil {
		return err
	}
	out.count++
	return nil
}

func (w *checkpointWriter) finish() (checkpointShard, error) {
	shard := checkpointShard{Files: map[string]string{}}
	var result error
	for i := range w.files {
		out := &w.files[i]
		if out.file == nil {
			continue
		}
		flushErr := out.buffer.Flush()
		var syncErr error
		if flushErr == nil {
			syncErr = out.file.Sync()
		}
		result = errors.Join(result, flushErr, syncErr, out.file.Close())
		out.file = nil
		name := out.name
		if w.group != "tenants" {
			name = filepath.Join(w.group, name)
		}
		shard.Files[strconv.Itoa(i)] = name
		shard.Count += out.count
	}
	return shard, result
}

func (w *checkpointWriter) close() {
	for i := range w.files {
		if f := w.files[i].file; f != nil {
			_ = f.Close()
			w.files[i].file = nil
		}
	}
}

func stringShardIndex(s string) int {
	var h uint64
	for _, b := range []byte(s) {
		h = h*31 + uint64(b)
	}
	return int(h % metaCheckpointShards)
}

func dirEntryShardIndex(parentID uint64, name string) int {
	h := parentID
	for _, b := range []byte(name) {
		h = h*31 + uint64(b)
	}
	return int(h % metaCheckpointShards)
}

func writeCheckpointMap[K comparable, V any](w *checkpointWriter, records map[K]V, shard func(K) int) error {
	for key, record := range records {
		if err := w.write(shard(key), record); err != nil {
			return err
		}
	}
	return nil
}

func saveCheckpoint(fs afero.Fs, metaDir string, meta *metadata) error {
	next := filepath.Join(metaDir, metaCheckpointNextDir)
	// A previous failed publication may have left the only complete snapshot here.
	if _, err := fs.Stat(next); err == nil {
		if _, err := readCheckpointDir(fs, next); err == nil {
			if err := publishCheckpoint(fs, metaDir); err != nil {
				return err
			}
		} else {
			if !errors.Is(err, ErrCorrupt) && !os.IsNotExist(err) {
				return err
			}
			if errors.Is(err, ErrCorrupt) {
				if _, currentErr := readCheckpointDir(fs, filepath.Join(metaDir, metaCheckpointDir)); currentErr != nil {
					return err
				}
			}
			if err := fs.RemoveAll(next); err != nil {
				return err
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := fs.MkdirAll(next, 0o755); err != nil {
		return err
	}
	manifest := checkpointManifest{Version: 2, TxID: meta.TxID, Shards: map[string]checkpointShard{}}
	for _, group := range []string{"tenants", "inodes", "dir_entries", "manifests", "chunks", "segments"} {
		dir := next
		if group != "tenants" {
			dir = filepath.Join(next, group)
		}
		if err := fs.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		w := &checkpointWriter{fs: fs, dir: dir, group: group}
		var err error
		switch group {
		case "tenants":
			for tenant, root := range meta.Tenants {
				if err = w.write(0, [2]any{tenant, root}); err != nil {
					break
				}
			}
		case "inodes":
			err = writeCheckpointMap(w, meta.Inodes, func(id uint64) int { return int(id % metaCheckpointShards) })
		case "dir_entries":
		entries:
			for parent, entries := range meta.DirEntries {
				for name, child := range entries {
					if err = w.write(dirEntryShardIndex(parent, name), dirEntryLine{P: parent, N: name, C: child}); err != nil {
						break entries
					}
				}
			}
		case "manifests":
			err = writeCheckpointMap(w, meta.Manifests, stringShardIndex)
		case "chunks":
			err = writeCheckpointMap(w, meta.Chunks, stringShardIndex)
		case "segments":
			err = writeCheckpointMap(w, meta.Segments, stringShardIndex)
		}
		if err != nil {
			w.close()
			return err
		}
		shard, err := w.finish()
		if err != nil {
			return err
		}
		manifest.Shards[group] = shard
	}
	cm := checkpointMeta{Version: meta.Version, NextInodeID: meta.NextInodeID, NextSegmentSeq: meta.NextSegmentSeq, NextGCEpoch: meta.NextGCEpoch, GC: meta.GC}
	if err := writeJSONFile(fs, filepath.Join(next, "meta.json"), cm); err != nil {
		return err
	}
	// The manifest is the completion marker, written after every data file is synced.
	if err := writeJSONFile(fs, filepath.Join(next, "manifest.json"), manifest); err != nil {
		return err
	}
	return publishCheckpoint(fs, metaDir)
}

func publishCheckpoint(fs afero.Fs, metaDir string) error {
	next := filepath.Join(metaDir, metaCheckpointNextDir)
	// Persist the prepared directory tree before removing the previous snapshot.
	for _, group := range []string{"inodes", "dir_entries", "manifests", "chunks", "segments"} {
		dir := filepath.Join(next, group)
		if _, err := fs.Stat(dir); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return err
		}
		if err := syncDir(fs, dir); err != nil {
			return err
		}
	}
	if err := syncDir(fs, next); err != nil {
		return err
	}
	if err := syncDir(fs, metaDir); err != nil {
		return err
	}
	current := filepath.Join(metaDir, metaCheckpointDir)
	if err := fs.RemoveAll(current); err != nil {
		return err
	}
	if err := fs.Rename(next, current); err != nil {
		return err
	}
	return syncDir(fs, metaDir)
}

func loadCheckpoint(fs afero.Fs, metaDir string, meta *metadata) error {
	next := filepath.Join(metaDir, metaCheckpointNextDir)
	if candidate, err := readCheckpointDir(fs, next); err == nil {
		if err := publishCheckpoint(fs, metaDir); err != nil {
			return err
		}
		*meta = *candidate
		return nil
	} else if !os.IsNotExist(err) && !errors.Is(err, ErrCorrupt) {
		return err
	}
	current := filepath.Join(metaDir, metaCheckpointDir)
	loaded, err := readCheckpointDir(fs, current)
	if err != nil {
		if os.IsNotExist(err) {
			if _, statErr := fs.Stat(current); os.IsNotExist(statErr) {
				return nil
			}
		}
		if !os.IsNotExist(err) && !errors.Is(err, ErrCorrupt) {
			return err
		}
		return fmt.Errorf("%w: checkpoint %s: %w", ErrCorrupt, current, err)
	}
	*meta = *loaded
	return nil
}

func readCheckpointDir(fs afero.Fs, dir string) (*metadata, error) {
	data, err := afero.ReadFile(fs, filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, err
	}
	var manifest checkpointManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("%w: checkpoint manifest: %w", ErrCorrupt, err)
	}
	if manifest.Version != 2 {
		return nil, fmt.Errorf("%w: unsupported checkpoint layout %d", ErrCorrupt, manifest.Version)
	}
	path := filepath.Join(dir, "meta.json")
	data, err = afero.ReadFile(fs, path)
	if err != nil {
		return nil, checkpointReadError(path, err)
	}
	var cm checkpointMeta
	if err := json.Unmarshal(data, &cm); err != nil {
		return nil, checkpointReadError(path, err)
	}
	meta := newMetadata()
	meta.TxID, meta.Version = manifest.TxID, cm.Version
	meta.NextInodeID, meta.NextSegmentSeq, meta.NextGCEpoch, meta.GC = cm.NextInodeID, cm.NextSegmentSeq, cm.NextGCEpoch, cm.GC
	reader := &checkpointReader{fs: fs, dir: dir, groups: manifest.Shards}
	if err := readCheckpointRecords(reader, "tenants", func(pair *[2]json.RawMessage) error {
		var tenant string
		var root uint64
		if err := json.Unmarshal(pair[0], &tenant); err != nil {
			return err
		}
		if err := json.Unmarshal(pair[1], &root); err != nil {
			return err
		}
		if tenant == "" || root == 0 {
			return errors.New("invalid tenant record")
		}
		if _, ok := meta.Tenants[tenant]; ok {
			return errors.New("duplicate tenant")
		}
		meta.Tenants[tenant] = root
		return nil
	}); err != nil {
		return nil, err
	}
	if err := readCheckpointMap(reader, "inodes", meta.Inodes, func(rec *inodeRecord) uint64 { return rec.InodeID }); err != nil {
		return nil, err
	}
	if err := readCheckpointRecords(reader, "dir_entries", func(rec *dirEntryLine) error {
		if rec.P == 0 || rec.N == "" || rec.C == 0 {
			return errors.New("invalid directory entry")
		}
		if meta.DirEntries[rec.P] == nil {
			meta.DirEntries[rec.P] = map[string]uint64{}
		}
		if _, ok := meta.DirEntries[rec.P][rec.N]; ok {
			return errors.New("duplicate directory entry")
		}
		meta.DirEntries[rec.P][rec.N] = rec.C
		return nil
	}); err != nil {
		return nil, err
	}
	if err := readCheckpointMap(reader, "manifests", meta.Manifests, func(rec *manifestRecord) string { return rec.ManifestID }); err != nil {
		return nil, err
	}
	if err := readCheckpointMap(reader, "chunks", meta.Chunks, func(rec *chunkRecord) string { return rec.ChunkID }); err != nil {
		return nil, err
	}
	if err := readCheckpointMap(reader, "segments", meta.Segments, func(rec *segmentRecord) string { return rec.SegmentID }); err != nil {
		return nil, err
	}
	return meta, nil
}

func readCheckpointMap[K comparable, V any](reader *checkpointReader, group string, records map[K]*V, key func(*V) K) error {
	return readCheckpointRecords(reader, group, func(record *V) error {
		id := key(record)
		var zero K
		if _, exists := records[id]; id == zero || exists {
			return errors.New("invalid or duplicate record key")
		}
		records[id] = record
		return nil
	})
}

func readCheckpointRecords[T any](reader *checkpointReader, group string, visit func(*T) error) error {
	shard, ok := reader.groups[group]
	if !ok || shard.Count < 0 {
		return fmt.Errorf("%w: missing or invalid checkpoint group %s", ErrCorrupt, group)
	}
	count := 0
	seen := map[string]bool{}
	for _, name := range shard.Files {
		valid := name == "tenants.jsonl"
		if group != "tenants" {
			valid = filepath.Dir(name) == group && filepath.Clean(name) == name
		}
		if !valid || seen[name] {
			return fmt.Errorf("%w: invalid checkpoint file %q", ErrCorrupt, name)
		}
		seen[name] = true
		path := filepath.Join(reader.dir, name)
		file, err := reader.fs.Open(path)
		if err != nil {
			return checkpointReadError(path, err)
		}
		decoder := json.NewDecoder(file)
		for {
			var record T
			if err := decoder.Decode(&record); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				_ = file.Close()
				return checkpointReadError(path, err)
			}
			if err := visit(&record); err != nil {
				_ = file.Close()
				return fmt.Errorf("%w: checkpoint %s: %w", ErrCorrupt, name, err)
			}
			count++
		}
		if err := file.Close(); err != nil {
			return checkpointReadError(path, err)
		}
	}
	if count != shard.Count {
		return fmt.Errorf("%w: checkpoint %s count: want %d got %d", ErrCorrupt, group, shard.Count, count)
	}
	return nil
}

// Keep filesystem errors distinguishable from malformed checkpoint records.
func checkpointReadError(path string, err error) error {
	var syntax *json.SyntaxError
	var field *json.UnmarshalTypeError
	if os.IsNotExist(err) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &syntax) || errors.As(err, &field) {
		return fmt.Errorf("%w: checkpoint %s: %w", ErrCorrupt, path, err)
	}
	return fmt.Errorf("read checkpoint %s: %w", path, err)
}

func writeJSONFile(fs afero.Fs, path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeFileAtomicSync(fs, path, data, 0o600)
}
