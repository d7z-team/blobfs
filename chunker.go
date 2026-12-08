package blobfs

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"io"
	"math/bits"
)

const chunkReadBufferSize = 128 << 10

var gearTable = makeGearTable()

func scopedHasher(tenantID string, scoped bool) hash.Hash {
	h := sha256.New()
	if scoped && tenantID != "" {
		h.Write([]byte(tenantID))
		h.Write([]byte{0})
	}
	return h
}

func hashBytes(tenantID string, scoped bool, data []byte) string {
	h := scopedHasher(tenantID, scoped)
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

func makeGearTable() [256]uint64 {
	var table [256]uint64
	x := uint64(0x9e3779b97f4a7c15)
	for i := range table {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		table[i] = z ^ (z >> 31)
	}
	return table
}

func manifestID(tenantID, fileHash string, fileSize int64, chunkingType string, refs []manifestChunk) string {
	h := sha256.New()
	h.Write([]byte("manifest"))
	h.Write([]byte{0})
	h.Write([]byte(tenantID))
	h.Write([]byte{0})
	h.Write([]byte(fileHash))
	h.Write([]byte{0})
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], uint64(fileSize))
	h.Write(buf[:8])
	h.Write([]byte(chunkingType))
	h.Write([]byte{0})
	for _, ref := range refs {
		h.Write([]byte(ref.ChunkID))
		binary.LittleEndian.PutUint64(buf[:8], uint64(ref.FileOffset))
		binary.LittleEndian.PutUint64(buf[8:], uint64(ref.ChunkSize))
		h.Write(buf[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func streamChunks(ctx context.Context, input io.Reader, fileHasher hash.Hash, cfg ChunkingConfig, emit func(offset int64, raw []byte) error) error {
	minChunk, maxChunk := cfg.MinSize, cfg.MaxSize
	mask := (uint64(1) << bits.Len(uint(cfg.AvgSize-1))) - 1
	pending := make([]byte, 0, maxChunk+chunkReadBufferSize)
	readBuf := make([]byte, chunkReadBufferSize)
	var offset int64
	for {
		if err := contextError(ctx); err != nil {
			return err
		}
		n, readErr := input.Read(readBuf)
		if n > 0 {
			pending = append(pending, readBuf[:n]...)
			for len(pending) >= maxChunk {
				cut := findChunkCut(pending[:maxChunk], minChunk, maxChunk, mask)
				raw := append([]byte(nil), pending[:cut]...)
				fileHasher.Write(raw)
				if err := emit(offset, raw); err != nil {
					return err
				}
				offset += int64(len(raw))
				copy(pending, pending[cut:])
				pending = pending[:len(pending)-cut]
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if len(pending) == 0 && offset == 0 {
		fileHasher.Write(nil)
		return emit(0, nil)
	}
	if len(pending) > 0 {
		raw := append([]byte(nil), pending...)
		fileHasher.Write(raw)
		return emit(offset, raw)
	}
	return nil
}

func findChunkCut(buf []byte, minSize, maxSize int, mask uint64) int {
	if len(buf) <= maxSize {
		maxSize = len(buf)
	}
	if minSize > maxSize {
		return maxSize
	}
	fp := uint64(0)
	for i := 0; i < maxSize; i++ {
		fp = (fp << 1) + gearTable[buf[i]]
		if i+1 >= minSize && (fp&mask) == 0 {
			return i + 1
		}
	}
	return maxSize
}
