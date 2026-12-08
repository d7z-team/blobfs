package blobfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"slices"
	"testing"
	"testing/iotest"
)

func TestStreamChunkingMatchesInput(t *testing.T) {
	for _, cfg := range []ChunkingConfig{{MinSize: 1, AvgSize: 1, MaxSize: 1}, {MinSize: 8, AvgSize: 17, MaxSize: 64}, {MinSize: 16, AvgSize: 32, MaxSize: 64}} {
		for _, length := range []int{0, 1, 1024} {
			input := make([]byte, length)
			for i := range input {
				input[i] = byte(i)
			}
			var expectedSizes []int
			for _, oneByte := range []bool{false, true} {
				var reader io.Reader = bytes.NewReader(input)
				if oneByte {
					reader = iotest.OneByteReader(reader)
				}
				var output bytes.Buffer
				var sizes []int
				hasher := sha256.New()
				err := streamChunks(context.Background(), reader, hasher, cfg, func(offset int64, data []byte) error {
					if offset != int64(output.Len()) || len(data) > cfg.MaxSize {
						t.Errorf("invalid chunk: offset=%d size=%d", offset, len(data))
					}
					sizes = append(sizes, len(data))
					_, err := output.Write(data)
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				wantHash := sha256.Sum256(input)
				if !bytes.Equal(output.Bytes(), input) || !bytes.Equal(hasher.Sum(nil), wantHash[:]) {
					t.Fatal("chunking changed content or hash")
				}
				for _, size := range sizes[:len(sizes)-1] {
					if size < cfg.MinSize {
						t.Fatalf("nonterminal chunk below minimum: %d", size)
					}
				}
				if !oneByte {
					expectedSizes = sizes
				} else if !slices.Equal(sizes, expectedSizes) {
					t.Fatalf("reader buffering changed boundaries: %v != %v", sizes, expectedSizes)
				}
			}
		}
	}
}

func TestChunkCutsRespectBounds(t *testing.T) {
	data := make([]byte, 64)
	for value := 0; value < 256; value++ {
		for i := range data {
			data[i] = byte(value)
		}
		if cut := findChunkCut(data, 16, 64, 31); cut < 16 || cut > 64 {
			t.Fatalf("byte %d: invalid cut %d", value, cut)
		}
	}
}
