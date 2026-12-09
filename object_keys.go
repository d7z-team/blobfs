package blobfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io/fs"
	"strings"
)

const (
	defaultObjectKeyLimit      = 100
	maxObjectKeyLimit          = 1000
	objectKeyScanBudget        = 4096
	objectKeyCursorVersion     = 1
	objectKeyCursorScopeOffset = 1 + 8 // version and tenant root inode
	objectKeyCursorHeaderSize  = objectKeyCursorScopeOffset + sha256.Size
)

// ListObjectKeysOptions selects a range and page size for ListObjectKeys.
type ListObjectKeysOptions struct {
	Prefix string // Literal prefix of the tenant-relative key.
	Cursor string // NextCursor from the same store, tenant, and prefix, or empty to start.
	Limit  int    // Maximum keys, 1 through 1000. Zero uses 100.
}

// ObjectKeyPage contains file keys in byte order. Continue while NextCursor
// is nonempty, even when Keys is empty.
type ObjectKeyPage struct {
	Keys       []string
	NextCursor string
}

// ListObjectKeys lists reachable file keys, including degraded files, from the
// current tenant namespace. Keys added or moved at or before the cursor require
// a new scan. A missing tenant yields an empty first page. Resuming after a
// tenant is deleted or replaced returns ErrConflict.
func (s *Store) ListObjectKeys(ctx context.Context, tenantID string, opts ListObjectKeysOptions) (ObjectKeyPage, error) {
	if err := s.beginOp(ctx); err != nil {
		return ObjectKeyPage{}, err
	}
	defer s.endOp()
	if err := validateTenantID(tenantID, s.cfg); err != nil {
		return ObjectKeyPage{}, err
	}
	limit := opts.Limit
	if limit < 0 || limit > maxObjectKeyLimit {
		return ObjectKeyPage{}, fmt.Errorf("object key limit: %w", fs.ErrInvalid)
	}
	if limit == 0 {
		limit = defaultObjectKeyLimit
	}
	var after string
	var cursorRoot uint64
	var header [objectKeyCursorHeaderSize]byte
	header[0] = objectKeyCursorVersion
	scope := sha256.Sum256([]byte(tenantID + "\x00" + opts.Prefix))
	copy(header[objectKeyCursorScopeOffset:], scope[:])
	if opts.Cursor != "" {
		data, err := base64.RawURLEncoding.DecodeString(opts.Cursor)
		if err != nil || len(data) <= len(header) || data[0] != header[0] ||
			!bytes.Equal(data[objectKeyCursorScopeOffset:len(header)], scope[:]) {
			return ObjectKeyPage{}, fmt.Errorf("object key cursor: %w", fs.ErrInvalid)
		}
		cursorRoot = binary.BigEndian.Uint64(data[1:objectKeyCursorScopeOffset])
		after = string(data[len(header):])
		if cursorRoot == 0 || !strings.HasPrefix(after, opts.Prefix) {
			return ObjectKeyPage{}, fmt.Errorf("object key cursor: %w", fs.ErrInvalid)
		}
	}

	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if err := ctx.Err(); err != nil {
		return ObjectKeyPage{}, err
	}
	rootID := s.meta.Tenants[tenantID]
	root := s.visibleInodeLocked(rootID)
	if cursorRoot != 0 && (cursorRoot != rootID || root == nil) {
		return ObjectKeyPage{}, fmt.Errorf("object key cursor tenant changed: %w", ErrConflict)
	}
	if root == nil || root.Kind != fileKindDir {
		return ObjectKeyPage{}, nil
	}
	keys, resume := s.scanObjectKeysLocked(ctx, rootID, tenantID, opts.Prefix, after, limit)
	if err := ctx.Err(); err != nil {
		return ObjectKeyPage{}, err
	}
	page := ObjectKeyPage{Keys: keys}
	if resume != "" {
		binary.BigEndian.PutUint64(header[1:objectKeyCursorScopeOffset], rootID)
		page.NextCursor = base64.RawURLEncoding.EncodeToString(append(header[:], resume...))
	}
	return page, nil
}

// scanObjectKeysLocked walks in full-key order. The ancestor chain used to
// reach the lower bound does not consume the scan budget on continuation.
func (s *Store) scanObjectKeysLocked(ctx context.Context, rootID uint64, tenantID, prefix, after string, limit int) ([]string, string) {
	var keys []string
	var resume string
	var stopped bool
	remaining := objectKeyScanBudget
	lower := max(prefix, after)
	lowerBytes, afterBytes, prefixBytes := []byte(lower), []byte(after), []byte(prefix)
	ancestors := map[uint64]bool{rootID: true}
	var walk func(uint64, []byte, string)
	walk = func(parentID uint64, dirKey []byte, from string) {
		entries := s.meta.DirEntries[parentID]
		if len(entries) == 0 {
			return
		}
		seek := from
		if i := strings.IndexByte(from, '/'); i >= 0 {
			seek = from[:i+1]
		}
		key := dirKey
		s.meta.visitDirectoryKeys(parentID, seek, func(localKey string) bool {
			if ctx.Err() != nil {
				stopped = true
				return false
			}
			key = append(key[:len(dirKey)], localKey...)
			inRange := bytes.Compare(key, lowerBytes) >= 0 && !bytes.Equal(key, afterBytes)
			if inRange && !bytes.HasPrefix(key, prefixBytes) {
				stopped = true
				return false
			}
			name := strings.TrimSuffix(localKey, "/")
			child := s.visibleInodeLocked(entries[name])
			if child != nil && child.TenantID != tenantID {
				child = nil
			}
			if inRange {
				remaining--
				var fileKey string
				if child != nil && child.Kind == fileKindFile {
					if keys == nil {
						keys = make([]string, 0, limit)
					}
					fileKey = string(key)
					keys = append(keys, fileKey)
				}
				if len(keys) == limit || remaining == 0 {
					resume = fileKey
					if resume == "" {
						resume = string(key)
					}
					stopped = true
					return false
				}
			}
			if child != nil && child.Kind == fileKindDir && !ancestors[child.InodeID] {
				childFrom, matches := strings.CutPrefix(from, localKey)
				if !matches {
					childFrom = ""
				}
				ancestors[child.InodeID] = true
				walk(child.InodeID, key, childFrom)
				delete(ancestors, child.InodeID)
			}
			return !stopped
		})
	}
	walk(rootID, nil, lower)
	return keys, resume
}
