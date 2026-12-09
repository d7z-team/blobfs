package blobfs

import (
	"slices"

	"github.com/google/btree"
)

const (
	maxUnindexedDirectoryEntries = 128
	minIndexedDirectoryEntries   = 64
)

// directoryKeyIndexes indexes wide directories by their child path boundaries.
// DirEntries remains the source of child IDs and the persisted representation.
type directoryKeyIndexes map[uint64]*btree.BTreeG[string]

func (m *metadata) buildDirectoryIndexes() {
	m.directoryKeys = make(directoryKeyIndexes)
	for parentID, entries := range m.DirEntries {
		if len(entries) > maxUnindexedDirectoryEntries {
			m.indexDirectory(parentID, entries)
		}
	}
}

func (m *metadata) indexDirectory(parentID uint64, entries map[string]uint64) {
	tree := btree.NewOrderedG[string](16)
	for name, id := range entries {
		tree.ReplaceOrInsert(directorySortKey(name, m.Inodes[id]))
	}
	m.directoryKeys[parentID] = tree
}

// updateDirectoryIndexes reads the final bindings after all transaction ops.
// Some puts publish the dentry before installing the new inode record.
func (m *metadata) updateDirectoryIndexes(ops []metaOp) {
	if m.directoryKeys == nil {
		return // Recovery builds indexes once, after replay.
	}
	for _, op := range ops {
		if op.Type != "put_dirent" && op.Type != "delete_dirent" {
			continue
		}
		entries := m.DirEntries[op.ParentID]
		tree := m.directoryKeys[op.ParentID]
		switch {
		case tree == nil:
			if len(entries) > maxUnindexedDirectoryEntries {
				m.indexDirectory(op.ParentID, entries)
			}
		case len(entries) <= minIndexedDirectoryEntries:
			delete(m.directoryKeys, op.ParentID)
		default:
			child := entries[op.Name]
			sortKey := directorySortKey(op.Name, m.Inodes[child])
			if sortKey == op.Name {
				tree.Delete(op.Name + "/")
			} else {
				tree.Delete(op.Name)
			}
			if child == 0 {
				tree.Delete(sortKey)
			} else {
				tree.ReplaceOrInsert(sortKey)
			}
		}
	}
}

// visitDirectoryKeys uses the index for a wide directory and bounds the sort
// to one small directory otherwise. Directory keys include the separator.
func (m *metadata) visitDirectoryKeys(parentID uint64, start string, visit func(string) bool) {
	if tree := m.directoryKeys[parentID]; tree != nil {
		tree.AscendGreaterOrEqual(start, visit)
		return
	}
	var scratch [maxUnindexedDirectoryEntries]string
	keys := scratch[:0]
	for name, id := range m.DirEntries[parentID] {
		if key := directorySortKey(name, m.Inodes[id]); key >= start {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	for _, key := range keys {
		if !visit(key) {
			return
		}
	}
}

func directorySortKey(name string, inode *inodeRecord) string {
	if inode != nil && inode.Kind == fileKindDir {
		return name + "/"
	}
	return name
}
