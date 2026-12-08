package blobfs_test

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/spf13/afero"
	blobfs "gopkg.d7z.net/blobfs"
)

func TestExternalWalkAndObjectSmoke(t *testing.T) {
	ctx := context.Background()
	store, err := blobfs.OpenFS(afero.NewMemMapFs(), "/blobfs", blobfs.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.MkdirAll("tenant/docs", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, "tenant", "docs/file", strings.NewReader("data"), nil); err != nil {
		t.Fatal(err)
	}
	seen := false
	if err := store.WalkTenant(ctx, "tenant", func(result blobfs.WalkResult) bool {
		if result.Path == "docs/file" {
			seen = result.TenantID == "tenant" && result.Inode.Size == 4 && result.Depth == 2
		}
		return true
	}, &blobfs.WalkOptions{Workers: 1}); err != nil {
		t.Fatal(err)
	}
	if !seen {
		t.Fatal("external callback did not receive complete path information")
	}
	file, err := store.TenantFS("tenant").Open("docs/file")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil || string(data) != "data" {
		t.Fatalf("read: %q %v", data, err)
	}
}
