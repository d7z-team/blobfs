package blobfs

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"
)

const crashBatchSize = 80

func TestLinuxCrashWriterProcess(t *testing.T) {
	base := os.Getenv("BLOBFS_TEST_CRASH_STORE")
	if base == "" {
		t.Skip("subprocess fixture")
	}
	start, err := strconv.Atoi(os.Getenv("BLOBFS_TEST_CRASH_START"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := Open(base, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := start; i < start+crashBatchSize; i++ {
		key := fmt.Sprintf("key-%03d", i)
		if _, err := store.Put(ctx, "tenant", key, strings.NewReader(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stdout.WriteString("ready\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}

func TestChaosLinuxCrashReopenRotatesWAL(t *testing.T) {
	base := t.TempDir()
	metaDir := filepath.Join(base, "meta")
	store, err := Open(base, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Mkdir("tenant", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	initial, err := loadMetaSuperBlock(afero.NewOsFs(), metaDir)
	if err != nil {
		t.Fatal(err)
	}
	// Each process exits below the threshold when considered alone.
	for batch := range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		t.Cleanup(cancel)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLinuxCrashWriterProcess$")
		cmd.Env = append(os.Environ(), "BLOBFS_TEST_CRASH_STORE="+base,
			"BLOBFS_TEST_CRASH_START="+strconv.Itoa(batch*crashBatchSize))
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cmd.StdinPipe(); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("writer readiness %q: %v\n%s", line, err, &stderr)
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		var exit *exec.ExitError
		if err := cmd.Wait(); !errors.As(err, &exit) {
			t.Fatalf("writer did not exit abruptly: %v", err)
		}
		cancel()
		super, err := loadMetaSuperBlock(afero.NewOsFs(), metaDir)
		if err != nil {
			t.Fatal(err)
		}
		if sameGeneration := super.LogFile == initial.LogFile; sameGeneration != (batch == 0) {
			t.Fatalf("batch %d active WAL: got %s, started at %s", batch, super.LogFile, initial.LogFile)
		}
	}
	reopened, err := Open(base, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	stats, err := reopened.Stats(testContext(t))
	if err != nil || stats.Objects != 2*crashBatchSize {
		t.Fatalf("after restart stats = %+v, %v", stats, err)
	}
	for _, key := range []string{"key-000", "key-079", "key-080", "key-159"} {
		if got := string(readTestBytes(t, reopened, "tenant", key)); got != key {
			t.Fatalf("recovered %s = %q", key, got)
		}
	}
	putTestBytes(t, reopened, "tenant", "after", []byte("still writable"))
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLinuxMetadataTempCleanup(t *testing.T) {
	base := t.TempDir()
	metaDir := filepath.Join(base, "meta")
	store, err := Open(base, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(metaTxLogDir(metaDir), store.metaLogName)
	if err := os.WriteFile(logPath, []byte{1, 2, 3}, 0o600); err != nil {
		t.Fatal(err)
	}
	const stamp = "20261209000000.000000000"
	temps := []string{".tmp-CLEAN_SHUTDOWN-" + stamp + "-0"}
	for i := range 140 {
		temps = append(temps, fmt.Sprintf(".tmp-SUPER%d-202612090000%02d.%09d-0", i%2, i%60, i))
	}
	keep := []string{".tmp-SUPER0-invalid", "other", filepath.Join("checkpoint_next", ".tmp-SUPER0-"+stamp+"-0")}
	if err := os.Mkdir(filepath.Join(metaDir, "checkpoint_next"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range append(temps, keep...) {
		if err := os.WriteFile(filepath.Join(metaDir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := ".tmp-SUPER0-" + stamp + "-99"
	if err := os.Symlink("other", filepath.Join(metaDir, link)); err != nil {
		t.Fatal(err)
	}
	keep = append(keep, link)
	store, err = Open(base, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, name := range temps {
		if _, err := os.Lstat(filepath.Join(metaDir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("temporary file %s was retained: %v", name, err)
		}
	}
	for _, name := range keep {
		if _, err := os.Lstat(filepath.Join(metaDir, name)); err != nil {
			t.Fatalf("unrelated entry %s was removed: %v", name, err)
		}
	}
	for _, name := range temps[:2] {
		if err := os.WriteFile(filepath.Join(metaDir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fsys := &faultFS{Fs: afero.NewOsFs()}
	fsys.failRemovesContaining(temps[0], 1)
	store.metadataTempCleanupErr = cleanupMetadataTemps(fsys, metaDir)
	if !errors.Is(store.metadataTempCleanupErr, errInjectedFSFault) {
		t.Fatalf("cleanup failure missing: %v", store.metadataTempCleanupErr)
	}
	if _, err := os.Stat(filepath.Join(metaDir, temps[0])); err != nil {
		t.Fatalf("failed entry should remain: %v", err)
	}
	if _, err := os.Stat(filepath.Join(metaDir, temps[1])); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cleanup stopped at the first failure: %v", err)
	}
	ctx := testContext(t)
	health, err := store.Health(ctx)
	if err != nil || health.State != HealthDegraded || !health.Writable {
		t.Fatalf("cleanup affected store availability: %+v, %v", health, err)
	}
	if !slices.ContainsFunc(health.Checks, func(check HealthCheck) bool {
		return check.Name == string(IssueMetadataTempCleanup) && !check.OK
	}) {
		t.Fatalf("cleanup warning missing from health: %+v", health.Checks)
	}
	diagnose, err := store.Diagnose(ctx, DiagnoseOptions{})
	if err != nil || !hasIssue(diagnose, IssueMetadataTempCleanup) {
		t.Fatalf("cleanup warning missing: %+v, %v", diagnose, err)
	}
	diagnose, err = store.Diagnose(ctx, DiagnoseOptions{MaxIssues: 1})
	if err != nil || !hasIssue(diagnose, IssueMetadataLogTornTail) {
		t.Fatalf("limited diagnosis hid the WAL recovery warning: %+v, %v", diagnose, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(base, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if _, err := os.Stat(filepath.Join(metaDir, temps[0])); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cleanup was not retried on reopen: %v", err)
	}
}
