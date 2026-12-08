package blobfs

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"
)

func openTestLease(t *testing.T, store *Store, opts *LeaseOptions) (*ObjectReader, *LeaseHandle) {
	t.Helper()
	reader, handle, err := store.OpenObjectWithLease(testContext(t), "tenant-a", "file", opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return reader, handle
}

func TestIndependentLeasesAndRelease(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("content"))
	first, h1 := openTestLease(t, store, &LeaseOptions{TTL: time.Hour, AutoRenew: false, Holder: "first"})
	second, h2 := openTestLease(t, store, &LeaseOptions{TTL: 2 * time.Hour, AutoRenew: false, Holder: "second"})
	info, err := store.GetSegmentSafetyInfo(testContext(t), h1.SegmentID())
	if err != nil || !info.HasActiveLease || info.LeaseHolder != "second" || info.CanBeDeleted {
		t.Fatalf("safety: %+v %v", info, err)
	}
	if err := h2.Release(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if err := h2.Release(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if !h2.ExpiresAt().IsZero() || !store.hasActiveLease(h1.SegmentID()) {
		t.Fatal("independent lease removed")
	}
	if err := h1.Renew(testContext(t), 3*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := h2.Renew(testContext(t), time.Hour); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("released lease revived: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if store.hasActiveLease(h1.SegmentID()) {
		t.Fatal("lease leaked")
	}
	if _, err := io.ReadAll(second); err != nil {
		t.Fatalf("reader pin must outlive explicit lease release: %v", err)
	}
}

func TestLeaseExpiryAndLimits(t *testing.T) {
	cfg := testConfig()
	cfg.GC.MaxConcurrentLeases = 2
	store := openTestStoreWithConfig(t, cfg)
	putTestBytes(t, store, "tenant-a", "file", []byte("content"))
	_, first := openTestLease(t, store, nil)
	_, second := openTestLease(t, store, nil)
	if r, _, err := store.OpenObjectWithLease(testContext(t), "tenant-a", "file", nil); !errors.Is(err, ErrTooManyLeases) {
		if r != nil {
			r.Close()
		}
		t.Fatalf("limit counts handles: %v", err)
	}
	store.leaseMu.Lock()
	store.leases[first.segment][first.id].ExpiresAt = time.Now().Add(-time.Second)
	store.leaseMu.Unlock()
	_, third := openTestLease(t, store, nil)
	if err := first.Renew(testContext(t), time.Hour); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("expired lease not collected at limit: %v", err)
	}
	store.leaseMu.Lock()
	store.leases[second.segment][second.id].ExpiresAt = time.Now().Add(-time.Second)
	store.leaseMu.Unlock()
	if err := second.Renew(testContext(t), time.Hour); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("renew expired: %v", err)
	}
	if !store.hasActiveLease(third.segment) {
		t.Fatal("live lease lost")
	}
}

func TestLeaseTTLAndContextValidation(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", []byte("content"))
	for _, opts := range []LeaseOptions{{TTL: -time.Second}, {TTL: time.Second}, {TTL: time.Hour, RenewInterval: -time.Second}, {TTL: time.Hour, RenewInterval: time.Hour}} {
		r, _, err := store.OpenObjectWithLease(testContext(t), "tenant-a", "file", &opts)
		if !errors.Is(err, ErrInvalidLeaseTTL) {
			if r != nil {
				r.Close()
			}
			t.Fatalf("invalid %+v: %v", opts, err)
		}
	}
	reader, handle := openTestLease(t, store, &LeaseOptions{TTL: 200 * time.Hour})
	if remaining := time.Until(handle.ExpiresAt()); remaining > 168*time.Hour || remaining < 167*time.Hour {
		t.Fatalf("TTL not capped: %v", remaining)
	}
	if err := handle.Renew(testContext(t), time.Second); !errors.Is(err, ErrInvalidLeaseTTL) {
		t.Fatalf("short renew: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := handle.Renew(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := handle.Release(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, _, err := store.OpenObjectWithLease(ctx, "tenant-a", "file", nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := store.ExtendObjectLease(testContext(t), nil, time.Hour); !errors.Is(err, os.ErrInvalid) {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.ExtendObjectLease(testContext(t), reader, time.Hour); !errors.Is(err, ErrReaderClosed) {
		t.Fatal(err)
	}
}

func TestLeaseAutomaticRenewalUsesRequestedTTLAndInterval(t *testing.T) {
	for _, automatic := range []bool{false, true} {
		t.Run(map[bool]string{false: "manual", true: "automatic"}[automatic], func(t *testing.T) {
			store := openTestStore(t)
			putTestBytes(t, store, "tenant-a", "file", []byte("content"))
			reader, handle := openTestLease(t, store, &LeaseOptions{TTL: 2 * time.Hour, AutoRenew: automatic, RenewInterval: time.Minute})
			before := time.Now().Add(time.Minute)
			store.leaseMu.Lock()
			store.leases[handle.segment][handle.id].ExpiresAt = before
			store.leaseMu.Unlock()
			reader.mu.Lock()
			reader.nextRenew = time.Now().Add(time.Hour)
			reader.mu.Unlock()
			if _, err := reader.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			if !handle.ExpiresAt().Equal(before) {
				t.Fatal("renewed before requested interval")
			}
			reader.mu.Lock()
			reader.nextRenew = time.Time{}
			reader.mu.Unlock()
			if _, err := reader.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			after := handle.ExpiresAt()
			if automatic && (time.Until(after) < 119*time.Minute || time.Until(after) > 2*time.Hour) {
				t.Fatalf("renewal changed requested TTL: %v", after)
			}
			if !automatic && !after.Equal(before) {
				t.Fatal("automatic renewal was disabled")
			}
		})
	}
}

func TestExtendObjectLeaseCoversAllSegments(t *testing.T) {
	cfg := testConfig()
	cfg.SegmentSize = 128
	cfg.Chunking = ChunkingConfig{Algorithm: "FastCDC", MinSize: 8, AvgSize: 8, MaxSize: 8}
	store := openTestStoreWithConfig(t, cfg)
	putTestBytes(t, store, "tenant-a", "file", []byte("01234567abcdefghABCDEFGHijklmnop"))
	reader, _ := openTestLease(t, store, nil)
	if len(reader.leaseHandles) < 2 {
		t.Fatal("fixture needs multiple segments")
	}
	if err := store.ExtendObjectLease(testContext(t), reader, 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, handle := range reader.leaseHandles {
		if time.Until(handle.ExpiresAt()) < 47*time.Hour {
			t.Fatal("segment lease was not extended")
		}
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	store.leaseMu.Lock()
	defer store.leaseMu.Unlock()
	if store.leaseCount != 0 || len(store.leases) != 0 {
		t.Fatal("multi-segment lease leaked")
	}
}

func TestLeaseReadRenewCloseConcurrent(t *testing.T) {
	store := openTestStore(t)
	putTestBytes(t, store, "tenant-a", "file", make([]byte, 2048))
	reader, handle := openTestLease(t, store, nil)
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for action := 0; action < 5; action++ {
		wg.Add(1)
		go func(action int) {
			defer wg.Done()
			iterations := 100
			if action == 4 {
				iterations = 5
			}
			for i := 0; i < iterations; i++ {
				var err error
				switch action {
				case 0:
					_, err = reader.Read(make([]byte, 1))
				case 1:
					err = handle.Renew(context.Background(), time.Hour)
				case 2:
					err = store.ExtendObjectLease(context.Background(), reader, time.Hour)
				case 3:
					err = reader.Close()
				case 4:
					_, err = store.RunGC(context.Background(), GCOptions{Compact: true})
				}
				if err != nil && !errors.Is(err, ErrReaderClosed) && !errors.Is(err, ErrLeaseNotFound) && !errors.Is(err, io.EOF) {
					errs <- err
					return
				}
			}
		}(action)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	store.leaseMu.Lock()
	defer store.leaseMu.Unlock()
	if store.leaseCount != 0 {
		t.Fatalf("leaked %d leases", store.leaseCount)
	}
}

func TestMultiSegmentLeaseReservationIsAtomic(t *testing.T) {
	cfg := testConfig()
	cfg.SegmentSize = 128
	cfg.GC.MaxConcurrentLeases = 5
	cfg.Chunking = ChunkingConfig{Algorithm: "FastCDC", MinSize: 8, AvgSize: 8, MaxSize: 8}
	store := openTestStoreWithConfig(t, cfg)
	putTestBytes(t, store, "tenant-a", "file", []byte("01234567abcdefghABCDEFGHijklmnop"))
	reader, _ := openTestLease(t, store, nil)
	if len(reader.pinnedSegments) != 4 {
		t.Fatal("fixture needs four segments")
	}
	if failed, _, err := store.OpenObjectWithLease(testContext(t), "tenant-a", "file", nil); !errors.Is(err, ErrTooManyLeases) {
		if failed != nil {
			failed.Close()
		}
		t.Fatalf("reservation limit: %v", err)
	}
	store.leaseMu.Lock()
	count := store.leaseCount
	store.leaseMu.Unlock()
	if count != 4 {
		t.Fatalf("partial reservation changed lease count: %d", count)
	}
	store.pinMu.Lock()
	defer store.pinMu.Unlock()
	for _, segment := range reader.pinnedSegments {
		if store.pins[segment] != 1 {
			t.Errorf("failed open leaked pin: %s=%d", segment, store.pins[segment])
		}
	}
}
