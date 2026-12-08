package blobfs

import (
	"context"
	"fmt"
	"os"
	"time"
)

// LeaseOptions controls lease lifetime, holder identity, and read-triggered renewal.
type LeaseOptions struct {
	TTL           time.Duration
	Holder        string
	AutoRenew     bool
	RenewInterval time.Duration
}

// segmentLease is protected by Store.leaseMu; handles carry only its identity.
type segmentLease struct {
	ExpiresAt time.Time
	Holder    string
}

// LeaseHandle identifies one independent lease on a segment.
type LeaseHandle struct {
	store   *Store
	id      string
	segment string
}

// Renew extends an existing, unexpired lease. Released leases cannot be revived.
func (h *LeaseHandle) Renew(ctx context.Context, ttl time.Duration) error {
	if err := h.store.beginOp(ctx); err != nil {
		return err
	}
	defer h.store.endOp()
	ttl, err := normalizeLeaseTTL(ttl, h.store.cfg.GC.DefaultLeaseTTL)
	if err != nil {
		return err
	}
	h.store.leaseMu.Lock()
	defer h.store.leaseMu.Unlock()
	leases := h.store.leases[h.segment]
	lease := leases[h.id]
	if lease == nil {
		return ErrLeaseNotFound
	}
	if !time.Now().Before(lease.ExpiresAt) {
		delete(leases, h.id)
		h.store.leaseCount--
		if len(leases) == 0 {
			delete(h.store.leases, h.segment)
		}
		return ErrLeaseExpired
	}
	lease.ExpiresAt = time.Now().Add(ttl)
	return nil
}

// Release releases this handle only. Repeated releases are harmless.
func (h *LeaseHandle) Release(ctx context.Context) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	h.store.leaseMu.Lock()
	defer h.store.leaseMu.Unlock()
	leases := h.store.leases[h.segment]
	if leases[h.id] != nil {
		delete(leases, h.id)
		h.store.leaseCount--
		if len(leases) == 0 {
			delete(h.store.leases, h.segment)
		}
	}
	return nil
}

// ExpiresAt returns zero after the lease has been released or removed.
func (h *LeaseHandle) ExpiresAt() time.Time {
	h.store.leaseMu.Lock()
	defer h.store.leaseMu.Unlock()
	if lease := h.store.leases[h.segment][h.id]; lease != nil {
		return lease.ExpiresAt
	}
	return time.Time{}
}

// SegmentID returns the segment protected by this handle.
func (h *LeaseHandle) SegmentID() string { return h.segment }

func normalizeLeaseTTL(ttl, defaultTTL time.Duration) (time.Duration, error) {
	if ttl == 0 {
		ttl = defaultTTL
	}
	if ttl < time.Minute {
		return 0, ErrInvalidLeaseTTL
	}
	if ttl > 168*time.Hour {
		ttl = 168 * time.Hour
	}
	return ttl, nil
}

// activeLeaseLocked also removes expired leases and returns the latest expiry.
// The caller holds leaseMu.
func (s *Store) activeLeaseLocked(segmentID string) (time.Time, string) {
	now := time.Now()
	var expires time.Time
	var holder string
	leases := s.leases[segmentID]
	for id, lease := range leases {
		if !now.Before(lease.ExpiresAt) {
			delete(leases, id)
			s.leaseCount--
			continue
		}
		if lease.ExpiresAt.After(expires) {
			expires, holder = lease.ExpiresAt, lease.Holder
		}
	}
	if len(leases) == 0 {
		delete(s.leases, segmentID)
	}
	return expires, holder
}

func (s *Store) hasActiveLease(segmentID string) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	expires, _ := s.activeLeaseLocked(segmentID)
	return !expires.IsZero()
}

// SegmentSafetyInfo describes the state, pins, and leases protecting a segment.
// CanBeDeleted covers these protections; GC also checks references and delays.
type SegmentSafetyInfo struct {
	SegmentID      string
	State          string
	SafetyCutoff   time.Time
	HasActiveLease bool
	LeaseExpiresAt time.Time
	LeaseHolder    string
	CanBeDeleted   bool
}

// GetSegmentSafetyInfo returns a consistent snapshot of a segment's protections.
func (s *Store) GetSegmentSafetyInfo(ctx context.Context, segmentID string) (*SegmentSafetyInfo, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, err
	}
	defer s.endOp()
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	s.leaseMu.Lock()
	expires, holder := s.activeLeaseLocked(segmentID)
	s.leaseMu.Unlock()
	info := &SegmentSafetyInfo{SegmentID: segmentID, State: "NOT_FOUND", HasActiveLease: !expires.IsZero(), LeaseExpiresAt: expires, LeaseHolder: holder, SafetyCutoff: expires}
	if seg := s.meta.Segments[segmentID]; seg != nil {
		info.State = seg.State
		info.CanBeDeleted = expires.IsZero() && !s.segmentPinned(segmentID) && seg.State != segmentStateDeleted && seg.State != segmentStateCompacting
	}
	return info, nil
}

// OpenObjectWithLease opens an immutable reader and atomically grants leases
// for all its segments. The returned handle identifies the first segment.
func (s *Store) OpenObjectWithLease(ctx context.Context, tenantID, path string, opts *LeaseOptions) (*ObjectReader, *LeaseHandle, error) {
	if err := s.beginOp(ctx); err != nil {
		return nil, nil, err
	}
	defer s.endOp()
	requested := LeaseOptions{Holder: "object-reader", AutoRenew: true}
	if opts != nil {
		requested = *opts
		if requested.Holder == "" {
			requested.Holder = "object-reader"
		}
	}
	ttl, err := normalizeLeaseTTL(requested.TTL, s.cfg.GC.DefaultLeaseTTL)
	if err != nil {
		return nil, nil, err
	}
	interval := requested.RenewInterval
	if interval == 0 {
		interval = ttl / 3
	}
	if interval <= 0 || interval >= ttl {
		return nil, nil, ErrInvalidLeaseTTL
	}
	reader, err := s.openReader(tenantID, path, 0, -1)
	if err != nil {
		return nil, nil, err
	}
	needed := len(reader.pinnedSegments)
	if needed == 0 {
		_ = reader.Close()
		return nil, nil, errChunkNotReadable
	}
	s.leaseMu.Lock()
	now := time.Now()
	if needed > s.cfg.GC.MaxConcurrentLeases-s.leaseCount {
		for segment, leases := range s.leases {
			for id, lease := range leases {
				if !now.Before(lease.ExpiresAt) {
					delete(leases, id)
					s.leaseCount--
				}
			}
			if len(leases) == 0 {
				delete(s.leases, segment)
			}
		}
		if needed > s.cfg.GC.MaxConcurrentLeases-s.leaseCount {
			s.leaseMu.Unlock()
			_ = reader.Close()
			return nil, nil, ErrTooManyLeases
		}
	}
	handles := make([]*LeaseHandle, 0, needed)
	for _, segment := range reader.pinnedSegments {
		s.nextLeaseID++
		id := fmt.Sprintf("lease-%d", s.nextLeaseID)
		if s.leases[segment] == nil {
			s.leases[segment] = map[string]*segmentLease{}
		}
		s.leases[segment][id] = &segmentLease{ExpiresAt: now.Add(ttl), Holder: requested.Holder}
		handles = append(handles, &LeaseHandle{store: s, id: id, segment: segment})
	}
	s.leaseCount += needed
	s.leaseMu.Unlock()
	// The enclosing operation keeps Store.Close from closing this reader until
	// its leases are attached and the reader is returned to the caller.
	reader.leaseHandles = handles
	reader.leaseTTL = ttl
	reader.leaseAutoRenew = requested.AutoRenew
	reader.renewInterval = interval
	reader.nextRenew = now.Add(interval)
	return reader, handles[0], nil
}

// ExtendObjectLease renews every segment lease held by the reader.
func (s *Store) ExtendObjectLease(ctx context.Context, reader *ObjectReader, ttl time.Duration) error {
	if err := s.beginOp(ctx); err != nil {
		return err
	}
	defer s.endOp()
	if reader == nil || reader.store != s {
		return os.ErrInvalid
	}
	reader.mu.Lock()
	if reader.closed {
		reader.mu.Unlock()
		return ErrReaderClosed
	}
	handles := append([]*LeaseHandle(nil), reader.leaseHandles...)
	reader.mu.Unlock()
	for _, h := range handles {
		if err := h.Renew(ctx, ttl); err != nil {
			return err
		}
	}
	return nil
}
