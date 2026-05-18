package gocapture

import (
	"context"
	"errors"
	"sync"
	"time"
)

// LinkType is a libpcap LINKTYPE/DLT value.
type LinkType int

const (
	// LinkTypeEthernet is the standard Ethernet DLT/LINKTYPE value.
	LinkTypeEthernet LinkType = 1
)

// RawPacket is the backend-neutral packet shape emitted by all capture sources.
//
// Data from Packets() and PacketBatch values is owned by the caller and remains valid
// after the next backend poll. Backends that can expose zero-copy storage should use
// PacketLease or LeaseBatch instead of weakening this ownership guarantee.
type RawPacket struct {
	Data           []byte
	Timestamp      time.Time
	CaptureLength  int
	OriginalLength int
	LinkType       LinkType
	Interface      string
	Queue          uint16
}

// Clone returns an independently owned copy of pkt.
func (pkt RawPacket) Clone() RawPacket {
	pkt.Data = append([]byte(nil), pkt.Data...)
	return pkt
}

// PacketBatch groups caller-owned packets retrieved in one backend poll operation.
type PacketBatch struct {
	Packets []RawPacket
}

// PacketLease exposes backend-owned packet storage until Release is called.
type PacketLease interface {
	Packet() RawPacket
	Release()
}

// Lease is a reusable PacketLease implementation for backend authors.
type Lease struct {
	packet  RawPacket
	release func()
	once    sync.Once
}

// NewLease creates a packet lease whose release callback runs at most once.
func NewLease(packet RawPacket, release func()) *Lease {
	if release == nil {
		release = func() {}
	}
	return &Lease{packet: packet, release: release}
}

// Packet returns the leased packet view. Data becomes invalid after Release.
func (l *Lease) Packet() RawPacket { return l.packet }

// Release returns the backend-owned storage. It is safe to call repeatedly.
func (l *Lease) Release() { l.once.Do(l.release) }

// LeaseBatch groups leases retrieved in one backend poll operation.
type LeaseBatch struct {
	Packets []PacketLease
}

// Release returns every lease in the batch. It is safe to call repeatedly when the
// underlying leases are idempotent, as leases created by NewLease are.
func (b LeaseBatch) Release() {
	for _, lease := range b.Packets {
		if lease != nil {
			lease.Release()
		}
	}
}

// CaptureStats is a backend-neutral snapshot of capture counters.
type CaptureStats struct {
	Received         uint64
	BufferDropped    uint64
	BatchDropped     uint64
	LeaseDropped     uint64
	KernelDropped    uint64
	InterfaceDropped uint64
}

// PacketSource opens one capture stream.
type PacketSource interface {
	Open(ctx context.Context) (PacketStream, error)
}

// PacketStream exposes safe-copy packets, asynchronous failures, lifecycle, and statistics.
type PacketStream interface {
	Packets() <-chan RawPacket
	Errors() <-chan error
	Stats() CaptureStats
	Close() error
}

// BatchPacketStream is an optional safe-copy extension for burst-oriented backends.
type BatchPacketStream interface {
	PacketStream
	Batches() <-chan PacketBatch
}

// LeasePacketStream is an optional zero-copy extension for one-packet-at-a-time consumers.
type LeasePacketStream interface {
	PacketStream
	Leases() <-chan PacketLease
}

// LeaseBatchPacketStream is an optional zero-copy extension for burst-oriented consumers.
type LeaseBatchPacketStream interface {
	PacketStream
	LeaseBatches() <-chan LeaseBatch
}

// ErrBackendUnavailable marks backends that are implemented but unavailable in the current build/runtime.
var ErrBackendUnavailable = errors.New("capture backend unavailable")
