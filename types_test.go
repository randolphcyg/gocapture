package gocapture

import (
	"sync/atomic"
	"testing"
)

func TestRawPacketCloneOwnsData(t *testing.T) {
	pkt := RawPacket{Data: []byte{1, 2, 3}}
	clone := pkt.Clone()
	pkt.Data[0] = 9
	if clone.Data[0] != 1 {
		t.Fatalf("clone shares storage with source: %+v", clone)
	}
}

func TestLeaseReleaseIsIdempotent(t *testing.T) {
	var released atomic.Int32
	lease := NewLease(RawPacket{}, func() { released.Add(1) })
	lease.Release()
	lease.Release()
	if released.Load() != 1 {
		t.Fatalf("release called %d times", released.Load())
	}
}

func TestLeaseBatchRelease(t *testing.T) {
	var released atomic.Int32
	batch := LeaseBatch{Packets: []PacketLease{
		NewLease(RawPacket{}, func() { released.Add(1) }),
		NewLease(RawPacket{}, func() { released.Add(1) }),
	}}
	batch.Release()
	batch.Release()
	if released.Load() != 2 {
		t.Fatalf("expected each lease once, got %d", released.Load())
	}
}
