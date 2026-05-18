package stream

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/randolphcyg/gocapture"
)

func TestPublishBatchFeedsBothViews(t *testing.T) {
	core := New(4, 1)
	batch := gocapture.PacketBatch{Packets: []gocapture.RawPacket{{Data: []byte{1}}, {Data: []byte{2}}}}
	core.PublishBatch(batch)
	if got := <-core.Batches(); len(got.Packets) != 2 {
		t.Fatalf("unexpected batch: %+v", got)
	}
	<-core.Packets()
	<-core.Packets()
	if stats := core.Stats(); stats.Received != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	core.Close()
}

func TestPublishBatchTracksBatchDropsSeparately(t *testing.T) {
	core := New(4, 1)
	batch := gocapture.PacketBatch{Packets: []gocapture.RawPacket{{Data: []byte{1}}}}
	core.PublishBatch(batch)
	core.PublishBatch(batch)
	if stats := core.Stats(); stats.BatchDropped != 1 || stats.BufferDropped != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	core.Close()
}

func TestPublishErrorKeepsFirstFailure(t *testing.T) {
	core := New(1, 0)
	first := errors.New("first")
	core.PublishError(first)
	core.PublishError(errors.New("second"))
	if got := <-core.Errors(); !errors.Is(got, first) {
		t.Fatalf("unexpected error: %v", got)
	}
	core.Close()
}

func TestPublishLeaseFeedsSafeCopyAndLeaseView(t *testing.T) {
	core := NewWithLeases(2, 0, 1, 0)
	var released atomic.Int32
	lease := gocapture.NewLease(gocapture.RawPacket{Data: []byte{1, 2}}, func() {
		released.Add(1)
	})
	core.PublishLease(lease)

	gotLease := <-core.Leases()
	gotPacket := <-core.Packets()
	gotLease.Packet().Data[0] = 9
	if gotPacket.Data[0] != 1 {
		t.Fatalf("safe-copy packet was mutated through lease: %+v", gotPacket)
	}
	gotLease.Release()
	gotLease.Release()
	if released.Load() != 1 {
		t.Fatalf("release should be idempotent, got %d", released.Load())
	}
	core.Close()
}

func TestPublishLeaseBatchDropsReleaseLeases(t *testing.T) {
	core := NewWithLeases(4, 1, 0, 1)
	var released atomic.Int32
	newBatch := func() gocapture.LeaseBatch {
		return gocapture.LeaseBatch{Packets: []gocapture.PacketLease{
			gocapture.NewLease(gocapture.RawPacket{Data: []byte{1}}, func() { released.Add(1) }),
		}}
	}
	core.PublishLeaseBatch(newBatch())
	core.PublishLeaseBatch(newBatch())

	if stats := core.Stats(); stats.LeaseDropped != 1 || stats.Received != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if released.Load() != 1 {
		t.Fatalf("dropped lease batch should auto-release once, got %d", released.Load())
	}
	(<-core.LeaseBatches()).Release()
	if released.Load() != 2 {
		t.Fatalf("consumed lease batch should release explicitly, got %d", released.Load())
	}
	core.Close()
}
