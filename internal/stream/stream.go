package stream

import (
	"sync"
	"sync/atomic"

	"github.com/randolphcyg/gocapture"
)

// Core owns bounded packet delivery, optional batch/lease delivery, async errors, and shared counters.
type Core struct {
	packets       chan gocapture.RawPacket
	batches       chan gocapture.PacketBatch
	leases        chan gocapture.PacketLease
	leaseBatches  chan gocapture.LeaseBatch
	errors        chan error
	done          chan struct{}
	closeOnce     sync.Once
	received      atomic.Uint64
	bufferDropped atomic.Uint64
	batchDropped  atomic.Uint64
	leaseDropped  atomic.Uint64
	kernelDropped atomic.Uint64
	ifaceDropped  atomic.Uint64
}

func New(bufferSize, batchBufferSize int) *Core {
	return NewWithLeases(bufferSize, batchBufferSize, 0, 0)
}

func NewWithLeases(bufferSize, batchBufferSize, leaseBufferSize, leaseBatchBufferSize int) *Core {
	if bufferSize <= 0 {
		bufferSize = 1024
	}
	core := &Core{
		packets: make(chan gocapture.RawPacket, bufferSize),
		errors:  make(chan error, 1),
		done:    make(chan struct{}),
	}
	if batchBufferSize > 0 {
		core.batches = make(chan gocapture.PacketBatch, batchBufferSize)
	}
	if leaseBufferSize > 0 {
		core.leases = make(chan gocapture.PacketLease, leaseBufferSize)
	}
	if leaseBatchBufferSize > 0 {
		core.leaseBatches = make(chan gocapture.LeaseBatch, leaseBatchBufferSize)
	}
	return core
}

func (c *Core) Packets() <-chan gocapture.RawPacket       { return c.packets }
func (c *Core) Batches() <-chan gocapture.PacketBatch     { return c.batches }
func (c *Core) Leases() <-chan gocapture.PacketLease      { return c.leases }
func (c *Core) LeaseBatches() <-chan gocapture.LeaseBatch { return c.leaseBatches }
func (c *Core) Errors() <-chan error                      { return c.errors }
func (c *Core) Done() <-chan struct{}                     { return c.done }

func (c *Core) Publish(pkt gocapture.RawPacket) {
	c.received.Add(1)
	select {
	case c.packets <- pkt:
	default:
		c.bufferDropped.Add(1)
	}
}

func (c *Core) PublishBatch(batch gocapture.PacketBatch) {
	if c.batches != nil {
		select {
		case c.batches <- batch:
		default:
			c.batchDropped.Add(uint64(len(batch.Packets)))
		}
	}
	for _, pkt := range batch.Packets {
		c.Publish(pkt)
	}
}

func (c *Core) PublishLease(lease gocapture.PacketLease) {
	if lease == nil {
		return
	}
	safeCopy := lease.Packet().Clone()
	if c.leases != nil {
		select {
		case c.leases <- lease:
		default:
			c.leaseDropped.Add(1)
			lease.Release()
		}
	} else {
		lease.Release()
	}
	c.Publish(safeCopy)
}

func (c *Core) PublishLeaseBatch(batch gocapture.LeaseBatch) {
	safeCopies := make([]gocapture.RawPacket, 0, len(batch.Packets))
	for _, lease := range batch.Packets {
		if lease != nil {
			safeCopies = append(safeCopies, lease.Packet().Clone())
		}
	}
	if c.leaseBatches != nil {
		select {
		case c.leaseBatches <- batch:
		default:
			c.leaseDropped.Add(uint64(len(batch.Packets)))
			batch.Release()
		}
	} else {
		batch.Release()
	}
	if c.batches != nil {
		select {
		case c.batches <- gocapture.PacketBatch{Packets: safeCopies}:
		default:
			c.batchDropped.Add(uint64(len(safeCopies)))
		}
	}
	for _, pkt := range safeCopies {
		c.Publish(pkt)
	}
}

func (c *Core) PublishError(err error) {
	if err == nil {
		return
	}
	select {
	case c.errors <- err:
	default:
	}
}

func (c *Core) SetBackendDrops(kernel, iface uint64) {
	c.kernelDropped.Store(kernel)
	c.ifaceDropped.Store(iface)
}

func (c *Core) Stats() gocapture.CaptureStats {
	return gocapture.CaptureStats{
		Received:         c.received.Load(),
		BufferDropped:    c.bufferDropped.Load(),
		BatchDropped:     c.batchDropped.Load(),
		LeaseDropped:     c.leaseDropped.Load(),
		KernelDropped:    c.kernelDropped.Load(),
		InterfaceDropped: c.ifaceDropped.Load(),
	}
}

func (c *Core) Close() {
	c.closeOnce.Do(func() {
		if c.batches != nil {
			close(c.batches)
		}
		if c.leases != nil {
			close(c.leases)
		}
		if c.leaseBatches != nil {
			close(c.leaseBatches)
		}
		close(c.errors)
		close(c.packets)
		close(c.done)
	})
}
