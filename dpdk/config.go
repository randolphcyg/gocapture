package dpdk

import (
	"fmt"
	"time"
)

// Config controls one DPDK RX queue stream.
type Config struct {
	// EALArgs are passed to rte_eal_init on the first DPDK source opened in the process.
	EALArgs []string
	// PortID identifies the DPDK ethdev port to poll.
	PortID uint16
	// QueueID identifies the single RX queue used when QueueIDs is empty.
	QueueID uint16
	// QueueIDs identifies all RX queues owned by this source.
	QueueIDs []uint16
	// RXQueues is the number of RX queues configured on the port.
	RXQueues uint16
	// RXDescriptors controls the descriptor ring size for each configured RX queue.
	RXDescriptors uint16
	// MemPoolName identifies the rte_mempool used by RX queues.
	MemPoolName string
	// MemPoolSize is the number of mbufs in the pool.
	MemPoolSize uint32
	// MemPoolCacheSize is the per-core mempool cache size.
	MemPoolCacheSize uint32
	// DataRoomSize is the packet buffer size in each mbuf.
	DataRoomSize uint16
	// BurstSize is the maximum packets fetched in one rte_eth_rx_burst call.
	BurstSize uint16
	// BufferSize is the flattened RawPacket channel size.
	BufferSize int
	// BatchBufferSize is the PacketBatch channel size.
	BatchBufferSize int
	// PollInterval is the sleep duration after an empty burst.
	PollInterval time.Duration
	// Promiscuous enables promiscuous mode on the port after start.
	Promiscuous bool
}

func (c Config) withDefaults() Config {
	if len(c.EALArgs) == 0 {
		c.EALArgs = []string{"gocapture"}
	}
	if c.RXQueues == 0 {
		var maxQueue uint16 = c.QueueID
		for _, q := range c.QueueIDs {
			if q > maxQueue {
				maxQueue = q
			}
		}
		c.RXQueues = maxQueue + 1
	}
	if c.RXDescriptors == 0 {
		c.RXDescriptors = 1024
	}
	if c.MemPoolName == "" {
		c.MemPoolName = "gocapture_dpdk_pool"
	}
	if c.MemPoolSize == 0 {
		c.MemPoolSize = 8191
	}
	if c.MemPoolCacheSize == 0 {
		c.MemPoolCacheSize = 250
	}
	if c.DataRoomSize == 0 {
		c.DataRoomSize = 2176
	}
	if c.BurstSize == 0 {
		c.BurstSize = 32
	}
	if c.BufferSize <= 0 {
		c.BufferSize = 4096
	}
	if c.BatchBufferSize <= 0 {
		c.BatchBufferSize = 128
	}
	return c
}

func (c Config) queueIDs() []uint16 {
	if len(c.QueueIDs) == 0 {
		return []uint16{c.QueueID}
	}
	out := make([]uint16, len(c.QueueIDs))
	copy(out, c.QueueIDs)
	return out
}

func (c Config) validatedQueueIDs() ([]uint16, error) {
	queues := c.queueIDs()
	seen := make(map[uint16]struct{}, len(queues))
	for _, q := range queues {
		if q >= c.RXQueues {
			return nil, fmt.Errorf("queue id %d is outside configured RXQueues %d", q, c.RXQueues)
		}
		if _, ok := seen[q]; ok {
			return nil, fmt.Errorf("duplicate queue id %d", q)
		}
		seen[q] = struct{}{}
	}
	return queues, nil
}
