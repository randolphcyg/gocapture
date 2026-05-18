//go:build linux && dpdk

package dpdk

/*
#cgo pkg-config: libdpdk
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_errno.h>

static int gocapture_dpdk_eal_init(int argc, char **argv) {
    return rte_eal_init(argc, argv);
}

static uint16_t gocapture_dpdk_port_count(void) {
    return rte_eth_dev_count_avail();
}

static int gocapture_dpdk_port_name(uint16_t port_id, char *name, size_t len) {
    return rte_eth_dev_get_name_by_port(port_id, name);
}

static struct rte_mempool *gocapture_dpdk_pool_get_or_create(const char *name, unsigned n,
                                                               unsigned cache_size,
                                                               unsigned data_room_size) {
    struct rte_mempool *pool = rte_mempool_lookup(name);
    if (pool != NULL) return pool;
    return rte_pktmbuf_pool_create(name, n, cache_size, 0, data_room_size, rte_socket_id());
}

static int gocapture_dpdk_port_open(uint16_t port_id, uint16_t rx_queues,
                                    uint16_t rx_desc, struct rte_mempool *pool,
                                    int promisc) {
    struct rte_eth_conf conf = {0};
    int ret = rte_eth_dev_configure(port_id, rx_queues, 0, &conf);
    if (ret < 0) return ret;

    uint16_t tx_desc = 0;
    ret = rte_eth_dev_adjust_nb_rx_tx_desc(port_id, &rx_desc, &tx_desc);
    if (ret < 0) return ret;

    for (uint16_t q = 0; q < rx_queues; q++) {
        ret = rte_eth_rx_queue_setup(port_id, q, rx_desc,
                                     rte_eth_dev_socket_id(port_id), NULL, pool);
        if (ret < 0) return ret;
    }

    ret = rte_eth_dev_start(port_id);
    if (ret < 0) return ret;
    if (promisc) rte_eth_promiscuous_enable(port_id);
    return 0;
}

static uint16_t gocapture_dpdk_rx_burst(uint16_t port_id, uint16_t queue_id,
                                        struct rte_mbuf **bufs, uint16_t count) {
    return rte_eth_rx_burst(port_id, queue_id, bufs, count);
}

static uint32_t gocapture_dpdk_pkt_len(struct rte_mbuf *m) {
    return rte_pktmbuf_pkt_len(m);
}

static uint16_t gocapture_dpdk_nb_segs(struct rte_mbuf *m) {
    return m->nb_segs;
}

static uint8_t *gocapture_dpdk_pkt_data(struct rte_mbuf *m) {
    return rte_pktmbuf_mtod(m, uint8_t *);
}

static int gocapture_dpdk_copy_packet(struct rte_mbuf *m, uint8_t *dst, uint32_t cap) {
    uint32_t len = rte_pktmbuf_pkt_len(m);
    if (len > cap) return -1;
    const void *src = rte_pktmbuf_read(m, 0, len, dst);
    if (src == NULL) return -1;
    if (src != dst) memcpy(dst, src, len);
    return (int)len;
}

static void gocapture_dpdk_free_mbuf(struct rte_mbuf *m) {
    rte_pktmbuf_free(m);
}

static int gocapture_dpdk_stats(uint16_t port_id, struct rte_eth_stats *stats) {
    return rte_eth_stats_get(port_id, stats);
}

static void gocapture_dpdk_port_close(uint16_t port_id) {
    rte_eth_dev_stop(port_id);
    rte_eth_dev_close(port_id);
}
*/
import "C"

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/randolphcyg/gocapture"
	streamcore "github.com/randolphcyg/gocapture/internal/stream"
)

// Port describes one DPDK-visible Ethernet device.
type Port struct {
	ID   uint16 `json:"id"`
	Name string `json:"name,omitempty"`
}

// Source opens DPDK-backed packet streams.
type Source struct{ cfg Config }

// Stream is one DPDK RX queue polling stream.
type Stream struct {
	core      *streamcore.Core
	cfg       Config
	queues    []uint16
	pool      *C.struct_rte_mempool
	closed    atomic.Bool
	closeOnce sync.Once
	wg        sync.WaitGroup
}

var (
	ealOnce     sync.Once
	ealErr      error
	ealArgsUsed []string
)

func NewSource(cfg Config) *Source { return &Source{cfg: cfg.withDefaults()} }

func (s *Source) Open(ctx context.Context) (gocapture.PacketStream, error) {
	queues, err := s.cfg.validatedQueueIDs()
	if err != nil {
		return nil, err
	}
	if err := ensureEAL(s.cfg.EALArgs); err != nil {
		return nil, err
	}
	if C.rte_eth_dev_is_valid_port(C.uint16_t(s.cfg.PortID)) == 0 {
		return nil, fmt.Errorf("invalid DPDK port id %d", s.cfg.PortID)
	}
	poolName := C.CString(s.cfg.MemPoolName)
	defer C.free(unsafe.Pointer(poolName))
	pool := C.gocapture_dpdk_pool_get_or_create(poolName, C.uint(s.cfg.MemPoolSize),
		C.uint(s.cfg.MemPoolCacheSize), C.uint(s.cfg.DataRoomSize))
	if pool == nil {
		return nil, errors.New("failed to create DPDK mempool")
	}
	ret := C.gocapture_dpdk_port_open(C.uint16_t(s.cfg.PortID), C.uint16_t(s.cfg.RXQueues),
		C.uint16_t(s.cfg.RXDescriptors), pool, boolToInt(s.cfg.Promiscuous))
	if ret < 0 {
		return nil, fmt.Errorf("failed to configure DPDK port %d: %d", s.cfg.PortID, int(ret))
	}
	stream := &Stream{
		core:   streamcore.NewWithLeases(s.cfg.BufferSize, s.cfg.BatchBufferSize, 0, s.cfg.BatchBufferSize),
		cfg:    s.cfg,
		queues: queues,
		pool:   pool,
	}
	for _, queueID := range stream.queues {
		stream.wg.Add(1)
		go stream.readLoop(ctx, queueID)
	}
	go func() {
		stream.wg.Wait()
		stream.core.Close()
	}()
	go func() {
		select {
		case <-ctx.Done():
			_ = stream.Close()
		case <-stream.core.Done():
		}
	}()
	return stream, nil
}

func Ports(ctx context.Context, ealArgs ...string) ([]Port, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	cfg := Config{EALArgs: ealArgs}.withDefaults()
	if err := ensureEAL(cfg.EALArgs); err != nil {
		return nil, err
	}
	count := int(C.gocapture_dpdk_port_count())
	ports := make([]Port, 0, count)
	for i := 0; i < count; i++ {
		buf := make([]byte, 128)
		if C.gocapture_dpdk_port_name(C.uint16_t(i), (*C.char)(unsafe.Pointer(&buf[0])), C.size_t(len(buf))) == 0 {
			ports = append(ports, Port{ID: uint16(i), Name: C.GoString((*C.char)(unsafe.Pointer(&buf[0])))})
		} else {
			ports = append(ports, Port{ID: uint16(i)})
		}
	}
	return ports, nil
}

func (s *Stream) Packets() <-chan gocapture.RawPacket   { return s.core.Packets() }
func (s *Stream) Batches() <-chan gocapture.PacketBatch { return s.core.Batches() }
func (s *Stream) LeaseBatches() <-chan gocapture.LeaseBatch {
	return s.core.LeaseBatches()
}
func (s *Stream) Errors() <-chan error { return s.core.Errors() }
func (s *Stream) Stats() gocapture.CaptureStats {
	var stats C.struct_rte_eth_stats
	if C.gocapture_dpdk_stats(C.uint16_t(s.cfg.PortID), &stats) == 0 {
		s.core.SetBackendDrops(0, uint64(stats.imissed)+uint64(stats.ierrors))
	}
	return s.core.Stats()
}
func (s *Stream) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		C.gocapture_dpdk_port_close(C.uint16_t(s.cfg.PortID))
	})
	<-s.core.Done()
	return nil
}

func (s *Stream) readLoop(ctx context.Context, queueID uint16) {
	defer s.wg.Done()
	burst := make([]*C.struct_rte_mbuf, int(s.cfg.BurstSize))
	for !s.closed.Load() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		n := int(C.gocapture_dpdk_rx_burst(C.uint16_t(s.cfg.PortID), C.uint16_t(queueID),
			(**C.struct_rte_mbuf)(unsafe.Pointer(&burst[0])), C.uint16_t(s.cfg.BurstSize)))
		if n == 0 {
			if s.cfg.PollInterval > 0 {
				time.Sleep(s.cfg.PollInterval)
			}
			continue
		}
		leases := make([]gocapture.PacketLease, 0, n)
		now := time.Now()
		for i := 0; i < n; i++ {
			mbuf := burst[i]
			length := int(C.gocapture_dpdk_pkt_len(mbuf))
			packet := gocapture.RawPacket{
				Timestamp:      now,
				CaptureLength:  length,
				OriginalLength: length,
				LinkType:       gocapture.LinkTypeEthernet,
				Interface:      fmt.Sprintf("dpdk:%d", s.cfg.PortID),
				Queue:          queueID,
			}
			if length > 0 && C.gocapture_dpdk_nb_segs(mbuf) == 1 {
				packet.Data = unsafe.Slice((*byte)(unsafe.Pointer(C.gocapture_dpdk_pkt_data(mbuf))), length)
				mbufForRelease := mbuf
				leases = append(leases, gocapture.NewLease(packet, func() {
					C.gocapture_dpdk_free_mbuf(mbufForRelease)
				}))
				continue
			}
			data := make([]byte, length)
			if length == 0 || C.gocapture_dpdk_copy_packet(mbuf, (*C.uint8_t)(unsafe.Pointer(&data[0])), C.uint32_t(length)) >= 0 {
				packet.Data = data
				leases = append(leases, gocapture.NewLease(packet, nil))
			}
			C.gocapture_dpdk_free_mbuf(mbuf)
		}
		if len(leases) > 0 {
			s.core.PublishLeaseBatch(gocapture.LeaseBatch{Packets: leases})
		}
	}
}

func ensureEAL(args []string) error {
	ealOnce.Do(func() {
		ealArgsUsed = append([]string(nil), args...)
		cargs := make([]*C.char, len(args))
		for i, arg := range args {
			cargs[i] = C.CString(arg)
		}
		defer func() {
			for _, arg := range cargs {
				C.free(unsafe.Pointer(arg))
			}
		}()
		ret := C.gocapture_dpdk_eal_init(C.int(len(cargs)), (**C.char)(unsafe.Pointer(&cargs[0])))
		if ret < 0 {
			ealErr = fmt.Errorf("rte_eal_init failed: %d", int(ret))
		}
	})
	if ealErr != nil {
		return ealErr
	}
	if !equalStrings(ealArgsUsed, args) {
		return errors.New("DPDK EAL is already initialized with different arguments")
	}
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func boolToInt(v bool) C.int {
	if v {
		return 1
	}
	return 0
}
