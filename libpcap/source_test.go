package libpcap

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/google/gopacket/pcap"
	"github.com/randolphcyg/gocapture"
)

type fakeResult struct {
	data []byte
	ci   gopacket.CaptureInfo
	err  error
}

type fakeHandle struct {
	results   chan fakeResult
	closed    chan struct{}
	closeOnce sync.Once
	stats     *pcap.Stats
}

func newFakeHandle(buffer int) *fakeHandle {
	return &fakeHandle{
		results: make(chan fakeResult, buffer),
		closed:  make(chan struct{}),
		stats:   &pcap.Stats{},
	}
}

func (h *fakeHandle) ReadPacketData() ([]byte, gopacket.CaptureInfo, error) {
	select {
	case <-h.closed:
		return nil, gopacket.CaptureInfo{}, io.EOF
	case result := <-h.results:
		return result.data, result.ci, result.err
	}
}

func (h *fakeHandle) Stats() (*pcap.Stats, error) { return h.stats, nil }
func (h *fakeHandle) LinkType() layers.LinkType   { return layers.LinkTypeEthernet }
func (h *fakeHandle) Close() {
	h.closeOnce.Do(func() { close(h.closed) })
}

func TestStreamReadsPacketAndCloses(t *testing.T) {
	handle := newFakeHandle(1)
	handle.results <- fakeResult{
		data: []byte{1, 2, 3},
		ci:   gopacket.CaptureInfo{CaptureLength: 3, Length: 3, Timestamp: time.Unix(1, 2)},
	}

	stream := newStream(context.Background(), handle, "eth0", 1)
	pkt := <-stream.Packets()
	if string(pkt.Data) != string([]byte{1, 2, 3}) || pkt.Interface != "eth0" {
		t.Fatalf("unexpected packet: %+v", pkt)
	}
	if _, ok := any(stream).(gocapture.LeasePacketStream); ok {
		t.Fatal("libpcap stream should keep the safe-copy contract only")
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-stream.Packets(); ok {
		t.Fatal("expected packets channel to close")
	}
	if _, ok := <-stream.Errors(); ok {
		t.Fatal("expected errors channel to close")
	}
}

func TestStreamCloseIsIdempotent(t *testing.T) {
	stream := newStream(context.Background(), newFakeHandle(0), "eth0", 1)
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStreamStopsWhenContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stream := newStream(ctx, newFakeHandle(0), "eth0", 1)
	cancel()
	select {
	case <-stream.core.Done():
	case <-time.After(time.Second):
		t.Fatal("stream did not stop after context cancellation")
	}
}

func TestStreamCountsBufferDrops(t *testing.T) {
	handle := newFakeHandle(2)
	packet := fakeResult{data: []byte{1}, ci: gopacket.CaptureInfo{CaptureLength: 1, Length: 1}}
	handle.results <- packet
	handle.results <- packet

	stream := newStream(context.Background(), handle, "eth0", 1)
	waitFor(t, time.Second, func() bool { return stream.Stats().Received == 2 })
	stats := stream.Stats()
	if stats.BufferDropped != 1 {
		t.Fatalf("expected one buffered drop, got %+v", stats)
	}
	_ = stream.Close()
}

func TestStreamPublishesAsyncErrors(t *testing.T) {
	boom := errors.New("boom")
	handle := newFakeHandle(1)
	handle.results <- fakeResult{err: boom}
	stream := newStream(context.Background(), handle, "eth0", 1)

	select {
	case err := <-stream.Errors():
		if !errors.Is(err, boom) {
			t.Fatalf("expected boom, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected async error")
	}
	<-stream.core.Done()
}

func TestStreamMapsBackendStats(t *testing.T) {
	handle := newFakeHandle(0)
	handle.stats = &pcap.Stats{PacketsDropped: 2, PacketsIfDropped: 3}
	stream := newStream(context.Background(), handle, "eth0", 1)
	stats := stream.Stats()
	if stats.KernelDropped != 2 || stats.InterfaceDropped != 3 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	_ = stream.Close()
}

func TestLiveSmoke(t *testing.T) {
	iface := os.Getenv("GOCAPTURE_TEST_INTERFACE")
	if iface == "" {
		t.Skip("set GOCAPTURE_TEST_INTERFACE to run live smoke test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := NewSource(Config{Interface: iface, Timeout: 100 * time.Millisecond}).Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	select {
	case pkt, ok := <-stream.Packets():
		if ok && pkt.Interface != iface {
			t.Fatalf("unexpected interface: %+v", pkt)
		}
	case <-ctx.Done():
		// No traffic is acceptable for a smoke test; opening the source is the main assertion.
	}
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
