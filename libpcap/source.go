package libpcap

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/google/gopacket/pcap"
	"github.com/randolphcyg/gocapture"
	streamcore "github.com/randolphcyg/gocapture/internal/stream"
)

// Config controls one libpcap capture source.
type Config struct {
	Interface      string
	SnapshotLength int32
	Promiscuous    bool
	Timeout        time.Duration
	Filter         string
	BufferSize     int
}

// Source opens libpcap-backed packet streams.
type Source struct{ cfg Config }

type captureHandle interface {
	ReadPacketData() ([]byte, gopacket.CaptureInfo, error)
	Stats() (*pcap.Stats, error)
	LinkType() layers.LinkType
	Close()
}

// Stream is one live libpcap capture stream.
type Stream struct {
	core      *streamcore.Core
	handle    captureHandle
	closed    atomic.Bool
	closeOnce sync.Once
}

// NewSource returns a source with stable defaults suitable for live capture.
func NewSource(cfg Config) *Source {
	if cfg.SnapshotLength == 0 {
		cfg.SnapshotLength = 65535
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 100 * time.Millisecond
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = 1024
	}
	return &Source{cfg: cfg}
}

// Open starts one live capture stream. The stream closes when ctx is cancelled or Close is called.
func (s *Source) Open(ctx context.Context) (gocapture.PacketStream, error) {
	if s.cfg.Interface == "" {
		return nil, errors.New("interface is required")
	}
	handle, err := pcap.OpenLive(s.cfg.Interface, s.cfg.SnapshotLength, s.cfg.Promiscuous, s.cfg.Timeout)
	if err != nil {
		return nil, err
	}
	if s.cfg.Filter != "" {
		if err := handle.SetBPFFilter(s.cfg.Filter); err != nil {
			handle.Close()
			return nil, err
		}
	}
	return newStream(ctx, handle, s.cfg.Interface, s.cfg.BufferSize), nil
}

func newStream(ctx context.Context, handle captureHandle, interfaceName string, bufferSize int) *Stream {
	stream := &Stream{core: streamcore.New(bufferSize, 0), handle: handle}
	go stream.readLoop(ctx, interfaceName)
	go func() {
		select {
		case <-ctx.Done():
			_ = stream.Close()
		case <-stream.core.Done():
		}
	}()
	return stream
}

func (s *Stream) Packets() <-chan gocapture.RawPacket { return s.core.Packets() }
func (s *Stream) Errors() <-chan error                { return s.core.Errors() }

func (s *Stream) Stats() gocapture.CaptureStats {
	stats, err := s.handle.Stats()
	if err == nil && stats != nil {
		s.core.SetBackendDrops(uint64(stats.PacketsDropped), uint64(stats.PacketsIfDropped))
	}
	return s.core.Stats()
}

func (s *Stream) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.handle.Close()
	})
	<-s.core.Done()
	return nil
}

func (s *Stream) readLoop(ctx context.Context, interfaceName string) {
	defer s.core.Close()
	for !s.closed.Load() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		data, ci, err := s.handle.ReadPacketData()
		if err != nil {
			if err == pcap.NextErrorTimeoutExpired {
				continue
			}
			if s.closed.Load() || ctx.Err() != nil {
				return
			}
			s.core.PublishError(err)
			return
		}
		s.core.Publish(gocapture.RawPacket{
			Data:           append([]byte(nil), data...),
			Timestamp:      ci.Timestamp,
			CaptureLength:  ci.CaptureLength,
			OriginalLength: ci.Length,
			LinkType:       gocapture.LinkType(s.handle.LinkType()),
			Interface:      interfaceName,
		})
	}
}
