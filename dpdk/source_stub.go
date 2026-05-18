//go:build !linux || !dpdk

package dpdk

import (
	"context"
	"fmt"

	"github.com/randolphcyg/gocapture"
)

// Port describes one DPDK-visible Ethernet device.
type Port struct {
	ID   uint16 `json:"id"`
	Name string `json:"name,omitempty"`
}

// Source opens DPDK-backed packet streams when built with `-tags dpdk` on Linux.
type Source struct{ cfg Config }

func NewSource(cfg Config) *Source { return &Source{cfg: cfg.withDefaults()} }

func (s *Source) Open(ctx context.Context) (gocapture.PacketStream, error) {
	_ = ctx
	return nil, fmt.Errorf("%w: rebuild on Linux with -tags dpdk and libdpdk installed", gocapture.ErrBackendUnavailable)
}

func Ports(ctx context.Context, ealArgs ...string) ([]Port, error) {
	_ = ctx
	_ = ealArgs
	return nil, fmt.Errorf("%w: rebuild on Linux with -tags dpdk and libdpdk installed", gocapture.ErrBackendUnavailable)
}
