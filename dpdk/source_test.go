package dpdk

import (
	"context"
	"errors"
	"testing"

	"github.com/randolphcyg/gocapture"
)

func TestConfigDefaults(t *testing.T) {
	cfg := (Config{QueueID: 2}).withDefaults()
	if cfg.RXQueues != 3 || cfg.BurstSize == 0 || cfg.BufferSize == 0 || cfg.BatchBufferSize == 0 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestValidatedQueueIDsRejectDuplicates(t *testing.T) {
	cfg := (Config{QueueIDs: []uint16{0, 0}, RXQueues: 1}).withDefaults()
	if _, err := cfg.validatedQueueIDs(); err == nil {
		t.Fatal("expected duplicate queue validation error")
	}
}

func TestOpenUnavailableWithoutDPDKBuild(t *testing.T) {
	_, err := NewSource(Config{}).Open(context.Background())
	if !errors.Is(err, gocapture.ErrBackendUnavailable) {
		t.Fatalf("expected ErrBackendUnavailable, got %v", err)
	}
}
