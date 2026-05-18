//go:build linux && dpdk

package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/randolphcyg/gocapture/dpdk"
)

func main() {
	portID := flag.Uint("port", 0, "DPDK port id to poll")
	queues := flag.String("queues", "0", "comma-separated RX queue ids")
	duration := flag.Duration("duration", 0, "optional capture duration; 0 only lists ports")
	promisc := flag.Bool("promisc", true, "enable promiscuous mode")
	flag.Parse()

	ealArgs := append([]string{"gocapture-dpdk-smoke"}, flag.Args()...)
	ctx := context.Background()
	ports, err := dpdk.Ports(ctx, ealArgs...)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("ports: %+v\n", ports)
	if *duration <= 0 {
		return
	}

	queueIDs, err := parseQueues(*queues)
	if err != nil {
		fatal(err)
	}
	captureCtx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()
	stream, err := dpdk.NewSource(dpdk.Config{
		EALArgs:     ealArgs,
		PortID:      uint16(*portID),
		QueueIDs:    queueIDs,
		Promiscuous: *promisc,
	}).Open(captureCtx)
	if err != nil {
		fatal(err)
	}
	defer stream.Close()

	for {
		select {
		case <-captureCtx.Done():
			fmt.Printf("stats: %+v\n", stream.Stats())
			return
		case pkt, ok := <-stream.Packets():
			if !ok {
				fmt.Printf("stats: %+v\n", stream.Stats())
				return
			}
			fmt.Printf("packet queue=%d bytes=%d\n", pkt.Queue, len(pkt.Data))
		case err := <-stream.Errors():
			if err != nil {
				fatal(err)
			}
		}
	}
}

func parseQueues(raw string) ([]uint16, error) {
	parts := strings.Split(raw, ",")
	out := make([]uint16, 0, len(parts))
	for _, part := range parts {
		v, err := strconv.ParseUint(strings.TrimSpace(part), 10, 16)
		if err != nil {
			return nil, fmt.Errorf("invalid queue id %q: %w", part, err)
		}
		out = append(out, uint16(v))
	}
	return out, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
