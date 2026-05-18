// Package dpdk implements the Linux DPDK backend when built with `-tags dpdk`.
//
// The default build exposes the same API but returns ErrBackendUnavailable so the
// parent module remains usable on machines without a DPDK toolchain. One Source
// owns one port and can poll one or more RX queues concurrently.
package dpdk
