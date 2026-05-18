#!/usr/bin/env bash
set -euo pipefail

HUGEPAGES="${HUGEPAGES:-1024}"
HUGEPAGE_SIZE_KB="${HUGEPAGE_SIZE_KB:-2048}"
HUGEPAGE_MOUNT="${HUGEPAGE_MOUNT:-/mnt/huge}"
BIND_DRIVER="${BIND_DRIVER:-vfio-pci}"
DEVICES="${DEVICES:-}"
DRY_RUN="${DRY_RUN:-0}"

usage() {
  cat <<USAGE
Usage: sudo ./scripts/dpdk_bringup.sh [--devices PCI1,PCI2] [--dry-run]

Environment overrides:
  HUGEPAGES=1024          Number of hugepages to reserve
  HUGEPAGE_SIZE_KB=2048   Hugepage size in KB
  HUGEPAGE_MOUNT=/mnt/huge
  BIND_DRIVER=vfio-pci
USAGE
}

run() {
  if [[ "$DRY_RUN" == "1" ]]; then
    printf '+ %q' "$@"
    printf '\n'
  else
    "$@"
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --devices)
      DEVICES="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ "$EUID" -ne 0 && "$DRY_RUN" != "1" ]]; then
  echo "run as root or use --dry-run" >&2
  exit 1
fi

if ! command -v dpdk-devbind.py >/dev/null 2>&1; then
  echo "dpdk-devbind.py is required in PATH" >&2
  exit 1
fi

if [[ ! -d "/sys/kernel/mm/hugepages/hugepages-${HUGEPAGE_SIZE_KB}kB" ]]; then
  echo "hugepage size ${HUGEPAGE_SIZE_KB}kB is not available on this host" >&2
  exit 1
fi

run modprobe "$BIND_DRIVER"
run mkdir -p "$HUGEPAGE_MOUNT"
if ! mountpoint -q "$HUGEPAGE_MOUNT"; then
  run mount -t hugetlbfs nodev "$HUGEPAGE_MOUNT"
fi
run sh -c "echo '$HUGEPAGES' > '/sys/kernel/mm/hugepages/hugepages-${HUGEPAGE_SIZE_KB}kB/nr_hugepages'"

if [[ -n "$DEVICES" ]]; then
  IFS=',' read -r -a device_array <<< "$DEVICES"
  run dpdk-devbind.py --bind="$BIND_DRIVER" "${device_array[@]}"
fi

echo ""
echo "DPDK bring-up summary"
echo "  hugepages:      $HUGEPAGES x ${HUGEPAGE_SIZE_KB}kB"
echo "  hugepage mount: $HUGEPAGE_MOUNT"
echo "  driver:         $BIND_DRIVER"
if [[ -n "$DEVICES" ]]; then
  echo "  devices:        $DEVICES"
fi
echo ""
if [[ "$DRY_RUN" == "1" ]]; then
  echo "dry-run only; no host changes were made"
else
  dpdk-devbind.py --status
fi
