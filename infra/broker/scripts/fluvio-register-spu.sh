#!/usr/bin/env bash
# Register SPU 5001 with the local Fluvio SC (requires fluvio CLI on PATH).
set -euo pipefail

# Pinned so the install never resolves "latest"; keep in step with the
# infinyon/fluvio image tag in docker-compose.fluvio.yml.
FLUVIO_VERSION="${FLUVIO_VERSION:-0.18.1}"

# Download the pinned CLI straight from its GitHub release. The fvm installer
# also needs hub.infinyon.cloud, which some runners cannot reach.
ensure_fluvio_cli() {
  if command -v fluvio >/dev/null 2>&1; then
    return 0
  fi
  local target
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) target=x86_64-unknown-linux-musl ;;
    Linux-aarch64 | Linux-arm64) target=aarch64-unknown-linux-musl ;;
    Darwin-x86_64) target=x86_64-apple-darwin ;;
    Darwin-arm64) target=aarch64-apple-darwin ;;
    *)
      echo "No Fluvio CLI release for $(uname -s)-$(uname -m)" >&2
      return 1
      ;;
  esac
  local url="https://github.com/fluvio-community/fluvio/releases/download/v${FLUVIO_VERSION}/fluvio-${target}.zip"
  local bin_dir="${HOME}/.fluvio/bin"
  local tmp
  tmp="$(mktemp -d)"
  echo "Installing Fluvio CLI ${FLUVIO_VERSION} (${target})..."
  # GitHub downloads flake under Actions rate limits; retry a few times.
  local attempt
  for attempt in 1 2 3 4 5; do
    if curl -fsSL -o "${tmp}/fluvio.zip" "${url}" \
      && unzip -qo "${tmp}/fluvio.zip" -d "${tmp}" \
      && mkdir -p "${bin_dir}" \
      && install -m 0755 "${tmp}/fluvio" "${bin_dir}/fluvio"; then
      rm -rf "${tmp}"
      export PATH="${bin_dir}:${PATH}"
      return 0
    fi
    echo "Fluvio CLI install attempt ${attempt} failed; retrying..." >&2
    sleep $((attempt * 3))
  done
  rm -rf "${tmp}"
  echo "Fluvio CLI install failed after retries" >&2
  return 1
}

register_spu() {
  ensure_fluvio_cli
  fluvio profile add docker 127.0.0.1:9103 docker 2>/dev/null || fluvio profile delete docker 2>/dev/null || true
  fluvio profile add docker 127.0.0.1:9103 docker
  fluvio cluster spu register --id 5001 -p 127.0.0.1:9110 --private-server 127.0.0.1:9111 \
    || fluvio cluster spu list | grep -q 5001
}

register_spu
