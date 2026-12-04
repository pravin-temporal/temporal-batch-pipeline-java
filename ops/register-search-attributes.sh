#!/usr/bin/env bash
# Register the pipeline's custom search attributes.
#
# Usage:
#   ops/register-search-attributes.sh            # local dev server
#   ops/register-search-attributes.sh cloud      # Temporal Cloud (Temporal CLI Cloud extension)
# Both modes use the temporal CLI and are safe to rerun.
#
# Env:
#   local: LOCAL_TEMPORAL_ADDRESS (default 127.0.0.1:7233), LOCAL_TEMPORAL_NAMESPACE (default "default").
#          TEMPORAL_* env vars are deliberately ignored so exported Cloud credentials are never used.
#   cloud: TEMPORAL_NAMESPACE (<ns>.<accountId>), plus TEMPORAL_API_KEY or a prior `temporal cloud login`.
#          The key's user or service account needs namespace-admin rights.
#
# Keep this list in sync with BatchSearchAttributes.java (a unit test checks it).
set -euo pipefail

SEARCH_ATTRIBUTES=(
  "BatchBusinessDate=Keyword"
  "BatchStage=Keyword"
  "BatchSlaStatus=Keyword"
  "PartitionUnitsFailed=Int"
)

MODE="${1:-local}"

# temporal CLI against the dev server only: strip any exported Cloud settings.
local_temporal() {
  env -u TEMPORAL_ADDRESS -u TEMPORAL_NAMESPACE -u TEMPORAL_API_KEY -u TEMPORAL_PROFILE \
      -u TEMPORAL_TLS -u TEMPORAL_TLS_CERT -u TEMPORAL_TLS_KEY \
    temporal "$@" --address "${LOCAL_TEMPORAL_ADDRESS:-127.0.0.1:7233}" \
                  --namespace "${LOCAL_TEMPORAL_NAMESPACE:-default}"
}

register_local() {
  command -v temporal >/dev/null || { echo "temporal CLI not found (brew install temporal)" >&2; exit 1; }
  echo "Registering on dev server ${LOCAL_TEMPORAL_ADDRESS:-127.0.0.1:7233}, namespace ${LOCAL_TEMPORAL_NAMESPACE:-default}"
  local existing
  existing="$(local_temporal operator search-attribute list)"
  for sa in "${SEARCH_ATTRIBUTES[@]}"; do
    local name="${sa%%=*}" type="${sa##*=}" current
    current="$(awk -v n="$name" '$1 == n { print $2 }' <<<"$existing")"
    if [[ -z "$current" ]]; then
      local_temporal operator search-attribute create --name "$name" --type "$type" >/dev/null
      echo "created  $name ($type)"
    elif [[ "$current" == "$type" ]]; then
      echo "exists   $name ($type)"
    else
      echo "ERROR    $name exists as $current, expected $type. Recreate the namespace (or restart the dev server)." >&2
      exit 1
    fi
  done
}

# Cloud rejects `temporal operator search-attribute` (a self-hosted API); the CLI's Cloud
# extension goes through the Cloud Ops API instead. To be verified end-to-end in P4.
register_cloud() {
  local namespace="${TEMPORAL_NAMESPACE:-}"
  [[ "$namespace" == *.* ]] || { echo "TEMPORAL_NAMESPACE must be <ns>.<accountId> for cloud" >&2; exit 1; }
  command -v temporal-cloud >/dev/null || {   # CLI extensions are temporal-<name> binaries on PATH
    echo "Temporal CLI Cloud extension not found." >&2
    echo "Install it (https://docs.temporal.io/cli/setup-cli#install-the-temporal-cloud-extension)," >&2
    echo "or add these in the Cloud UI (Namespace > Custom Search Attributes):" >&2
    printf '  %s\n' "${SEARCH_ATTRIBUTES[@]}" >&2
    exit 1
  }
  echo "Registering on Temporal Cloud namespace $namespace"
  for sa in "${SEARCH_ATTRIBUTES[@]}"; do
    local name="${sa%%=*}" type="${sa##*=}"
    temporal cloud namespace search-attribute create --namespace "$namespace" \
      --name "$name" --type "$type" --idempotent >/dev/null
    echo "ok       $name ($type)"
  done
}

case "$MODE" in
  local) register_local ;;
  cloud) register_cloud ;;
  *) echo "usage: $0 [local|cloud]" >&2; exit 2 ;;
esac
