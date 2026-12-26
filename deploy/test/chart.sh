#!/usr/bin/env bash
# Checks the chart without a cluster: that it is valid, and that mistakes are reported.
#
#   deploy/test/chart.sh [path to a taskhive program, to check the configuration with]
set -euo pipefail
cd "$(dirname "$0")/../helm/taskhive"
program=${1:-}

for values in ci/*.yaml; do
  helm lint --strict --quiet . --values "$values"
  rendered=$(helm template test . --values "$values")
  for kind in StatefulSet ConfigMap Service PodDisruptionBudget; do
    grep -q "^kind: $kind$" <<<"$rendered" || { echo "$values: no $kind" >&2; exit 1; }
  done
  # Everything in the configuration has to be something that the program knows.
  if [ -n "$program" ]; then
    helm template test . --values "$values" --show-only templates/configmap.yaml |
      sed -n '/taskhive.yml: |/,$p' | sed '1d;s/^    //' >"${TMPDIR:-/tmp}/taskhive-chart-$$.yml"
    "$program" --config "${TMPDIR:-/tmp}/taskhive-chart-$$.yml" --version
    rm "${TMPDIR:-/tmp}/taskhive-chart-$$.yml"
  fi
done

# fails MESSAGE OPTION...
fails() {
  local message=$1 output
  shift
  if output=$(helm template test . --values ci/minimal-values.yaml "$@" 2>&1); then
    echo "This should have failed: $*" >&2
    exit 1
  fi
  grep -q -- "$message" <<<"$output" || { echo "Expected \"$message\" for $*, but got: $output" >&2; exit 1; }
}
fails "image.repository is required" --set image.repository=
fails "store.uri is required" --set store.uri=
fails "Nobody could connect" --set acl.existingSecret=
fails "config.port can't be set" --set config.port=1
fails "backup.uri is required" --set backup.enabled=true
fails "tls.existingSecret is required" --set tls.enabled=true
fails "replicaCont" --set replicaCont=5
fails "store" --set store.uri=file:///data
echo "The chart is fine"
