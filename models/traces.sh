#!/bin/sh
# Checks the simulation's runs as traces of each model (`truefit model
# <name> --trace`): seeds 1..N (default 10), and every seed kept in
# .truefit/seeds/, each run by the code as it is now, four checks at a time.
# A run a model does not allow is printed with the record it disallows and
# the one before.
set -eu
cd "$(dirname "$0")/.."
if [ "${1:-}" = --one ]; then
  if ! truefit model "$4" --trace "$2/$3.jsonl" > "$2/$3.$4.json"; then
    echo "traces: seed $3's run is not a behaviour of the model $4:" >&2
    cat "$2/$3.$4.json" >&2
    echo "rerun: target/debug/sim $3 > run.jsonl && truefit model $4 --trace run.jsonl" >&2
    exit 1
  fi
  exit 0
fi
cargo build -q -p factum-conformance --bin sim
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
kept=$(ls .truefit/seeds 2>/dev/null | sed -n 's/\.json$//p')
for seed in $(seq 1 "${1:-10}") $kept; do
  target/debug/sim "$seed" > "$dir/$seed.jsonl"
  echo "$dir $seed exactly-once"
  echo "$dir $seed tasks"
done > "$dir/checks"
xargs -P 4 -n 3 models/traces.sh --one < "$dir/checks"
echo "traces: $(seq 1 "${1:-10}" | wc -l | tr -d ' ') seeds and $(echo $kept | wc -w | tr -d ' ') kept, each allowed by both models"
