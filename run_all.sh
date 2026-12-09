#!/bin/bash
# Full benchmark: for each scale factor, generate data, run its plan, then delete the data (disk is limited).
cd "$(dirname "$0")"
PY="$1"
for SF in 0.5 1 2; do
  if [ ! -f "done_sf$SF" ]; then
    [ -d "data/sf$SF/parquet" ] || "$PY" make_data.py $SF || exit 1
    "$PY" bench.py plan_sf$SF.json && touch "done_sf$SF" && rm -rf "data/sf$SF"
  fi
done
echo ALL DONE
