#!/bin/zsh
# SPDX-License-Identifier: LGPL-3.0-or-later
# Simulation Phase 1d benchmark campaign (#841): CASA's sm against casa-rs.
#
#   tools/simulation/bench_campaign.sh [--smoke] [bench_campaign.py options]
#
# Set CASA_RS_CASA_PYTHON (or CASA_PY) to the CASA interpreter.
# BENCH_BIN selects the release observe_scenarios example. BENCH_OUT selects
# the campaign output. BENCH_NAS optionally copies summaries to that directory.
# --smoke runs bench_scenarios_smoke.json with 2 s rests into $BENCH_OUT/smoke.
setopt no_bg_nice
HERE=${0:A:h}
BENCH_TARGET_DIR=${CARGO_TARGET_DIR:-${HERE:h:h}/target}
CASA_PY=${CASA_PY:-${CASA_RS_CASA_PYTHON:-}}
: "${CASA_PY:?Set CASA_RS_CASA_PYTHON to the CASA interpreter}"
BENCH_BIN=${BENCH_BIN:-$BENCH_TARGET_DIR/release/examples/observe_scenarios}
BENCH_OUT=${BENCH_OUT:-$BENCH_TARGET_DIR/simulation-benchmarks}
CASES=$HERE/bench_scenarios.json
REST=60
OUT=$BENCH_OUT
if [[ $1 == --smoke ]]; then
  shift
  CASES=$HERE/bench_scenarios_smoke.json
  REST=2
  OUT=$BENCH_OUT/smoke
fi
for need in $CASA_PY $BENCH_BIN; do
  if [[ ! -x $need ]]; then
    print -u2 "missing: $need"
    exit 1
  fi
done
echo "nice $(ps -o nice= -p $$), host $(hostname), $(date)"
NAS_ARGS=()
[[ -n $BENCH_NAS ]] && NAS_ARGS=(--nas-dir $BENCH_NAS)
exec /usr/bin/python3 -u $HERE/bench_campaign.py --cases $CASES --out $OUT \
  --bin $BENCH_BIN --casa-python $CASA_PY --rest-s $REST $NAS_ARGS "$@"
