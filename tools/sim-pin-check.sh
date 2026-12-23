#!/bin/bash
# Does a pinned sim seed prove its guard? With the guard in, the seed must pass;
# with the guard out, the run itself must fail. A seed that stays green without
# the guard, or that only stops reaching the path, pins nothing. Run from the
# repository root:
#
#   tools/sim-pin-check.sh GUARD_OUT.patch PINS [OUT_DIR]
#
# GUARD_OUT.patch takes the one guard out (`git diff` format). It is applied to
# this tree for the second build and taken back when the script ends.
# PINS has one pin a line: LABEL SEED [AUTHORITY_SIM_...=VALUE ...]; `#` starts
# a comment. The slow lease reads of the `lr` arm are
# AUTHORITY_SIM_LEASE_READS=0:0:800:1000. TIMEOUT (default 600 s) bounds a seed,
# BUILD_TIMEOUT (default 3600 s) a build. Exit 0 when every pin proves the
# guard, 1 when one does not, 2 when the check could not run.
set -u -o pipefail
[ $# -ge 2 ] || { sed -n '2,16p' "$0" >&2; exit 2; }
PATCH=$(realpath "$1") PINS=$(realpath "$2") OUT=$(realpath -m "${3:-$(mktemp -d)}")
TIMEOUT=${TIMEOUT:-600} BUILD_TIMEOUT=${BUILD_TIMEOUT:-3600}
mkdir -p "$OUT"
[ -r "$PATCH" ] && [ -r "$PINS" ] || { echo "cannot read the patch or the pins" >&2; exit 2; }

die() { echo "$*" >&2; exit 2; }
git apply --check "$PATCH" 2> "$OUT/patch.log" || die "the patch does not apply, see $OUT/patch.log"
build() { # build NAME: the sim test binary of this tree as $OUT/sim-NAME
  local bin
  timeout "$BUILD_TIMEOUT" cargo test --release -p constellation-authority --test sim --no-run \
    --message-format=json > "$OUT/build-$1.json" 2> "$OUT/build-$1.log" || die "build failed, see $OUT/build-$1.log"
  bin=$(sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' "$OUT/build-$1.json" | tail -1)
  cp "$bin" "$OUT/sim-$1" || die "no sim test binary, see $OUT/build-$1.json"
}
build in
trap 'git apply -R "$PATCH" 2>> "$OUT/patch.log" || echo "the guard is still OUT of this tree" >&2' EXIT
git apply "$PATCH" 2>> "$OUT/patch.log" || die "the patch does not apply, see $OUT/patch.log"
build out
cmp -s "$OUT/sim-in" "$OUT/sim-out" && die "the patch changed nothing in the binary"

run() { # run NAME LABEL SEED [ENV...]: prints green, red or broken
  local name=$1 label=$2 seed=$3 log rc
  shift 3
  log=$OUT/$name-$label-$seed.log
  (cd crates/authority && env "$@" AUTHORITY_SIM_CONFIG="$label" \
    AUTHORITY_SIM_START="$seed" AUTHORITY_SIM_SEEDS=1 AUTHORITY_SIM_THREADS=1 timeout "$TIMEOUT" \
    "$OUT/sim-$name" --ignored --exact sweep_config --nocapture) > "$log" 2>&1 < /dev/null
  rc=$?
  if [ $rc -eq 0 ] && grep -aq '^test result: ok. 1 passed' "$log"; then echo green
  elif [ $rc -eq 101 ] && grep -aq '^SWEEP-FAIL ' "$log"; then echo red
  else echo broken; fi
}
rc=0
while read -r label seed env; do
  # shellcheck disable=SC2086 # $env is split on purpose: one word a variable
  in=$(run in "$label" "$seed" $env) out=$(run out "$label" "$seed" $env)
  case $in-$out in
    green-red) verdict="proves the guard" ;;
    *broken*) verdict="DID NOT RUN, see $OUT"; rc=2 ;;
    green-green) verdict="PINS NOTHING"; [ $rc -eq 2 ] || rc=1 ;;
    *) verdict="FAILS WITH THE GUARD IN"; [ $rc -eq 2 ] || rc=1 ;;
  esac
  echo "$label $seed${env:+ $env}: guard in $in, guard out $out: $verdict"
done < <(sed 's/#.*//' "$PINS" | grep -v '^[[:space:]]*$')
exit $rc
