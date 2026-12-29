#!/usr/bin/env bash
# Run every coverage-guided parser fuzz target on the prepared rvoip sources:
# rvoip's own (crates/sip/fuzz, crates/media/fuzz) and Connect's additions
# (fuzz/rvoip). Linux, nightly toolchain and cargo-fuzz required.
#
#   scripts/fuzz-parsers.sh [seconds per target, default 60] [target ...]
#
# Corpora and crashes are kept under .local/fuzz/<target>/ (not in the
# repository). Exit status is non-zero when any target crashed; each crash is
# a small file that replays with:
#   cargo +nightly fuzz run --fuzz-dir <dir> <target> <crash file>
set -u
root="$(cd "$(dirname "$0")/.." && pwd)"
seconds="${1:-60}"
shift || true
only=("$@")
[ -d "$root/.deps/rvoip" ] || { echo "run scripts/prepare-dependencies.sh first" >&2; exit 2; }
failed=0
summary=""
for dir in "$root/.deps/rvoip/crates/sip/fuzz" "$root/.deps/rvoip/crates/media/fuzz" "$root/fuzz/rvoip"; do
  for file in "$dir"/fuzz_targets/*.rs; do
    target="$(basename "$file" .rs)"
    if [ "${#only[@]}" -gt 0 ] && [[ ! " ${only[*]} " =~ " $target " ]]; then continue; fi
    work="$root/.local/fuzz/$target"
    mkdir -p "$work/corpus" "$work/crashes"
    log="$work/run.log"
    # Seeds: valid inputs, so the fuzzer starts behind the first syntax check.
    case "$target" in
      sip_message|sip_roundtrip|header|uri)
        cp -n "$root"/fuzz/rvoip/seeds/sip/*.sip "$work/corpus/" 2>/dev/null ;;
      sip_dialog)
        for answer in ok ringing; do
          { cat "$root/fuzz/rvoip/seeds/sip/invite.sip"; printf '\377'; cat "$root/fuzz/rvoip/seeds/sip/$answer.sip"; printf '\377'; cat "$root/fuzz/rvoip/seeds/sip/bye.sip"; } > "$work/corpus/seed-invite-$answer"
        done ;;
      uctp_envelope)
        python3 - "$root/.deps/rvoip/crates/uctp/rvoip-uctp/src/v2/golden-vectors.json" "$work/corpus" <<'PY'
import json, sys
for vector in json.load(open(sys.argv[1]))["vectors"]:
    if "envelope" in vector:
        open(f"{sys.argv[2]}/seed-{vector['id']}".replace(" ", "_"), "w").write(json.dumps(vector["envelope"], separators=(",", ":")))
PY
        ;;
    esac
    if cargo +nightly fuzz run --fuzz-dir "$dir" --target-dir "$root/.local/fuzz/target" "$target" "$work/corpus" -- \
         -max_total_time="$seconds" -timeout=10 -rss_limit_mb=2048 -artifact_prefix="$work/crashes/" >"$log" 2>&1; then
      result="ok"
    else
      result="FAILED"
      failed=1
    fi
    runs="$(grep -o 'Done [0-9]* runs' "$log" | tail -1)"
    summary+="$(printf '%-18s %-7s %s' "$target" "$result" "$runs")"$'\n'
    echo "$target: $result $runs"
  done
done
printf '\n%s' "$summary"
exit "$failed"
