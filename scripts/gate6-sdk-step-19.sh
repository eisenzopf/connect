#!/bin/sh
# Step 19 of the freeze: the installed SDK check (G6-070, scripts/check-gate-6-sdks.py) as one command.
# The whole tool runs inside the gate's browser image, on a network of its own with no way out, as the guest's own user, through
# the sound wrapper. The time limit is named HERE, in a committed file, so that it is reviewed and not
# chosen at the run; scripts/check-gate6-sdk-http.py refuses a run whose summary shows another limit.
# Use: sh scripts/gate6-sdk-step-19.sh <new run name, for example sdk-011>
# Needs in the guest: CARGO_TARGET_DIR (the guest's own build folder), the image below, the build Python
# with pip 24.0, setuptools 80.9.0 and wheel 0.45.1, and the guest's npm cache. Build the programs first
# with the tool's own build line inside the same image, or the limit is spent compiling.
set -eu
LIMIT_SECONDS=10800
IMAGE=connect-gate6-browser:arm64-gtk-v190
# The image's own Playwright, as scripts/rehearse-gate6-browser-matrix.py names it inside this image; the older
# browser tests of the tool load it (sdk/tests/browser_server_consumer.mjs). A clean clone has none of its own.
PLAYWRIGHT_MODULE=/opt/connect-browser-tools/node_modules/playwright/index.mjs
BUILD_PYTHON=${CONNECT_GATE6_BUILD_PYTHON:-/workspace/.local/opus-pack/py/bin/python}
RUN=${1:?name a new run, for example sdk-011}
ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"
OUT=$ROOT/.local/gate-6/$RUN
: "${CARGO_TARGET_DIR:?set CARGO_TARGET_DIR to the build folder of the guest}"
for name in $(env | sed -n 's/^\(CONNECT_[A-Z0-9_]*PLANT[A-Z0-9_]*\)=.*/\1/p'); do
    echo "FAIL: the planted-fault switch $name is set"; exit 1
done
test -z "$(git status --porcelain)" || { echo "FAIL: the checkout is not clean"; exit 1; }
test ! -e "$OUT" || { echo "FAIL: $OUT exists; the tool wants a new folder"; exit 1; }
test -x "$BUILD_PYTHON" || { echo "FAIL: no build Python at $BUILD_PYTHON"; exit 1; }
BUILD_PYTHON_DIR=$(dirname "$(dirname "$BUILD_PYTHON")")
test ! -e "$OUT-audio" || { echo "FAIL: $OUT-audio exists; the sound wrapper wants a new folder"; exit 1; }
mkdir -p "$ROOT/.local/gate-6"
NPMCACHE=$(mktemp -d /tmp/npm-cache-XXXXXX)
cp -a "$HOME/.npm/." "$NPMCACHE/"
"$BUILD_PYTHON" -m pip list --format=freeze > "$OUT-build-python-packages.txt"
python3 scripts/check-gate-6-sdks.py --check
# A network of this run's own with no way out (--internal: no route and no address translation to the outside).
# The enrollment program's WebRTC tests need an interface; without any interface Chrome finds no address for a
# peer connection (seen in the guest on 2027-01-02). It is removed when this script ends, also after a failure.
NETWORK=connect-gate6-sdk-step-19-$RUN-$$
docker network create --internal "$NETWORK" > /dev/null
trap 'docker network rm "$NETWORK" > /dev/null 2>&1 || true' EXIT
trap 'exit 130' INT TERM
test "$(docker network inspect --format '{{.Internal}}' "$NETWORK")" = true || { echo "FAIL: the network $NETWORK is not internal"; exit 1; }
# Proved once in the run: from inside this network an outside address cannot be reached. If it can, stop.
if docker run --rm --platform linux/arm64 --network "$NETWORK" "$IMAGE" python3 -c \
    'import socket; socket.create_connection(("1.1.1.1", 443), timeout=5)' > /dev/null 2>&1; then
    echo "FAIL: the network $NETWORK reaches an outside address"; exit 1
fi
echo "step 19: the network $NETWORK is internal and reaches no outside address"
profile=$(env | sed -n 's/^\(CARGO_PROFILE_[A-Z0-9_]*\|CARGO_INCREMENTAL\|RUSTFLAGS\)=.*/--env \1/p')
# shellcheck disable=SC2086
docker run --rm --platform linux/arm64 --network "$NETWORK" --user "$(id -u):$(id -g)" \
    --cpus 4 --memory 12g --pids-limit 1024 --shm-size 1g \
    --tmpfs /tmp:rw,nosuid,nodev,exec,mode=1777,size=2g \
    --mount type=bind,source="$ROOT",target="$ROOT" \
    --mount type=bind,source="$CARGO_TARGET_DIR",target="$CARGO_TARGET_DIR" \
    --mount type=bind,source=/opt/cargo/registry,target=/opt/cargo/registry,readonly \
    --mount type=bind,source="$BUILD_PYTHON_DIR",target="$BUILD_PYTHON_DIR",readonly \
    --mount type=bind,source="$NPMCACHE",target=/npm-cache \
    --workdir "$ROOT" \
    --env HOME=/tmp --env NPM_CONFIG_CACHE=/npm-cache \
    --env CARGO_TARGET_DIR="$CARGO_TARGET_DIR" --env CARGO_NET_OFFLINE=true --env CARGO_BUILD_JOBS=2 $profile \
    --env GIT_CONFIG_COUNT=1 --env GIT_CONFIG_KEY_0=safe.directory --env GIT_CONFIG_VALUE_0="$ROOT" \
    --env PYTHONDONTWRITEBYTECODE=1 \
    --env CONNECT_GATE6_CHROME="$ROOT/scripts/gate6-sdk-http-chrome.sh" \
    --env CONNECT_GATE6_NODE=/opt/node/bin/node \
    --env CONNECT_PLAYWRIGHT_MODULE="$PLAYWRIGHT_MODULE" \
    --env CONNECT_GATE6_OWNED_BROWSER_CONTAINER=1 \
    "$IMAGE" \
    python3 scripts/video/owned_pulse_audio.py --limit-seconds "$LIMIT_SECONDS" --output "$OUT-audio" -- \
    "$BUILD_PYTHON" scripts/check-gate-6-sdks.py --output "$OUT" --build-python "$BUILD_PYTHON"
test -z "$(git status --porcelain)" || { echo "FAIL: the run changed the checkout"; exit 1; }
echo "step 19: $OUT/result.json"
