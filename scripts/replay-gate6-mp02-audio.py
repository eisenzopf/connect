#!/usr/bin/env python3
"""Replay the archived G6-058 media clock and Opus defects locally, without a browser or matrix."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import struct
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PCAP_SHA = "16f3742873989208fc93a3d4fd6d27b6555ff7f95f74c8da244bc355ce9611ad"
WRITER_SHA = "2a3335740a3d2df30a967fc67e730fcb92056fd0430d008f6cb508aad9182045"
# Physical SSRCs and windows identified by sender/receiver stats in Firefox C214, cycle three.
OLD, NEW, RECEIVER = 911561143, 1010566838, 416707001
WINDOWS = {OLD: (15694, 15716), NEW: (17010, 17039), RECEIVER: (2155, 2184)}
PROBE = ROOT / "scripts/fixtures/transport-matrix/mp02_archived_audio.rs"
MODULE = "crates/foundation/rvoip-core/src/staged_streams/tests/guarded_mixer.rs"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def firefox_headers(path, output):
    flows = {ssrc: {} for ssrc in WINDOWS}
    with path.open("rb") as stream:
        header = stream.read(24)
        if header[:4] != bytes.fromhex("d4c3b2a1") or int.from_bytes(header[20:24], "little") != 0:
            raise ValueError("Expected the original microsecond DLT_NULL recording")
        check = hashlib.sha256(header)
        while record := stream.read(16):
            sec, usec, length, _ = struct.unpack("<IIII", record)
            if length > int.from_bytes(header[16:20], "little"):
                raise ValueError("Invalid captured packet size")
            body = stream.read(length)
            if len(body) != length:
                raise ValueError("Truncated packet")
            check.update(record)
            check.update(body)
            ip = body[4:]
            if len(ip) < 20 or ip[0] >> 4 != 4 or ip[9] != 17 or int.from_bytes(ip[6:8], "big") & 0x1fff:
                continue
            udp = ip[(ip[0] & 15) * 4:]
            if len(udp) < 20:
                continue
            rtp = udp[8:int.from_bytes(udp[4:6], "big")]
            if len(rtp) < 12 or rtp[0] >> 6 != 2 or 64 <= (rtp[1] & 127) < 96:
                continue
            sequence, timestamp, ssrc = struct.unpack("!HII", rtp[2:12])
            if ssrc in WINDOWS and WINDOWS[ssrc][0] <= sequence <= WINDOWS[ssrc][1]:
                if sequence in flows[ssrc]:
                    raise ValueError("Duplicated physical header in the historical window")
                flows[ssrc][sequence] = (sec * 1_000_000 + usec, timestamp)
    if check.hexdigest() != PCAP_SHA:
        raise ValueError("Firefox capture digest mismatch")
    for ssrc, (lo, hi) in WINDOWS.items():
        if sorted(flows[ssrc]) != list(range(lo, hi + 1)):
            raise ValueError(f"Incomplete RTP history for {ssrc}")
    receiver = flows[RECEIVER]
    bad = [seq for seq in sorted(receiver) if seq - 1 in receiver and
           (receiver[seq][1] - receiver[seq - 1][1]) % 2**32 != 960]
    if bad != [2173, 2174] or any(receiver[s][1] - receiver[s - 1][1] != 1920 for s in bad):
        raise ValueError("Expected the two original receiver clock skips")
    cut = sum(receiver[s][0] for s in bad) / 2
    with output.open("x") as target:
        for index, ssrc in enumerate((OLD, NEW)):
            flow = flows[ssrc]
            first_timestamp = flow[min(flow)][1]
            for seq, (at, stamp) in sorted(flow.items()):
                if seq - 1 in flow and (stamp - flow[seq - 1][1]) % 2**32 != 960:
                    raise ValueError("An original publisher clock skipped")
                if (index == 0 and at < cut) or (index == 1 and at >= cut):
                    print(index, ssrc, seq, stamp, first_timestamp, file=target)


def chrome_payloads(path, output):
    if digest(path) != WRITER_SHA:
        raise ValueError("Chromium closed writer log digest mismatch")
    prefix = '{"profile":"connect/owned-audio-socket-facts/1"'
    matches = []
    with path.open() as stream:
        for line in stream:
            if prefix in line:
                report, _ = json.JSONDecoder().raw_decode(line[line.index(prefix):])
                if report["facts"] and report["facts"][0]["ssrc"] == 694796441:
                    matches.append(report)
    report, = matches
    if not report["complete"] or report["omitted"] or not report["event_loop_close_observed"]:
        raise ValueError("The archived physical writer did not close with every fact")
    with output.open("x") as target:
        for seq, row in enumerate(report["facts"][:876], start=1):
            if row["sequence"] != seq or row["ssrc"] != 694796441 or not bytes.fromhex(row["payload_hex"]):
                raise ValueError("Missing original Chromium payload")
            print(row["ssrc"], seq, row["timestamp"], row["payload_hex"], file=target)
    if len(report["facts"]) < 876:
        raise ValueError("The original Chromium waveform is incomplete")


def verify_independent_pcm(path, replayed):
    if digest(path) != "7e4ce567122b8e211daf0a35f9d592be6c54792e91f61dd6ba611a56b7d4d9b7":
        raise ValueError("Independent Chromium Opus decode digest mismatch")
    reference = {row["sequence"]: row["samples"] for row in json.loads(path.read_text())["rows"]}
    stored = [v for sequence in range(870, 877) for v in reference[sequence]]
    current = [n / 32768 for n, in struct.iter_unpack("<h", replayed.read_bytes())]
    if len(stored) != 7 * 960 or len(current) != len(stored):
        raise ValueError("Incomplete phase-reversal recording")
    differences = [a - b for a, b in zip(stored, current)]
    rms = math.sqrt(sum(v * v for v in differences) / len(differences))
    if rms > 0.0005:
        raise ValueError(f"Independent archived decode mismatch, normalized RMS {rms}")
    print(f"Archived packet 873 and six neighbours matched across {len(stored)} independent float samples; normalized RMS error {rms:.9g}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--firefox-pcap", type=Path, required=True)
    parser.add_argument("--chrome-writer-log", type=Path, required=True)
    parser.add_argument("--independent-decoded", type=Path, help="Archived original-chrome-server-opus-decoded.json for sample-level comparison")
    parser.add_argument("--scratch", type=Path, required=True, help="Private parent for a fresh replay directory")
    parser.add_argument("--cache", type=Path, help="Verified dependency snapshot for prepare-dependencies.sh")
    parser.add_argument("--inputs-only", action="store_true", help="Verify and extract the private inputs only")
    args = parser.parse_args()
    args.scratch.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="g6-058-mp02-", dir=args.scratch)).resolve()
    firefox_headers(args.firefox_pcap, scratch / "firefox-captured-headers.txt")
    chrome_payloads(args.chrome_writer_log, scratch / "chrome-archived-payloads.txt")
    print(f"Verified private inputs in {scratch}", flush=True)
    if args.inputs_only:
        return

    sources = scratch / "sources"
    command = ["bash", ROOT / "scripts/prepare-dependencies.sh", "--destination", sources]
    if args.cache:
        command.extend(["--cache", args.cache.resolve()])
    subprocess.run(command, cwd=ROOT, check=True)
    module = sources / "rvoip" / MODULE
    with module.open("a") as target:
        target.write('\n#[cfg(feature = "opus")]\nmod archived_mp02_input {\n')
        target.write(PROBE.read_text())
        target.write("\n}\n")
    env = os.environ.copy()
    env["CONNECT_MP02_CAPTURE_DIR"] = str(scratch)
    env.setdefault("CMAKE_POLICY_VERSION_MINIMUM", "3.5")
    env.setdefault("CARGO_TARGET_DIR", str(scratch / "target"))
    result = subprocess.run(
        ["cargo", "+stable", "test", "--offline", "--locked", "-p", "rvoip-core", "--lib",
         "--features", "test-support,opus", "::archived_mp02_input::", "--", "--nocapture", "--test-threads=1"],
        cwd=sources / "rvoip", env=env, stdout=subprocess.PIPE, text=True,
    )
    (scratch / "core-replay.log").write_text(result.stdout)
    print(result.stdout, end="")
    if result.returncode:
        raise SystemExit(result.returncode)
    if "2 passed; 0 failed" not in result.stdout:
        raise RuntimeError("Cargo failed to select and execute both capture regressions")
    if args.independent_decoded:
        verify_independent_pcm(args.independent_decoded, scratch / "replayed-historical-opus.pcm")


if __name__ == "__main__":
    main()
