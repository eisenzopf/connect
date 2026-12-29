#!/usr/bin/env python3
"""Check the three picture fixtures of the system component tests and write their receipt.

The component tests send red.vp8, blue.vp8 and green.vp8 and decode what
arrives. The script that runs them compares the three files with a receipt
(vp8-sha256.json beside the fixture folder) before every run. This program
makes that receipt from the files themselves, and only after it has decoded
each one with the named ffmpeg and seen one key frame of the colour its name
says. It never replaces a receipt: a folder whose files changed needs a new
folder, or the old receipt removed by a person.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile


COLOURS = {'red.vp8': 0, 'green.vp8': 1, 'blue.vp8': 2}
RECEIPT = 'vp8-sha256.json'


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def key_frame_size(payload):
    """Width and height of a VP8 key frame, read from its own header."""
    if len(payload) < 10 or payload[0] & 1 or payload[3:6] != b'\x9d\x01\x2a':
        raise ValueError('not one VP8 key frame')
    width, height = struct.unpack_from('<HH', payload, 6)
    return width & 0x3fff, height & 0x3fff


def ivf(payload, width, height):
    header = b'DKIF' + struct.pack('<HHIHHIIII', 0, 32, 0x30385056, width, height, 1, 1, 1, 0)
    return header + struct.pack('<IQ', len(payload), 0) + payload


def decoded_mean(ffmpeg, payload, scratch):
    """Mean red, green and blue of the one picture the file decodes to."""
    width, height = key_frame_size(payload)
    source, picture = scratch / 'one.ivf', scratch / 'one.rgb'
    source.write_bytes(ivf(payload, width, height))
    subprocess.run([str(ffmpeg), '-hide_banner', '-loglevel', 'error', '-nostdin', '-y', '-f', 'ivf',
                    '-i', str(source), '-frames:v', '1', '-f', 'rawvideo', '-pix_fmt', 'rgb24',
                    str(picture)], check=True, timeout=30, stdout=subprocess.DEVNULL)
    raw = picture.read_bytes()
    if len(raw) != width * height * 3:
        raise ValueError('did not decode to exactly one picture of its own size')
    return [sum(raw[channel::3]) / (width * height) for channel in range(3)]


def is_colour(channel, mean):
    """The rule of the server tests that decode these files (private_marker.rs).

    Red and blue are bright. Green is the dim green of the pinned file,
    (0, 128, 1): a bright green file is refused there, so it is refused here.
    """
    red, green, blue = mean
    if channel == 0:
        return red > 200 and green < 40 and blue < 40
    if channel == 1:
        return red <= 4 and abs(green - 128) <= 4 and abs(blue - 1) <= 4
    return blue > 200 and red < 40 and green < 40


def check(directory, ffmpeg):
    """The receipt's content, or ValueError naming the file that is not what its name says."""
    manifest = {}
    with tempfile.TemporaryDirectory() as scratch:
        for name, channel in COLOURS.items():
            file = directory / name
            try:
                # One read: what is judged is what the receipt names.
                payload = file.read_bytes()
                mean = [int(value) for value in decoded_mean(ffmpeg, payload, Path(scratch))]
            except (ValueError, OSError, subprocess.SubprocessError) as error:
                raise ValueError(f'{name}: {error}') from error
            if not is_colour(channel, mean):
                raise ValueError(f'{name}: decodes to another colour than the tests accept, mean {mean}')
            manifest[name] = {'sha256': hashlib.sha256(payload).hexdigest(), 'bytes': len(payload)}
    return manifest


def write(directory, ffmpeg, receipt=None):
    receipt = receipt or directory.parent / RECEIPT
    manifest = check(directory, ffmpeg)
    descriptor = os.open(receipt, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
    with os.fdopen(descriptor, 'w') as stream:
        json.dump(manifest, stream, indent=2, sort_keys=True)
        stream.write('\n')
    return receipt, manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--av-fixture-dir', type=Path, required=True)
    parser.add_argument('--ffmpeg', type=Path, required=True)
    parser.add_argument('--receipt', type=Path, help=f'Defaults to {RECEIPT} beside the fixture folder')
    options = parser.parse_args()
    receipt, manifest = write(options.av_fixture_dir.resolve(strict=True),
                              options.ffmpeg.resolve(strict=True), options.receipt)
    print(json.dumps({'receipt': str(receipt), 'receipt_sha256': digest(receipt), 'vp8': manifest},
                     sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
