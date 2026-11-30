/** Pre-encode the game's moving source, identity cells and cadence for native Firefox capture. */
import {createHash} from 'node:crypto';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import fs from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {matrixNativeVideoLeadIn, matrixSourceFrame, paintMatrixVideoFrame} from '../lib/browser_matrix_sources.mjs';

const width = 640;
const height = 360;
const fps = 30;
const leadFrames = matrixNativeVideoLeadIn * fps;
const totalFrames = leadFrames + 62 * fps;

function rgb(style) {
    if (style === 'black') return [0, 0, 0];
    if (style === 'white') return [255, 255, 255];
    const gray = /^rgb\((\d+),\1,\1\)$/.exec(style);
    if (gray) return Array(3).fill(Number(gray[1]));
    const hue = /^hsl\((\d+) 90% 40%\)$/.exec(style);
    if (!hue) throw new Error('Unknown matrix source paint');
    const h = Number(hue[1]) / 60;
    const c = .72;
    const x = c * (1 - Math.abs(h % 2 - 1));
    const components = [[c,x,0], [x,c,0], [0,c,x], [0,x,c], [x,0,c], [c,0,x]][Math.floor(h)];
    return components.map(channel => Math.round((channel + .04) * 255));
}

export function paintSourceVideoFrame(frame, role, pixels) {
    if (!Number.isInteger(frame) || frame < 0 || frame >= totalFrames
        || pixels.length !== width * height * 3) throw new RangeError('Invalid matrix video frame');
    const coordinate = frame < leadFrames
        ? {frame, pulse:false, footerFrame:2047}
        : matrixSourceFrame(((frame - leadFrames) + .5) * 1000 / fps);
    paintMatrixVideoFrame({
        fillStyle: '',
        fillRect(x, y, w, h) {
            const color = Buffer.from(rgb(this.fillStyle));
            if (x === 0 && w === width) pixels.fill(color, 3 * y * width, 3 * (y + h) * width);
            else for (let row = y; row < y + h; row++) {
                const start = 3 * (row * width + x);
                pixels.fill(color, start, start + w * 3);
            }
        },
    }, coordinate, role);
}

async function encode(role, output) {
    const filename = `source-${role}.webm`;
    const encoder = spawn('ffmpeg', ['-nostdin', '-hide_banner', '-loglevel', 'error', '-n',
        '-f', 'rawvideo', '-pixel_format', 'rgb24', '-video_size', `${width}x${height}`,
        '-framerate', String(fps), '-i', 'pipe:0', '-an', '-vf', 'format=yuv420p',
        '-c:v', 'libvpx', '-threads', '2', '-deadline', 'good', '-cpu-used', '5',
        '-crf', '10', '-b:v', '0', '-g', '30', path.join(output, filename)],
        {stdio:['pipe', 'ignore', 'inherit']});
    const exited = once(encoder, 'exit');
    // A broken pipe is also reported by the outstanding write callback.
    encoder.stdin.on('error', () => {});
    try {
        const pixels = Buffer.allocUnsafe(width * height * 3);
        for (let frame = 0; frame < totalFrames; frame++) {
            paintSourceVideoFrame(frame, role, pixels);
            await new Promise((resolve, reject) => encoder.stdin.write(pixels, error => {
                if (error) reject(error);
                else resolve();
            }));
        }
        encoder.stdin.end();
        const [status, signal] = await exited;
        if (status !== 0) throw new Error(`Matrix video encoder failed for role ${role}: ${signal ?? status}`);
    } catch (error) {
        encoder.stdin.destroy();
        encoder.kill();
        await exited.catch(() => {});
        throw error;
    }
    const bytes = await fs.readFile(path.join(output, filename));
    if (!bytes.length || bytes.length > 16 * 1024 ** 2) throw new Error('Matrix video source size');
    return {role, filename, bytes:bytes.length, sha256:createHash('sha256').update(bytes).digest('hex')};
}

async function main(output) {
    await fs.mkdir(output, {mode:0o700});
    const sources = [];
    for (let role = 0; role < 4; role++) sources.push(await encode(role, output));
    await fs.writeFile(path.join(output, 'manifest.json'), JSON.stringify({
        profile:'connect/firefox-matrix-source-video/1', width, height, fps,
        lead_in_seconds:matrixNativeVideoLeadIn, frames:totalFrames, sources,
    })+'\n', {mode:0o600, flag:'wx'});
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    if (process.argv.length !== 3) throw new Error('Expected a new private output path');
    await main(process.argv[2]);
}
