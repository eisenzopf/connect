import { ConnectError } from "./errors.js";

const unavailable = () => new ConnectError(
    "unsupported-media-profile", "Private replacement video paint unavailable",
);

/** The muted element must still carry just the original live receive track. */
export function ownsVideoTrack(
    element: HTMLVideoElement, stream: MediaStream, track: MediaStreamTrack,
): boolean {
    if (element.srcObject !== stream || track.readyState !== "live" || track.enabled === false) return false;
    const tracks = stream.getVideoTracks();
    return tracks.length === 1 && tracks[0] === track;
}

/** Draw one full frame privately, inside the original decoded callback.
 * A fresh canvas starts transparent. An opaque VP8 pixel (including black)
 * proves the draw produced pixels. Never retain or send the bitmap. */
export function paintPrivateVideo(
    source: HTMLVideoElement | VideoFrame,
    assertCurrent: () => void,
): void {
    if (typeof document === "undefined") throw unavailable();
    const canvas = document.createElement("canvas");
    canvas.width = 640;
    canvas.height = 360;
    try {
        const context = canvas.getContext("2d");
        if (!context || canvas.isConnected || context.isContextLost?.()) throw unavailable();
        assertCurrent();
        try {
            context.drawImage(source, 0, 0, 640, 360);
            const pixel = context.getImageData(320, 180, 1, 1).data;
            if (pixel.length !== 4 || pixel[3] !== 255) throw unavailable();
        } catch {
            throw new ConnectError("media", "Private replacement video paint failed");
        }
        if (canvas.isConnected || context.isContextLost?.()) throw unavailable();
    } finally {
        canvas.width = 0;
    }
    assertCurrent();
}

export function paintPrivateElement(
    element: HTMLVideoElement, stream: MediaStream, track: MediaStreamTrack,
    assertCurrent: () => void,
): void {
    paintPrivateVideo(element, () => {
        assertCurrent();
        if (!ownsVideoTrack(element, stream, track) ||
            !(element.readyState >= 2 && element.videoWidth > 0 && element.videoHeight > 0))
            throw unavailable();
    });
}
