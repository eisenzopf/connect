/** The muted element must still carry just the original live receive track. */
export declare function ownsVideoTrack(element: HTMLVideoElement, stream: MediaStream, track: MediaStreamTrack): boolean;
/** Draw one full frame privately, inside the original decoded callback.
 * A fresh canvas starts transparent. An opaque VP8 pixel (including black)
 * proves the draw produced pixels. Never retain or send the bitmap. */
export declare function paintPrivateVideo(source: HTMLVideoElement | VideoFrame, assertCurrent: () => void): void;
export declare function paintPrivateElement(element: HTMLVideoElement, stream: MediaStream, track: MediaStreamTrack, assertCurrent: () => void): void;
