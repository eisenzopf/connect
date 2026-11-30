import { type BrowserMediaConnection } from "./browser_media.js";
import { type BrowserCaptureDevices } from "./browser_capture.js";
export interface BrowserMediaCaptureOptions extends BrowserCaptureDevices {
    audioStreamId?: string;
    videoStreamId?: string;
    videoSource?: "camera" | "screen";
    /** Transfers ownership: all supplied tracks stop when this capture closes. */
    stream?: MediaStream;
    /** Borrows output zero of a caller-owned running 48 kHz AudioContext node. Supplied streams may contain only video. */
    audioNode?: AudioNode;
    /** Borrows fixed-size canvas changes; selects camera video without a device or supplied video track. */
    videoCanvas?: HTMLCanvasElement;
    /** Borrows a native video element without taking ownership of playback. */
    videoElement?: HTMLVideoElement;
    timeoutMs?: number;
    signal?: AbortSignal;
    state?: (state: "active" | "paused" | "closed", error?: Error) => void;
}
export declare function browserCaptureSupport(): {
    microphone: boolean;
    camera: boolean;
    screen: boolean;
    audioWorklet: boolean;
    videoFrames: boolean;
};
/** Owned device tracks or borrowed audio graphs. Decoded playback belongs to the renderer. */
export declare class BrowserMediaCapture {
    private readonly connection;
    private readonly options;
    private readonly streams;
    private readonly enabled;
    private readonly ended;
    private readonly abort;
    private readonly until;
    private context?;
    private ownsContext;
    private sourceNode?;
    private sourceConnected;
    private readonly contextChanged;
    private input?;
    private worklet?;
    private silent?;
    private video?;
    private videoCanvas?;
    private canvasCapture?;
    private callback?;
    private timer?;
    private stopOwner?;
    private epoch;
    private stopped;
    private failure?;
    private paused;
    private readonly visibility;
    private readonly cancelled;
    private constructor();
    static open(connection: BrowserMediaConnection, options: BrowserMediaCaptureOptions): Promise<BrowserMediaCapture>;
    private own;
    private permission;
    private bound;
    private resetClock;
    private audio;
    private disconnectSource;
    private camera;
    pause(): void;
    resume(): Promise<void>;
    get closed(): boolean;
    close(error?: Error): void;
}
