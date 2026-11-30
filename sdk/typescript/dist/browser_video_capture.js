import { ConnectError } from "./errors.js";
function elementSize(element) {
    const { videoWidth: width, videoHeight: height } = element;
    if (!Number.isInteger(width) || width < 1 || width > 640 ||
        !Number.isInteger(height) || height < 1 || height > 360)
        throw new ConnectError("unsupported-media-profile", "Video element capture must fit 640×360");
    return [width, height];
}
export function captureVideoElement(options, source) {
    const element = options.videoElement;
    if (element === undefined)
        return;
    if (source !== "camera" ||
        options.videoCanvas !== undefined ||
        options.videoDeviceId !== undefined ||
        options.stream?.getVideoTracks().length)
        throw new ConnectError("invalid-request", "Video element input selects camera video without a second video source");
    if (typeof HTMLVideoElement !== "function" ||
        !(element instanceof HTMLVideoElement) ||
        typeof (element.captureStream ??
            element.mozCaptureStream) !== "function")
        throw new ConnectError("unsupported-media-profile", "Video element capture is unavailable");
    elementSize(element);
    return element;
}
/** Borrow the original presentation while owning only this capture's tracks. */
export function boundedElementVideoCapture(element, fail) {
    const [width, height] = elementSize(element);
    const source = element;
    const stream = (source.captureStream ?? source.mozCaptureStream).call(source);
    const [track, extra] = stream.getVideoTracks();
    const owned = new Set(stream.getTracks());
    const events = new AbortController();
    const close = () => {
        if (events.signal.aborted)
            return;
        events.abort();
        for (const original of owned)
            original.stop();
    };
    const changed = () => {
        close();
        fail(new ConnectError("media-capture", "Original video element changed"));
    };
    try {
        if (!track || extra || track.readyState !== "live")
            throw new ConnectError("unsupported-media-profile", "Expected one live original video track");
        const settings = track.getSettings();
        if ((settings.width !== undefined && settings.width !== width) ||
            (settings.height !== undefined && settings.height !== height))
            throw new ConnectError("unsupported-media-profile", "Captured video differs from its presentation");
        for (const audio of stream.getAudioTracks()) {
            owned.delete(audio);
            audio.stop();
        }
        for (const name of ["emptied", "ended", "error"])
            element.addEventListener(name, changed, { signal: events.signal });
        element.addEventListener("resize", () => {
            if (element.videoWidth !== width || element.videoHeight !== height)
                changed();
        }, { signal: events.signal });
        return { stream: new MediaStream([track]), close };
    }
    catch (error) {
        close();
        throw error;
    }
}
const unsupported = () => new ConnectError("unsupported-media-profile", "Canvas capture must retain bounded dimensions and original native frames");
/** An explicit canvas source is never inferred from an arbitrary supplied track.
 * Validate before taking track ownership or requesting a device permission. */
export function captureVideoCanvas(options, source) {
    if (options.videoCanvas === undefined)
        return;
    if (source !== "camera" ||
        options.videoDeviceId !== undefined ||
        (options.stream && options.stream.getVideoTracks().length !== 0))
        throw new ConnectError("invalid-request", "Canvas input selects camera video without a device or supplied video track");
    validateCanvas(options.videoCanvas);
    return options.videoCanvas;
}
function validateCanvas(canvas) {
    if (typeof HTMLCanvasElement !== "function" ||
        !(canvas instanceof HTMLCanvasElement) ||
        !Number.isInteger(canvas.width) ||
        canvas.width < 1 ||
        canvas.width > 640 ||
        !Number.isInteger(canvas.height) ||
        canvas.height < 1 ||
        canvas.height > 360 ||
        typeof canvas.captureStream !== "function" ||
        typeof MutationObserver !== "function")
        throw unsupported();
}
/** Capture original canvas changes without adding another sampling clock.
 * The original RTC sender or WT encoder owns the 30fps output bound. No scaling,
 * frame rewriting, timestamp offset or claim about decoded playback is added.
 */
export function boundedCanvasVideoCapture(input, canvas, fail) {
    validateCanvas(canvas);
    const width = canvas.width, height = canvas.height;
    let owned, observer, closed = false;
    const close = () => {
        if (closed)
            return;
        closed = true;
        observer?.disconnect();
        for (const track of owned?.getTracks() ?? [])
            track.stop();
    };
    try {
        // An independent frameRequestRate can discard changing source frames.
        // Preserve native canvas changes; the sender enforces the output rate.
        owned = canvas.captureStream();
        const tracks = owned.getTracks(), track = owned.getVideoTracks()[0];
        if (tracks.length !== 1 || !track || track.readyState !== "live")
            throw unsupported();
        const settings = track.getSettings();
        if ((settings.width !== undefined && settings.width !== width) ||
            (settings.height !== undefined && settings.height !== height) ||
            (settings.frameRate !== undefined &&
                (!Number.isFinite(settings.frameRate) ||
                    settings.frameRate <= 0)))
            throw unsupported();
        observer = new MutationObserver(() => {
            if (!closed &&
                (canvas.width !== width || canvas.height !== height)) {
                close();
                fail(unsupported());
            }
        });
        observer.observe(canvas, {
            attributes: true,
            attributeFilter: ["width", "height"],
        });
        return {
            stream: new MediaStream([...input.getAudioTracks(), track]),
            close,
        };
    }
    catch (error) {
        close();
        if (error instanceof ConnectError)
            throw error;
        throw unsupported();
    }
}
