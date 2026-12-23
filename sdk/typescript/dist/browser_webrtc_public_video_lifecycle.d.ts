import { type ReceiverVideoRelease } from "./browser_receiver_video_release.js";
import { BrowserDeadline } from "./browser_deadline.js";
import type { BrowserReplacementReceipt } from "./browser_replacement.js";
import { BrowserWebRtcReplacement, type WebRtcDecodedReadiness } from "./browser_webrtc_replacement.js";
import { WebRtcReceiveRoles } from "./browser_webrtc_receive_roles.js";
import type { WebRtcReceiveReservationScope } from "./browser_webrtc_receive_reservation.js";
import type { WebRtcPreparedVideo } from "./browser_webrtc_readiness.js";
type TrackTask = <T>(work: Promise<T>, cleanup?: boolean) => Promise<T>;
export interface WebRtcAudioHandoffSelection {
    readonly operationId: string;
    readonly sourceConnectionId: string;
    readonly targetConnectionId: string;
    readonly targetGeneration: number;
}
export interface WebRtcVideoHandoffSelection extends WebRtcAudioHandoffSelection {
    readonly receiverVideoRelease: Readonly<ReceiverVideoRelease>;
}
interface AudioHandoff {
    readonly ready: Promise<WebRtcAudioHandoffSelection>;
    readonly selected: Promise<void>;
    authorize(selection: WebRtcAudioHandoffSelection): void;
    acknowledge(): void;
    fail(error: unknown): void;
}
/** The same original warmed element is loaned to one renderer at a time. A
 * renderer close may pause it, but cannot detach/reset its decoder or replace
 * the original B track. Connection retirement owns its final release. */
export interface WebRtcPublicVideoLoan extends WebRtcPreparedVideo {
    eligible(metadata: VideoFrameCallbackMetadata): boolean;
    presented(value: number, rtpTimestamp?: number): void;
    release(): void;
}
/** One original reserved B workflow. Verified operation.get observations are
 * supplied by the same signaling owner; plain caller phase/options never enter
 * this state machine. It creates no server authority, source cut or media grant. */
export declare class BrowserWebRtcPublicVideoLifecycle {
    private readonly original;
    private peer;
    private roles;
    private readonly budget;
    private readonly trackTask;
    private readonly retire;
    private readonly phaseOwner;
    private readonly cancel;
    private readonly signal;
    private readonly moved;
    private running?;
    private observation?;
    private prearmed?;
    private provisional?;
    private completed?;
    private audioHandoff?;
    private audioHandoffClosed;
    private stopped;
    private publicationUnavailable;
    private publicationPhase?;
    private publishedRelease?;
    private stopPublications?;
    private stopReceipts?;
    private resolvePublication;
    private rejectPublication;
    private readonly publication;
    constructor(original: BrowserWebRtcReplacement, peer: RTCPeerConnection | undefined, roles: WebRtcReceiveRoles | undefined, scope: WebRtcReceiveReservationScope, budget: BrowserDeadline, signal: AbortSignal, trackTask: TrackTask, retire: (error: Error) => void);
    private check;
    private options;
    private run;
    private news;
    private read;
    private readOnce;
    reserveAudioHandoff(): Pick<AudioHandoff, "ready" | "acknowledge" | "fail">;
    private phase;
    complete(observePrivate: () => Promise<WebRtcDecodedReadiness>, privateCurrent: () => boolean): Promise<BrowserReplacementReceipt>;
    /** Refuse an unavailable lease before allocating or retiring a renderer. */
    assertPublicationAvailable(): void;
    /** Resolves at the physical cut. It never settles the logical operation. */
    published(): Promise<WebRtcVideoHandoffSelection>;
    private adopt;
    private perform;
    /** No operation budget check after transfer: the exact physical publication
     * (or original Completed+Activated) was verified within the original cap. */
    assertActivated(): void;
    borrow(track: MediaStreamTrack): WebRtcPublicVideoLoan;
    close(): Promise<void>;
}
export {};
