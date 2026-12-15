/** Browser-only Connect surface. This entry point imports no Node modules. */
export type { WebRtcIceRestartReceipt } from "./browser_webrtc_restart.js";
export type {
    BrowserReplacementRoot,
    BrowserReplacementReceipt,
} from "./browser_replacement.js";
export {
    BrowserMediaRenderer,
    type BrowserMediaRendererOptions,
} from "./browser_media_renderer.js";
export {
    BrowserMediaCapture,
    browserCaptureSupport,
    type BrowserMediaCaptureOptions,
} from "./browser_media_capture.js";
export {
    BrowserMediaPeer,
    BrowserMediaConnection,
    type BrowserMediaCallbacks,
    type BrowserConnectionOptions,
    type BrowserDataBody,
    type BrowserDataProtocol,
} from "./browser_media.js";
export {
    BrowserClient,
    browserTransportSupport,
    type BrowserClientOptions,
    type RequestOptions,
} from "./browser_client.js";
export type {
    SigningAlgorithm,
    SigningIdentity,
    ServerTrust,
} from "./uctp_signing.js";
export type { Envelope, Scope } from "./uctp_wire.js";
export type { Json, JsonObject } from "./uctp_json.js";
export {
    BrowserOpusCodec,
    BrowserVp8Codec,
    browserCodecSupport,
    RtpClock,
    OPUS_CONFIG,
    VP8_CONFIG,
    type CodecSupport,
    type EncodedMedia,
} from "./browser_codecs.js";
export {
    MediaBindings,
    RtpSender,
    Vp8Assembler,
    MediaSendQueue,
    decodeRtpDatagram,
    MEDIA_LIMITS,
    type MediaBinding,
    type RtpDatagram,
} from "./browser_rtp.js";
export { BrowserHttpClient } from "./browser_http.js";
export { BrowserEnrollmentKey } from "./browser_enrollment_key.js";
export { BrowserEnrollmentStore } from "./browser_enrollment_store.js";
export type { BrowserEnrollmentProfile } from "./browser_enrollment_store.js";
export type {
    BrowserEnrollmentSession,
    BrowserEnrollmentContact,
    BrowserEnrollmentState,
} from "./browser_enrollment.js";
export type {
    BrowserEnrollmentRequest,
    BrowserEnrollmentOffer,
    BrowserEnrollmentCredential,
    BrowserEnrollmentTransport,
} from "./browser_enrollment_contract.js";
export {
    BrowserVoiceSession,
    BrowserVoiceOpenError,
    type SavedWebRtcEnd,
    type BrowserVoiceOptions,
} from "./browser_voice.js";
export type { VoiceDiagnostics } from "./browser_voice_stats.js";
export { ConnectError } from "./errors.js";
export type * from "./types.js";

export type * from "./tasks.js";
export { TASK_PROFILE } from "./tasks.js";
export { BrowserVideoSession } from "./browser_video.js";
export type { VideoDiagnostics } from "./browser_voice.js";

export {
    CanonicalWebRtcSignaling,
    type WebRtcSignalingOptions,
    type SavedWebRtcOffer,
} from "./browser_webrtc_signaling.js";

export { BrowserClientOpenError } from "./browser_client.js";
export {
    BrowserTransportClient,
    type BrowserTransportClientOptions,
    type BrowserTransportState,
    type BrowserTransportPath,
    type BrowserFallbackReason,
    type BrowserEnrollment,
    type BrowserOperationReference,
    type BrowserConversationRecoveryPoint,
    type BrowserConversationRecoveryPage,
} from "./browser_transport_client.js";

export {
    BrowserSdkClient,
    browserSdkFeatures,
    BrowserSdkError,
    browserOperationKinds,
    browserCursor,
    sdkId,
    sdkRevision,
} from "./browser_sdk.js";
export type {
    BrowserDecisionReceipt,
    BrowserRawCanonical,
    BrowserValidatedEnvelope,
    BrowserOperationRecordId,
    EndpointId,
    DeviceId,
    BrowserHandoffRole,
    BrowserHandoffInput,
    BrowserHandoffResult,
    BrowserHandoffRoleChange,
    BrowserMoveTarget,
    BrowserMoveInput,
    BrowserMoveResult,
    BrowserMoveBindingObservation,
    BrowserConsultInput,
    BrowserConsultationResult,
    BrowserConsultationOperation,
    BrowserConsultationReturnReceipt,
    BrowserTopologyChange,
    BrowserSdkCapabilities,
    BrowserSdkCapabilitySnapshot,
    BrowserApplicationReadOptions,
    BrowserApplicationReadContext,
    BrowserApplicationReadResolver,
    BrowserDeliveryObservation,
    BrowserIdentityKind,
    BrowserMessageAcceptance,
    BrowserCursor,
    BrowserJournalEvent,
    BrowserEventStream,
    MessageId,
    BrowserCaptureHandle,
    BrowserCaptureInput,
    BrowserRenderHandle,
    BrowserRenderRetirement,
    WebRtcAudioHandoffSelection,
    WebRtcVideoHandoffSelection,
    BrowserConnection,
    BrowserStream,
    BrowserNonEmpty,
    BrowserStreamSelector,
    BrowserConnectionUpdate,
    BrowserConnectionUpdateReceipt,
    BrowserStreamSelectionReceipt,
    BrowserCodecObservation,
    BrowserStreamGateObservation,
    BrowserMedium,
    BrowserDirection,
    BrowserOfferedStream,
    BrowserConnectionSnapshot,
    BrowserStreamSnapshot,
    ConnectionId,
    StreamId,
    BrowserConversation,
    BrowserSession,
    BrowserParticipant,
    BrowserOperation,
    BrowserOperationKind,
    BrowserSdkOperationReference,
    BrowserOperationSnapshot,
    BrowserCompletion,
    BrowserConversationSnapshot,
    BrowserSessionSnapshot,
    BrowserSessionMedium,
    BrowserSessionUpdate,
    BrowserSessionDecision,
    BrowserParticipantSnapshot,
    BrowserIncomingInvitation,
    BrowserIncomingInvitations,
    BrowserSdkClientOptions,
    BrowserSdkMutationOptions,
    BrowserSdkRequestOptions,
    SdkId,
    SdkRevision,
    ConversationId,
    IdentityId,
    ParticipantId,
    OperationId,
    SessionId,
} from "./browser_sdk.js";

export type { SdkCodecReconciliationCounts, SdkCodecReconciliationOutcome } from "./sdk_codec_reconciliation.js";
export type { BrowserRtcConfiguration } from "./browser_sdk_webrtc.js";
export {
    browserInputDevices,
    BrowserSourcePicker,
    BrowserCaptureControls,
    BrowserOperationProgress,
    type BrowserInputDevice,
    type BrowserSourceSelection,
    type BrowserUiState,
} from "./browser_ui.js";

export type {
    ReplacementVideo,
    ReplacementVideoStream,
} from "./replacement_video.js";

export type {
    NativeEgressIdentity,
    NativeDecodedObservation,
    NativeSequenceCut,
    NativeActivationBoundary,
} from "./browser_native_activation.js";

export { nativeMembership } from "./browser_native_activation.js";

export type {
    ConversationCloseOptions,
    HistoryCursor,
    MessageHistoryQuery,
    HistoryMessage,
    CanonicalHistoryPage,
    SdkReceiptAcknowledgement,
} from "./sdk_conversation_commands.js";
