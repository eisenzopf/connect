# Which worker handles a signed stream selection?

Linux source review at `2aa20eb2d`. The scope is a fresh installation with a mounted
Session writer. A call to the public Store API or a manually constructed Store fixture
has a different entry point.

[TX-008](../releases/v0.1.1-linux-transactions.html#TX-008) ·
[SDK-020](validation/sdk.html#SDK-020) · [SDK-021](validation/sdk.html#SDK-021) ·
[WIRE-031](validation/wire.html#WIRE-031) · [WIRE-032](validation/wire.html#WIRE-032) ·
[YAML-075](validation/rules.html#YAML-075) · [YAML-076](validation/rules.html#YAML-076)

## Live owner

The [signed dispatcher](../../crates/connect-service/src/canonical.rs#L582)
passes a physical peer, the authenticated envelope and its credential to
[Runtime::native_stream](../../crates/connect-service/src/canonical_native_streams.rs#L45).
The [worker](../../crates/connect-service/src/canonical_native_streams.rs#L78) chooses its owner from the proof. A fresh Session offer or an exact
Session receipt has an [offer record](../../crates/connect-store/src/peer_authority.rs#L280).
Both `stream.subscribe` and `stream.unsubscribe` go to
[session_selection](../../crates/connect-service/src/canonical_native_streams/selection.rs#L126).
An original result can return before dispatch. A new selection binds the prepared origin
and deadline, then calls the native or RTC adapter and settles the outcome.

1. [Admission](../../crates/connect-service/src/peer_authority/replacement.rs#L212)
   looks up the original by issuer and mutation ID. A changed control can obtain a
   denial proof. The [signed handler](../../crates/connect-service/src/canonical.rs#L78)
   refuses it before invoking a worker.
2. [Store admission](../../crates/connect-store/src/peer_authority/connection_media/session_offer/control.rs#L162)
   checks the retained original or the exact current Session and connection. The
   [direct signer](../../crates/connect-store/src/peer_authority/connection_media/session_offer/signed.rs#L175)
   and [scoped signer](../../crates/connect-store/src/peer_authority/admission.rs#L548)
   both produce a Session proof when a current origin exists.
3. The [offer route](../../crates/connect-store/src/peer_authority/connection_projection/session_offer.rs#L51)
   includes private consultations and handoffs on supported transports. A
   [replacement target](../../crates/connect-service/src/canonical_native/worker.rs#L15)
   has its own preparation. A [published successor](../../crates/connect-store/src/peer_authority/connection_media/session_offer/successor/publication.rs#L165)
   returns to the Session offer directory. Its old physical registration grants no authority.

## Store fallback

Without a Session offer record the [fallback](../../crates/connect-service/src/canonical_native_streams/ledger.rs#L17)
recognizes end, quality, gate and codec updates, subscribe and unsubscribe. The caller
handles ICE separately, refuses a capability advertisement without a Session offer record and
dispatches Data and DTMF elsewhere. The
[native adapter](../../crates/connect-service/src/canonical_runtime.rs#L285)
requires QUIC or WebTransport. An RTC command over WSS cannot use this fallback.

A missing origin allows ordinary Store admission to be attempted. It cannot itself
establish a parent. [Command scope](../../crates/connect-store/src/peer_authority/native_streams.rs#L198)
requires a retained original or an eligible projection.

* **Replay.** An existing authorized [original](../../crates/connect-store/src/transitions/native_streams.rs#L431)
  can return its recorded result [before dispatch](../../crates/connect-service/src/canonical_native_streams/ledger.rs#L105).
  This includes an already completed subscription if such a record exists.
* **Fresh selection.** The [projection](../../crates/connect-store/src/peer_authority/native_streams.rs#L49)
  gives no Session shortcut to either selection verb. It requires a
  [prepared Store parent](../../crates/connect-store/src/transitions/native_command/parent.rs#L171)
  or matching legacy rows. [Session activations](../../crates/connect-store/src/peer_authority/connection_media/admission.rs#L42)
  have no such lifetime rows. The worker also checks the exact physical source.
  No supported fresh producer for this path was identified on the mounted server.

## Removal boundary

Review the selection-only branches of [ledger preflight](../../crates/connect-service/src/canonical_native_streams/ledger.rs#L237),
[adapter apply](../../crates/connect-service/src/canonical_native_streams/ledger/apply.rs#L88)
and the subscription resource worker for removal together. Preserve current authority
on replay and the separate ICE and Data paths. In particular, the
[Data worker](../../crates/connect-service/src/canonical_native_data.rs#L243)
uses [accept_after_managed](../../crates/connect-service/src/canonical_native_streams/ledger.rs#L48). The presence of a fallback branch does
not justify deleting the shared Store methods. This review does not qualify the
other update commands or the journal contention test.
