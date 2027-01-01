# Connect TypeScript SDK

The candidate package is `@rudeless/connect`; its browser entry point is
`@rudeless/connect/browser`. Node.js 22 or later is required.

Native APIs use the `connect` executable from the same candidate on PATH.
The candidate manifest pins its platform, source revision, checksum and helper
protocol versions. Explicit HTTP clients and the browser entry point use their
configured server endpoint directly.

The public Node declarations require the pinned `@types/node` dependency. Its
`undici-types` dependency and both original license files accompany the SDK archive.
Install the candidate and its dependency archives together:

```sh
npm install --offline --ignore-scripts ./dependencies/*.tgz ./rudeless-connect-0.1.1.tgz
```
Use the SDK examples and documentation shipped alongside the matching candidate.
This page records no test result. Published versions, checksums and known limits
are on the [releases page](https://github.com/eisenzopf/connect/releases).

For finite canonical reads, `await client.raw.read(envelope, options)` uses the
existing Rust owner to validate the full frozen schema and perform the signed
exchange. It accepts `conversation.list`, `conversation.get`, `message.history`,
`operation.get`, and `conversation.subscribe` with explicit `live: false`.
It captures the input before awaiting, enforces the ordinary request deadline,
and creates no synchronous validation subprocess. Each exchange checks current
authorization; reads are neither cached nor retried. Mutations continue to use
`raw.validate` and `raw.request` with their captured original logical intent.

Canonical browser capture accepts explicit caller-owned sources:

```ts
const capture = await connection.capture({
  audio: true,
  audioNode: applicationMixOutput, // running real-time 48 kHz AudioContext
  video: "camera",
  videoCanvas: applicationCanvas, // fixed intrinsic size, at most 640 × 360
}, { timeoutMs: 5000, signal });
capture.close(); // retires only this Connection's derived tracks/graph edges
```

The application keeps its original canvas, draw clock, AudioNode and context.
The canvas cannot be combined with a camera device ID, screen capture or a
supplied video track. Both transport paths retain their existing 30fps, codec,
deadline and capture ownership bounds. Ordinary camera and supplied-track
capture remain separate explicit inputs.

A WebRTC connection can select the browser's native audio element with
`connection.render({ audio: true, audioOutput: "element" }, { timeoutMs, signal })`.
The renderer owns playback, volume, pause, resume and cleanup. Omitting
`audioOutput` selects the WebAudio graph. For a prepared WebRTC handoff target,
`onReplacementAudio` lets the application select the successor's audio before the
SDK submits public Ready. Start that target's render before waiting for completion.
Its synchronous `onReplacementVideo` callback selects the public surface only after
the SDK validates the signed physical publication and exact final receiver floor.
The same warmed decoder can then render while the first operation completion is
still pending. Private decode readiness alone never releases public pixels.
Keep the original operation reference and await its terminal receipt separately
before retiring the original control owner; publication does not settle the journal.
The original deadline is unchanged. Once published, the renderer remains owned by
its exact live connection and stops when that physical authority retires.

The Node.js participant client sends one bounded wait to its Rust helper for
each quiet event or invitation read. These reads can wait up to 120,000 ms.
Participant operation `wait` and `waitUntilReady` accept 1 to 60,000 ms,
the same deadline range as native Rust requests. Longer operation waits
fail local validation before dispatch. Operation waits and reader waits
share the helper with ordered commands. A cancelled waiter leaves the durable
operation intact. The reader acknowledges only deliveries it has returned,
and Rust checks current access before exposing a retained delivery again.
Close readers explicitly to release their subscriptions.

Source and API documentation: https://github.com/eisenzopf/connect

MIT licensed; see LICENSE.
