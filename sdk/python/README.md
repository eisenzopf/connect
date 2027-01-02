# Connect Python SDK

The candidate distribution is `rudeless-connect`; Python imports remain
`connect_sdk`. Python 3.11 or later is required. The unrelated PyPI distribution
named `connect-sdk` is not this SDK.

Native APIs use the `connect` executable from the same candidate on PATH.
The candidate manifest pins its platform, source revision, checksum and helper
protocol versions. Explicit HTTP clients use their configured endpoint directly.

Install the candidate wheel with `python -m pip install --no-index ./rudeless_connect-0.1.1-py3-none-any.whl`.
Use the SDK examples and documentation shipped alongside the matching candidate.
This page records no test result. Published versions, checksums and known limits
are on the [releases page](https://github.com/eisenzopf/connect/releases).

The Python participant client sends one bounded wait to its Rust helper for
each quiet event or invitation read. Operation waits and reader waits share
the helper with ordered commands. A cancelled waiter leaves the durable
operation intact. The reader acknowledges only deliveries it has returned,
and Rust checks current access before exposing a retained delivery again.
Close readers explicitly to release their subscriptions.

Use `Cancellation` with `RequestOptions` for cross-thread cancellation.
Custom signals must expose `is_cancelled` and an async `wait_cancelled()`
that wakes every waiter, including those registered after cancellation.

Source and API documentation: https://github.com/eisenzopf/connect

MIT licensed; see LICENSE.
