# Fuzz regressions

Each `<name>.json` is a replay file written by the fuzz driver (`fuzz_commands`, test
`explore`) and shrunk. Its `<name>.expect` lists the findings the case gives today, one
`<check> <command>` per line; lines starting with `#` are notes. An empty list means the case
must run clean.

`regressions_replay_as_recorded` replays every file in the ordinary test run and fails when
the findings differ from the list in either direction. When a fault is repaired, empty its
`.expect` in the same change.

Replay one file by hand:

    CONNECT_FUZZ_REPLAY=crates/connect-server/tests/fuzz/regressions/<name>.json \
    CONNECT_FUZZ_TRACE=1 cargo test -p connect-server --features test-support,fault-injection \
      --test fuzz_commands explore -- --ignored --nocapture

The two-way Data case follows the [replacement contract](../../../../../contracts/device-replacement.md).
After voice moves, the new device explicitly unmutes its Data stream and subscribes
to its peer. The peer subscribes to the successor stream. The C10 probe checks those
controls and both sends, then observes each recipient's inbox independently because
a [completed send](../../../../../contracts/connect-operations.md) proves only local admission.
