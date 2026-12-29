#!/usr/bin/env python3
"""Validate the optional ICE boundary. This does not qualify trickle dispatch."""
import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RECEIPT = 'docs/developer/connect-linux-ice-profile.json'
REVIEWED = 'a45115f7c72c0ef50b49db156376eeb8ce2811e1dea1636d22a53dc5806b1b58'
SELECTOR = 'canonical_webrtc::tests::signaling_host_refuses_unimplemented_trickle_and_unbounded_or_ambiguous_profiles'
BASE = 'crates/connect-server/src/canonical_webrtc'
SDK = 'sdk/typescript/src/browser_webrtc_'
SITES = {
    BASE + '/signaling.rs': ['|| config.trickle_ice ||'],
    BASE + '.rs': ['if config.trickle_ice', 'peer.accept_offer_and_gather(&sdp)'],
    BASE + '/replacement.rs': ['|| config.trickle_ice', 'peer.accept_offer_and_gather(sdp)'],
    BASE + '/tests.rs': ['fn ' + SELECTOR.split('::')[-1] + '()'],
    SDK + 'signaling.ts': ['await bound(this.gather());', 'if (this.peer.iceGatheringState === "complete")'],
    SDK + 'restart.ts': ['await this.gather(offer);', 'this.peer.iceGatheringState === "complete"'],
}


def require(value, message):
    if not value:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def validate_log(log, receipt):
    require(digest(log) == receipt['log_sha256'], 'Different Linux ICE run')
    lines = log.decode().strip().splitlines()
    require(lines[:2] == ['Linux aarch64', receipt['revision']] and
            lines[2].split()[0] == receipt['binary_sha256'] and
            lines[3:7] == ['', 'running 1 test', 'test ' + SELECTOR + ' ... ok', ''] and
            len(lines) == 8 and re.fullmatch(
                r'test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; 196 filtered out; finished in [0-9]+\.[0-9]+s',
                lines[7]),
            'Need exact signaling host refusal on Linux ARM64')


def profile(row, clause, receipt):
    require(clause['id'] == 'U6-REQ-0168' and
            clause['applicability'] == 'negotiated-or-policy-conditional' and
            'v0 implementations MAY skip trickle and emit a full-SDP offer/answer' in clause['source_excerpt'],
            'Revisit trickle obligation')
    require(row['id'] == 'ORCH-REPAIR/candidate' and row['on'] == 'connection.ice-candidate' and
            row['family'] == 'ORCH-REPAIR' and
            row['from'] == {'Connection.transport': ['preparing', 'negotiated', 'repairing', 'usable']} and
            row['guards'] == ['correlated', 'currentBinding'] and row['assign'] == {} and
            row['emit'] == ['adapter.submitScopedIceCandidate'] and row['proof'] == 'COS-T07',
            'Revisit candidate selector')
    require(receipt['selector'] == SELECTOR and receipt['result'] == '1 passed, 0 failed, 0 ignored'
            and receipt['platform'] == 'Linux aarch64' and receipt['profile'] == '0.1.1 full SDP'
            and '\nversion = "0.1.1"\n' in (ROOT / 'Cargo.toml').read_text(),
            'Requalify ICE profile')
    refs = []
    for path, tokens in SITES.items():
        data = (ROOT / path).read_bytes()
        require(digest(data) == receipt['files'][path], 'Recheck full SDP and refusal in ' + path)
        lines = data.decode().splitlines()
        for token in tokens:
            number = next(i for i, line in enumerate(lines, 1) if token in line)
            refs.append(f'{path}:{number}')
    return refs


def bindings(row):
    clauses = json.loads((ROOT / 'contracts/uctp-gate-6-requirements.json').read_text())['requirements']
    clause, = (c for c in clauses if c['id'] == 'U6-REQ-0168')
    raw = (ROOT / RECEIPT).read_bytes()
    require(digest(raw) == REVIEWED, 'Unreviewed Linux signaling host receipt')
    receipt = json.loads(raw)
    return profile(row, clause, receipt), receipt['revision'][:9]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--log', type=Path)
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    chart = json.loads((ROOT / 'orchestration/connect.yaml').read_text())
    row, = (r for r in chart['transitions'] if r['id'] == 'ORCH-REPAIR/candidate')
    refs, rev = bindings(row)
    receipt = json.loads((ROOT / RECEIPT).read_text())
    if args.log:
        validate_log(args.log.read_bytes(), receipt)
        for path, sha in receipt['files'].items():
            original = subprocess.check_output(['git', 'show', receipt['revision'] + ':' + path], cwd=ROOT)
            require(digest(original) == sha, 'Different test revision source ' + path)
    if args.self_test:
        for change in (dict(guards=['correlated']), dict(assign={'Connection.transport': 'usable'}), dict(emit=[])):
            try:
                bindings({**row, **change})
            except ValueError:
                continue
            raise ValueError('Accepted different ICE policy')
    print(f'U6-REQ-0168 at {rev} · {len(refs)} references · full SDP only · trickle unqualified')
