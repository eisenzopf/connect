#!/usr/bin/env python3
"""Independent connect/2 control client over aioquic. No Connect SDK or helper.

Implements framing, RFC 8785 canonical JSON, signed envelopes (EdDSA, ES256),
bearer authentication and correlated replies from the published contracts.
It carries no audio or video.
"""
import argparse
import asyncio
import base64
import datetime
import json
import pathlib
import re
import ssl
import struct
import sys
import tomllib
import uuid
from contextlib import asynccontextmanager

from aioquic.asyncio import QuicConnectionProtocol
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature, encode_dss_signature

ALPN = 'uctp/2'
PROFILE = 'connect/2'
MAX_FRAME = 1024 * 1024
MAX_REPLIES = 128
MAX_REPLY_BYTES = 2 * 1024 * 1024
MAX_INTEGER = 2 ** 53 - 1
# PKCS#8 up to the 32-byte Ed25519 seed (RFC 8410). Connect appends the public key
# in an older form that `cryptography` refuses, so this client reads the seed itself.
ED25519_PREFIX = bytes.fromhex('300506032b657004220420')
IDENTIFIER = re.compile(r'[A-Za-z0-9._~-]{1,128}')


class ProtocolError(Exception):
    """The server broke the wire contract. The connection is closed."""


class Refused(Exception):
    """The server answered this command with a correlated error."""

    def __init__(self, problem):
        self.problem = problem
        super().__init__(f"{problem.get('code')} {problem.get('category')}/{problem.get('reason')}")


def require(condition):
    if not condition:
        raise ValueError('contract violation')


def canonical(value):
    """RFC 8785 form. Fractions are refused: this client never needs them."""
    if isinstance(value, dict):
        keys = sorted(value, key=lambda key: key.encode('utf-16-be'))
        return b'{' + b','.join(canonical(key) + b':' + canonical(value[key]) for key in keys) + b'}'
    if isinstance(value, list):
        return b'[' + b','.join(map(canonical, value)) + b']'
    if isinstance(value, float) or (type(value) is int and abs(value) > MAX_INTEGER):
        raise ProtocolError('unsupported-number')
    return json.dumps(value, ensure_ascii=False).encode()


def unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ProtocolError('duplicate-key')
    return value


def decode(data):
    try:
        value = json.loads(data.decode(), object_pairs_hook=unique)
        require(isinstance(value, dict) and type(value.get('v')) is int and value['v'] == 2)
        require(isinstance(value.get('payload'), dict) and isinstance(value.get('type'), str))
        require(datetime.datetime.fromisoformat(value['ts']).tzinfo is not None)
        require(IDENTIFIER.fullmatch(value['id']))
        require('in_reply_to' not in value or IDENTIFIER.fullmatch(value['in_reply_to']))
        return value
    except (KeyError, TypeError, ValueError) as error:
        raise ProtocolError('malformed-envelope') from error


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b'=').decode()


def unb64(text):
    return base64.urlsafe_b64decode(text + '=' * (-len(text) % 4))


class Signer:
    def __init__(self, key_id, algorithm, private_key):
        self.key_id, self.algorithm = key_id, algorithm
        if algorithm == 'EdDSA':
            _, prefix, rest = private_key.partition(ED25519_PREFIX)
            require(prefix)
            self.key = ed25519.Ed25519PrivateKey.from_private_bytes(rest[:32])
        else:
            require(algorithm == 'ES256')
            self.key = serialization.load_der_private_key(private_key, None)
            require(isinstance(self.key, ec.EllipticCurvePrivateKey))

    def sign(self, value):
        data = canonical({key: item for key, item in value.items() if key != 'signature'})
        if self.algorithm == 'EdDSA':
            signature = self.key.sign(data)
        else:
            r, s = decode_dss_signature(self.key.sign(data, ec.ECDSA(hashes.SHA256())))
            signature = r.to_bytes(32) + s.to_bytes(32)
        return value | {'signature': {'keyid': self.key_id, 'alg': self.algorithm, 'sig': b64(signature)}}


class Verifier:
    """Checks server envelopes against the pin that you got from trusted setup."""

    def __init__(self, key_id, algorithm, public_key, not_before, expires_at):
        self.key_id, self.algorithm = key_id, algorithm
        self.not_before, self.expires_at = not_before, expires_at
        if algorithm == 'EdDSA':
            self.key = ed25519.Ed25519PublicKey.from_public_bytes(public_key)
        else:
            self.key = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), public_key)

    def check(self, value):
        now = datetime.datetime.now(datetime.timezone.utc)
        sent = datetime.datetime.fromisoformat(value['ts'])
        if not self.not_before <= now < self.expires_at:
            raise ProtocolError('server-key-expired')
        if not datetime.timedelta(seconds=-30) <= now - sent <= datetime.timedelta(seconds=300):
            raise ProtocolError('stale-timestamp')
        try:
            signature = value['signature']
            require(signature['keyid'] == self.key_id and signature['alg'] == self.algorithm)
            raw = unb64(signature['sig'])
            data = canonical({key: item for key, item in value.items() if key != 'signature'})
            if self.algorithm == 'EdDSA':
                self.key.verify(raw, data)
            else:
                require(len(raw) == 64)
                der = encode_dss_signature(int.from_bytes(raw[:32]), int.from_bytes(raw[32:]))
                self.key.verify(der, data, ec.ECDSA(hashes.SHA256()))
        except (InvalidSignature, KeyError, TypeError, ValueError) as error:
            raise ProtocolError('invalid-server-signature') from error


class Client:
    def __init__(self, reader, writer, config, signer, verifier):
        self.reader, self.writer = reader, writer
        self.config, self.signer, self.verifier = config, signer, verifier
        self.timeout = config['timeout_ms'] / 1000
        self.session = None
        self.seen = set()

    def envelope(self, kind, payload, scope=None):
        ts = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='milliseconds')
        return dict(v=2, type=kind, id=f'env_{uuid.uuid4().hex}', ts=ts.replace('+00:00', 'Z'),
                    payload=payload) | (scope or {})

    async def send(self, value):
        data = canonical(value)
        if len(data) > MAX_FRAME:
            raise ValueError('The envelope is larger than 1 MiB')
        self.writer.write(struct.pack('!I', len(data)) + data)
        await self.writer.drain()

    async def receive(self):
        size, = struct.unpack('!I', await self.reader.readexactly(4))
        if not 0 < size <= MAX_FRAME:
            raise ProtocolError('frame-size')
        value = decode(await self.reader.readexactly(size))
        self.verifier.check(value)
        if value['id'] in self.seen:
            raise ProtocolError('repeated-envelope')
        self.seen.add(value['id'])
        return value, size

    async def reply_to(self, value):
        """Read one signed envelope that answers this one."""
        reply, _ = await self.receive()
        if reply.get('in_reply_to') != value['id']:
            raise ProtocolError('unexpected-correlation')
        if reply['type'] == 'error':
            raise Refused(reply['payload'])
        return reply

    async def authenticate(self):
        config = self.config
        async with asyncio.timeout(self.timeout):
            hello = self.envelope('auth.hello', {
                'device': {'id': config['device_id'], 'kind': config['device_kind'],
                           'platform': config['device_platform'], 'sdk_version': 'independent-python/2'},
                'auth_methods': ['bearer'], 'application_profiles': [PROFILE]})
            await self.send(hello)
            challenge = await self.reply_to(hello)
            offered = challenge['payload']
            if (challenge['type'] != 'auth.challenge' or 'bearer' not in offered.get('accepted_methods', [])
                    or PROFILE not in offered.get('server_capabilities', {}).get('application_profiles', [])):
                raise ProtocolError('unsupported-profile')
            response = self.signer.sign(self.envelope(
                'auth.response', {'method': 'bearer', 'credential': config['credential']},
                {'in_reply_to': challenge['id']}))
            await self.send(response)
            session = await self.reply_to(response)
            if (session['type'] != 'auth.session' or session['payload'].get('application_profile') != PROFILE
                    or session['payload'].get('identity_id') != config['identity_id']):
                raise ProtocolError('unexpected-session')
            self.session = session['payload']

    async def command(self, kind, payload, **scope):
        """Send one signed command. Return its envelopes up to and including the ack."""
        request = self.signer.sign(self.envelope(kind, payload, scope))
        total, replies = 0, []
        async with asyncio.timeout(self.timeout):
            await self.send(request)
            while True:
                reply, size = await self.receive()
                if reply.get('in_reply_to') != request['id']:
                    raise ProtocolError('unexpected-correlation')
                total += size
                replies.append(reply)
                if len(replies) > MAX_REPLIES or total > MAX_REPLY_BYTES:
                    raise ProtocolError('reply-limit')
                if reply['type'] == 'error':
                    raise Refused(reply['payload'])
                if reply['type'] == 'ack':
                    return replies


@asynccontextmanager
async def open_quic(address, configuration):
    """Like aioquic's `connect`, but also works on a computer without IPv6."""
    transport, peer = await asyncio.get_running_loop().create_datagram_endpoint(
        lambda: QuicConnectionProtocol(QuicConnection(configuration=configuration)),
        local_addr=('::' if ':' in address[0] else '0.0.0.0', 0))
    try:
        peer.connect(address)
        await peer.wait_connected()
        yield peer
    finally:
        peer.close()
        await peer.wait_closed()
        transport.close()


@asynccontextmanager
async def open_client(path):
    path = pathlib.Path(path)
    config = tomllib.loads(path.read_text())

    def asset(name):
        return (path.parent / config[name]).read_bytes()

    signer = Signer(config['signing_key_id'], config['signing_algorithm'], asset('signing_private_key'))
    verifier = Verifier(config['server_key_id'], config['server_algorithm'], asset('server_public_key'),
                        *(datetime.datetime.fromisoformat(config[name])
                          for name in ('server_key_not_before', 'server_key_expires_at')))
    trust = asset('trust_certificate')
    if not trust.startswith(b'-----BEGIN'):
        trust = ssl.DER_cert_to_PEM_cert(trust).encode()
    quic = QuicConfiguration(is_client=True, alpn_protocols=[ALPN], server_name=config['server_name'],
                             idle_timeout=30, max_datagram_frame_size=65536)
    quic.load_verify_locations(cadata=trust)
    host, _, port = config['endpoint'].rpartition(':')
    async with open_quic((host.strip('[]'), int(port)), quic) as peer:
        reader, writer = await peer.create_stream()
        client = Client(reader, writer, config, signer, verifier)
        await client.authenticate()
        yield client


async def run(path):
    """Read {"type", "payload", "scope"} lines on stdin. Print one result line for each."""
    async with open_client(path) as client:
        print(json.dumps({'ready': {'profile': PROFILE, 'identity_id': client.session['identity_id']}}), flush=True)
        while line := await asyncio.to_thread(sys.stdin.readline):
            request = json.loads(line)
            try:
                replies = await client.command(request['type'], request['payload'], **request.get('scope', {}))
                print(json.dumps({'Ok': replies}, ensure_ascii=False), flush=True)
            except Refused as refusal:
                print(json.dumps({'Err': refusal.problem}, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--config', required=True, help='client.toml from connect issue, or a file from connect init')
    asyncio.run(run(parser.parse_args().config))
