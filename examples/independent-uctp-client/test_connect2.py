"""Signing, hostile replies and implementation independence of the connect/2 client."""
import ast
import datetime
import json
import pathlib
import unittest

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519

import connect2
from connect2 import Client, ProtocolError, Refused, Signer, Verifier, canonical, decode

NOW = datetime.datetime.now(datetime.timezone.utc)
DAY = datetime.timedelta(days=1)


def pair(algorithm):
    key = ed25519.Ed25519PrivateKey.generate() if algorithm == 'EdDSA' else ec.generate_private_key(ec.SECP256R1())
    private = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                serialization.NoEncryption())
    if algorithm == 'EdDSA':
        public = key.public_key().public_bytes_raw()
    else:
        public = key.public_key().public_bytes(serialization.Encoding.X962,
                                               serialization.PublicFormat.UncompressedPoint)
    return Signer('server', algorithm, private), Verifier('server', algorithm, public, NOW - DAY, NOW + DAY)


class Wire(unittest.TestCase):
    def test_canonical_json_follows_rfc_8785(self):
        # Key order from the RFC 8785 example: UTF-16 code units, not code points.
        value = {'\u20ac': 1, '\r': 2, '\ufb33': 3, '1': 4, '\U0001f600': 5, '\x80': 6, '\xf6': 7}
        self.assertEqual(list(json.loads(canonical(value)).values()), [2, 4, 6, 7, 1, 5, 3])
        self.assertEqual(canonical({'b': '\n\x0f"\\/é', 'a': [True, None, 5]}),
                         '{"a":[true,null,5],"b":"\\n\\u000f\\"\\\\/é"}'.encode())
        for number in (1.5, 2 ** 53):
            with self.assertRaises(ProtocolError):
                canonical(number)

    def test_bad_envelopes_are_refused(self):
        good = {'v': 2, 'type': 'ack', 'id': 'a', 'ts': '2026-12-27T12:00:00Z', 'payload': {}}
        self.assertEqual(decode(json.dumps(good).encode()), good)
        for patch in ({'v': 1}, {'v': True}, {'id': 'bad\n'}, {'ts': '2026-12-27T12:00:00'},
                      {'payload': None}, {'in_reply_to': 'x' * 129}):
            with self.subTest(patch=patch), self.assertRaises(ProtocolError):
                decode(json.dumps(good | patch).encode())
        for data in (b'{"v":2,"v":2}', b'\xff', b'[]'):
            with self.assertRaises(ProtocolError):
                decode(data)

    def test_only_the_pinned_server_key_is_accepted(self):
        for algorithm in ('EdDSA', 'ES256'):
            signer, verifier = pair(algorithm)
            value = signer.sign({'id': 'a', 'ts': NOW.isoformat(), 'payload': {'text': 'é'}})
            verifier.check(value)
            other = pair(algorithm)[0].sign(value)
            stale = signer.sign({'id': 'a', 'ts': (NOW - DAY).isoformat(), 'payload': {}})
            unsigned = {key: item for key, item in value.items() if key != 'signature'}
            for bad in (value | {'payload': {}}, other, stale, unsigned):
                with self.subTest(algorithm=algorithm, bad=bad), self.assertRaises(ProtocolError):
                    verifier.check(bad)

    def test_the_client_uses_no_connect_code(self):
        tree = ast.parse(pathlib.Path(connect2.__file__).read_text())
        imported = {name.split('.')[0] for node in ast.walk(tree) if isinstance(node, (ast.Import, ast.ImportFrom))
                    for name in ([node.module] if isinstance(node, ast.ImportFrom) else [n.name for n in node.names])}
        self.assertEqual(imported & {'connect_sdk', 'ctypes', 'subprocess'}, set())
        self.assertEqual({name for name in imported if name not in __import__('sys').stdlib_module_names},
                         {'aioquic', 'cryptography'})


class HostileServer(unittest.IsolatedAsyncioTestCase):
    def client(self, *replies):
        config = dict(timeout_ms=1000, device_id='d', device_kind='desktop', device_platform='test',
                      credential='private', identity_id='me')
        client = Client(None, None, config, pair('EdDSA')[0], None)
        client.sent, queue = [], list(replies)

        async def send(value):
            client.sent.append(value)

        async def receive():
            reply = {'id': 'r', 'in_reply_to': client.sent[-1]['id'], 'payload': {}} | queue.pop(0)
            return reply, 10
        client.send, client.receive = send, receive
        return client

    async def test_the_credential_is_not_sent_without_the_profile(self):
        client = self.client({'type': 'auth.challenge', 'payload': {'accepted_methods': ['bearer']}})
        with self.assertRaises(ProtocolError):
            await client.authenticate()
        self.assertEqual([value['type'] for value in client.sent], ['auth.hello'])

    async def test_replies_for_another_request_are_refused(self):
        client = self.client({'type': 'ack', 'in_reply_to': 'other'})
        with self.assertRaises(ProtocolError):
            await client.command('conversation.list', {})

    async def test_an_error_keeps_its_problem(self):
        problem = {'code': 409, 'category': 'conflict', 'reason': 'operation_conflict'}
        client = self.client({'type': 'error', 'payload': problem})
        with self.assertRaises(Refused) as refused:
            await client.command('conversation.create', {}, operation_id='same')
        self.assertEqual(refused.exception.problem, problem)

    async def test_a_reply_without_end_is_refused(self):
        client = self.client(*[{'type': 'message.send'}] * 129)
        with self.assertRaises(ProtocolError):
            await client.command('message.history', {})


if __name__ == '__main__':
    unittest.main()
