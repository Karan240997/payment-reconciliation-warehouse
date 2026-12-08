import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from recon.processor_statement import TEST_ISSUER_KEYS, check_signed_statement


class SignedBookTest(unittest.TestCase):
    def test_published_book(self):
        base = Path(__file__).resolve().parents[1] / 'evidence/statements/mesa-book'
        for batch, amount in [('mesa-EUR-01', 3352171), ('mesa-EUR-02', 3724902)]:
            result = check_signed_statement(base.with_suffix('.json'), base.with_suffix('.sig'),
                                            (batch, 'mesa', 'EUR'), amount)
            self.assertEqual((result['status'], result['entries']), ('contract_match', 2))

    def test_signature_schema_and_financial_controls(self):
        private = Ed25519PrivateKey.generate()
        other = Ed25519PrivateKey.generate()
        target = ('A', 'simulator', 'USD')
        row = dict(batch='A', processor='simulator', currency='USD', deposit_minor=123)
        sibling = {**row, 'batch': 'B'}
        book = dict(issuer='simulator', entries=[row, sibling])
        with (TemporaryDirectory() as tmp,
              patch.dict(TEST_ISSUER_KEYS, simulator=((1, private.public_key().public_bytes_raw().hex()),))):
            data = Path(tmp) / "book.json"
            sig = Path(tmp) / "book.sig"

            def check(document, signing_key=private, *, change_bytes=False):
                payload = json.dumps(document).encode() if isinstance(document, dict) else document
                sig.write_text(signing_key.sign(payload).hex())
                data.write_bytes(payload + (b' ' if change_bytes else b''))
                return check_signed_statement(data, sig, target, 123)['status']

            self.assertEqual(check(book), 'contract_match')
            self.assertEqual(check(book, other), 'statement_signature_invalid')
            self.assertEqual(check(book, change_bytes=True), 'statement_signature_invalid')
            self.assertEqual(check({**book, 'issuer': 'wrong'}), 'statement_issuer_mismatch')
            self.assertEqual(check({**book, 'entries': [row, {**sibling, 'processor': 'wrong'}]}),
                             'statement_issuer_mismatch')
            self.assertEqual(check({**book, 'entries': [row, sibling, sibling]}), 'duplicate_statement_scope')
            self.assertEqual(check({**book, 'entries': [sibling]}), 'statement_scope_mismatch')
            self.assertEqual(check({**book, 'entries': [{**row, 'deposit_minor': 124}]}),
                             'statement_deposit_mismatch')
            self.assertEqual(check({**book, 'entries': [row, {**sibling, 'deposit_minor': True}]}),
                             'invalid_statement')
            self.assertEqual(check(b'{"issuer":"bad","issuer":"simulator","entries":[]}'), 'invalid_statement')
            sig.write_bytes(b'bad encoding \xff')
            self.assertEqual(check_signed_statement(data, sig, target, 123)['status'], 'statement_signature_invalid')
            self.assertEqual(check_signed_statement(data, sig, ('A', 'unknown', 'USD'), 123)['status'],
                             'unknown_statement_issuer')

    def test_published_rotation_requires_the_expected_key_epoch(self):
        folder = Path(__file__).resolve().parents[1] / 'evidence/statements'
        scope = ('mesa-EUR-01', 'mesa', 'EUR')
        for name, version, wrong in [('mesa-book', 1, 2), ('mesa-book-v2', 2, 1)]:
            with self.subTest(name=name):
                files = (folder / f'{name}.json', folder / f'{name}.sig')
                good = check_signed_statement(*files, scope, 3352171, expected_version=version)
                self.assertEqual(good['status'], 'contract_match')
                self.assertEqual(check_signed_statement(*files, scope, 3352171, expected_version=wrong)['status'],
                                 'statement_signature_invalid')
        self.assertEqual(check_signed_statement(folder / 'mesa-book-v2.json', folder / 'mesa-book-v2.sig',
                                                scope, 3352171, expected_version=3)['status'],
                         'statement_version_mismatch')

    def test_version_is_strict_and_authenticated(self):
        key = Ed25519PrivateKey.generate()
        row = dict(batch='B', processor='test', currency='EUR', deposit_minor=10)
        pin = key.public_key().public_bytes_raw().hex()
        with TemporaryDirectory() as folder, patch.dict(TEST_ISSUER_KEYS, test=((2, pin),)):
            path, sig = Path(folder) / 'book', Path(folder) / 'signature'
            for version in (True, 2.0, '2', -1, 1, 3, 2):
                payload = json.dumps(dict(issuer='test', entries=[row], version=version)).encode()
                path.write_bytes(payload)
                sig.write_text(key.sign(payload).hex())
                result = check_signed_statement(path, sig, ('B', 'test', 'EUR'), 10, expected_version=2)
                expected = 'contract_match' if type(version) is int and version == 2 else 'statement_version_mismatch'
                self.assertEqual(result['status'], expected)
