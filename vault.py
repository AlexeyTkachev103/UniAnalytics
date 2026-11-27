"""Encrypted, versioned local credentials; runtime callers already hold the unlocked key."""

import base64
import copy
import fcntl
import json
import os
import secrets
import tempfile
from contextlib import contextmanager
from pathlib import Path

from argon2 import PasswordHasher
from argon2.exceptions import VerificationError
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.argon2 import Argon2id

HASHER = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=2)


def valid_password(value):
    return bool(value) and not any(ord(c) < 32 or ord(c) == 127 for c in value)


def encode(value):
    return base64.b64encode(value).decode('ascii')


def decode(value):
    return base64.b64decode(value, validate=True)


def random_password():
    return secrets.token_urlsafe(36)


def derive(password, salt):
    return Argon2id(salt=salt, length=32, iterations=3, lanes=2, memory_cost=65536).derive(password.encode())


def encrypt(key, value, context):
    nonce = secrets.token_bytes(12)
    return encode(nonce + AESGCM(key).encrypt(nonce, value, context))


def decrypt(key, value, context):
    raw = decode(value)
    return AESGCM(key).decrypt(raw[:12], raw[12:], context)


def write_atomic(path, value, mode=0o600):
    path = Path(path)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), mode)
            stream.write(value)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


class Vault:
    def __init__(self, path):
        self.path = Path(path)

    @contextmanager
    def lock(self):
        with self.path.with_suffix('.lock').open('a') as stream:
            os.fchmod(stream.fileno(), 0o600)
            fcntl.flock(stream, fcntl.LOCK_EX)
            yield

    def envelope(self):
        doc = json.loads(self.path.read_bytes())
        if doc['version'] != 1:
            raise ValueError('Unsupported vault version')
        return doc

    def save(self, doc, key, payload):
        doc = copy.copy(doc)
        doc['payload'] = encrypt(key, json.dumps(payload).encode(), b'unianalytics-payload-v1')
        write_atomic(self.path, json.dumps(doc).encode())

    @staticmethod
    def wrap(password, key):
        if not valid_password(password):
            raise ValueError('The master password must not be empty or contain control characters.')
        salt = secrets.token_bytes(16)
        return dict(version=1, salt=encode(salt), verifier=HASHER.hash(password),
                    key=encrypt(derive(password, salt), key, b'unianalytics-key-v1'))

    def create(self, password):
        key = secrets.token_bytes(32)
        payload = {
            'db': {name: random_password() for name in ('metadata', 'analytics-admin', 'loader', 'reader')},
            'airflow_service': random_password(),
            'airflow_fernet': base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
            'airflow_jwt': random_password(), 'airflow_web': random_password(),
            'sources': {}, 'db_revision': 0, 'auth_revision': random_password(),
        }
        with self.lock():
            if self.path.exists():
                raise ValueError('The deployment already has a vault.')
            self.save(self.wrap(password, key), key, payload)
        return key

    def unlock(self, password):
        doc = self.envelope()
        try:
            key = decrypt(derive(password, decode(doc['salt'])), doc['key'], b'unianalytics-key-v1')
            self.data(key, doc)
            return key
        except InvalidTag:
            raise ValueError('Incorrect master password or damaged vault.') from None

    def data(self, key, doc=None):
        if doc is None:
            doc = self.envelope()
        return json.loads(decrypt(key, doc['payload'], b'unianalytics-payload-v1'))

    def verify(self, password, doc=None):
        try:
            return valid_password(password) and HASHER.verify((doc or self.envelope())['verifier'], password)
        except VerificationError:
            return False

    def update(self, key, change):
        with self.lock():
            doc = self.envelope()
            data = self.data(key, doc)
            change(data)
            self.save(doc, key, data)

    def change_password(self, key, old, new):
        with self.lock():
            doc = self.envelope()
            if not self.verify(old, doc):
                raise ValueError('Incorrect current master password.')
            data = self.data(key, doc)
            data['auth_revision'] = random_password()
            self.save(self.wrap(new, key), key, data)
