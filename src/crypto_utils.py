from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives import serialization
import hashlib
import json
from pathlib import Path


def generate_keypair():
    sk = ed25519.Ed25519PrivateKey.generate()
    pk = sk.public_key()
    return sk, pk


def serialize_private_key(sk) -> bytes:
    return sk.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def serialize_public_key(pk) -> bytes:
    return pk.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )


def load_private_key(pem: bytes):
    return serialization.load_pem_private_key(pem, password=None)


def load_public_key(pem: bytes):
    return serialization.load_pem_public_key(pem)


def sign(sk, message: bytes) -> bytes:
    return sk.sign(message)


def verify(pk, message: bytes, signature: bytes) -> bool:
    try:
        pk.verify(signature, message)
        return True
    except Exception:
        return False


def digest_obj(obj) -> bytes:
    """Compute SHA256 digest of a JSON-serializable object with stable key ordering."""
    data = json.dumps(obj, sort_keys=True).encode()
    return hashlib.sha256(data).digest()


def sign_digest(sk, obj) -> bytes:
    d = digest_obj(obj)
    return sk.sign(d)


def verify_digest(pk, obj, signature: bytes) -> bool:
    d = digest_obj(obj)
    return verify(pk, d, signature)


def save_keypair(sk, pk, prefix: str):
    Path(prefix).parent.mkdir(parents=True, exist_ok=True)
    with open(f"{prefix}_sk.pem", 'wb') as f:
        f.write(serialize_private_key(sk))
    with open(f"{prefix}_pk.pem", 'wb') as f:
        f.write(serialize_public_key(pk))


def load_keypair(prefix: str):
    sk = None
    pk = None
    try:
        with open(f"{prefix}_sk.pem", 'rb') as f:
            sk = load_private_key(f.read())
    except Exception:
        sk = None
    try:
        with open(f"{prefix}_pk.pem", 'rb') as f:
            pk = load_public_key(f.read())
    except Exception:
        pk = None
    return sk, pk
