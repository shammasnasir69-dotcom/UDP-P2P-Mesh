"""
encryption.py - authenticated encryption for every UDP packet
==============================================================

All peers share one secret (passphrase). From it a 256-bit key is derived
(PBKDF2-HMAC-SHA256) and every packet payload is protected with AES-256-GCM:

  * confidentiality - chat messages, file manifests, chunk fragments,
                      replica updates, heartbeats and LEAVE notices are
                      unreadable on the wire;
  * integrity       - any modification of payload OR header is detected;
  * authenticity    - a peer without the secret cannot inject, spoof a
                      sender, or fake a LEAVE message (its packets are
                      silently dropped).

The 14-byte packet header (version, type, sender id, sequence number,   
length) stays readable but is bound to the ciphertext as GCM "associated
data", so it cannot be altered without detection.

Wire layout of an encrypted payload:  nonce (12 B) | ciphertext | tag (16 B)
=> 28 bytes of overhead per packet (file fragments stay < 1100 B in total,
below the typical 1500 B Ethernet MTU).

Usage
-----
    import encryption
    encryption.configure("my group secret")   # once, at start-up
    blob = encryption.encrypt(b"hello", aad=b"header")
    encryption.decrypt(blob, aad=b"header")   # -> b"hello" or ValueError

protocol.create_packet()/parse_packet() call this module automatically, so
no other code needs to deal with encryption.

Limitations (by design of a shared-secret scheme)
-------------------------------------------------
  * Anyone who knows the secret can read and impersonate any peer.
  * No forward secrecy; replayed old packets are not rejected at this layer
    (chat ordering and chunk hashes already tolerate duplicates).
  * Only data IN TRANSIT is encrypted; chunks stored on disk are plaintext.
"""

import hashlib
import os
import threading

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.exceptions import InvalidTag
except ImportError as _error:          # pragma: no cover
    raise ImportError(
        "The 'cryptography' package is required for encryption. "
        "Install it with:  pip install cryptography"
    ) from _error

NONCE_SIZE = 12
TAG_SIZE = 16
OVERHEAD = NONCE_SIZE + TAG_SIZE

_KDF_SALT = b"UDP-P2P-Mesh/v1/key-derivation"
_KDF_ROUNDS = 200_000

_lock = threading.Lock()
_aead = None


def derive_key(passphrase: str) -> bytes:
    """Derive the 256-bit AES key from a passphrase."""
    if not passphrase:
        raise ValueError("Encryption secret must not be empty.")

    return hashlib.pbkdf2_hmac(
        "sha256",
        passphrase.encode("utf-8"),
        _KDF_SALT,
        _KDF_ROUNDS,
        dklen=32
    )


def configure(passphrase: str) -> None:
    """Enable encryption for this process using *passphrase*."""
    global _aead

    key = derive_key(passphrase)

    with _lock:
        _aead = AESGCM(key)


def disable() -> None:
    """Turn encryption off (plaintext mode; mainly for tests)."""
    global _aead

    with _lock:
        _aead = None


def is_enabled() -> bool:
    return _aead is not None


def encrypt(plaintext: bytes, aad: bytes = b"") -> bytes:
    """Return nonce | ciphertext | tag. *aad* is authenticated, not hidden."""
    aead = _aead

    if aead is None:
        raise RuntimeError("Encryption is not configured.")

    nonce = os.urandom(NONCE_SIZE)

    return nonce + aead.encrypt(nonce, plaintext, aad)


def decrypt(blob: bytes, aad: bytes = b"") -> bytes:
    """Verify and decrypt *blob*; raise ValueError if it is not authentic."""
    aead = _aead

    if aead is None:
        raise RuntimeError("Encryption is not configured.")

    if len(blob) < OVERHEAD:
        raise ValueError("Encrypted payload too short")

    nonce, body = blob[:NONCE_SIZE], blob[NONCE_SIZE:]

    try:
        return aead.decrypt(nonce, body, aad)
    except InvalidTag:
        raise ValueError("Packet failed authentication (wrong key or tampered)")
