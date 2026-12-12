#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
BSX Orderbook Scraper - Self-contained

Connects directly to Particl P2P (SMSG), Nostr relays, and the SimpleX
#bsx group, decrypts BSX offers, and outputs orderbook as JSON.

NO particld. NO BasicSwap. NO blockchain sync.

Usage:
    python scraper.py --auto --duration 15 -o orderbook.json

Requirements:
    pip install coincurve pycryptodome
"""

import argparse
import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import random
import re
import socket
import struct
import sys
import threading
import time
from enum import IntEnum

from coincurve.keys import PublicKey, PrivateKey
from Crypto.Cipher import AES

# Local P2P framework (copied from BasicSwap test framework)
from p2p.messages import (
    NODE_NETWORK, NODE_WITNESS, NODE_SMSG,
    ser_string, deser_string,
    msg_verack, msg_pong, msg_headers,
    msg_smsgPing, msg_smsgPong, msg_smsgInv, msg_smsgMsg,
)
from p2p.p2p import P2PInterface, NetworkThread, MESSAGEMAP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("BSXScraper")

# ============================================================================
# Constants
# ============================================================================

# BSX shared network key (all nodes use this to encrypt/decrypt offers)
NETWORK_KEY_WIF = "7sW2UEcHXvuqEjkpE5mD584zRaQYs6WXYohue4jLFZPTvMSxwvgs"
PARTICL_MAINNET_PORT = 51738
# mainnet-seed.particl.io is a static Cloudflare record. It answers with the
# seeder hosts, and those hosts refuse port 51738. The other published names
# (dnsseed.tecnovert.net, dnsseed-mainnet.particl.io, mainnet.particl.io,
# dnsseed-mainnet.particl.community) do not resolve. BOOTSTRAP_PEERS are
# nodes that were accepting 51738 on 4 Dec 2026; candidate_peers shuffles
# them in with whatever the seed still returns.
DNS_SEEDS = [
    "mainnet-seed.particl.io",
]
BOOTSTRAP_PEERS = [
    "156.38.157.186",
    "104.248.38.233",
    "88.99.144.120",
    "136.243.106.253",
    "95.216.25.123",
    "65.21.142.40",
    "77.42.114.45",
    "167.114.119.46",
    "207.244.247.40",
    "66.175.223.9",
    "89.116.70.200",
    "217.154.93.20",
]
DNS_RESOLVE_TIMEOUT = 2.0
SMSG_HDR_LEN = 108
SMSG_ID_LEN = 28
# Keep this many timestamped snapshot files + manifest.json. Older files are
# deleted so GitHub Pages is not asked to rebuild tens of thousands of JSONs.
HISTORY_KEEP = 200


class MessageTypes(IntEnum):
    OFFER = 1
    BID = 2
    BID_ACCEPT = 3
    XMR_OFFER = 4
    XMR_BID_FL = 5
    XMR_BID_SPLIT = 6
    XMR_BID_ACCEPT_LF = 7
    XMR_BID_TXN_SIGS_FL = 8
    XMR_BID_LOCK_SPEND_TX_LF = 9
    XMR_BID_LOCK_RELEASE_LF = 10
    OFFER_REVOKE = 11
    ADS_BID_LF = 12
    ADS_BID_ACCEPT_FL = 13


# Friendly labels for the message-type counter in stats.
MESSAGE_TYPE_LABELS = {
    MessageTypes.OFFER: "offer",
    MessageTypes.BID: "bid",
    MessageTypes.BID_ACCEPT: "bid_accept",
    MessageTypes.XMR_OFFER: "xmr_offer",
    MessageTypes.XMR_BID_FL: "xmr_bid",
    MessageTypes.XMR_BID_SPLIT: "xmr_bid_split",
    MessageTypes.XMR_BID_ACCEPT_LF: "xmr_bid_accept",
    MessageTypes.XMR_BID_TXN_SIGS_FL: "xmr_bid_txn_sigs",
    MessageTypes.XMR_BID_LOCK_SPEND_TX_LF: "xmr_lock_spend",
    MessageTypes.XMR_BID_LOCK_RELEASE_LF: "xmr_lock_release",
    MessageTypes.OFFER_REVOKE: "offer_revoke",
    MessageTypes.ADS_BID_LF: "ads_bid",
    MessageTypes.ADS_BID_ACCEPT_FL: "ads_bid_accept",
}


# Coin ID -> ticker (from BasicSwap chainparams)
COIN_TICKERS = {
    1: "PART", 2: "BTC", 3: "LTC", 4: "DCR", 5: "NMC",
    6: "XMR", 7: "PART_BLIND", 8: "PART_ANON", 9: "WOW",
    11: "PIVX", 12: "DASH", 13: "FIRO", 14: "NAV",
    15: "LTC_MWEB", 17: "BCH", 18: "DOGE",
    # Draft basicswap PR 882 (not on master yet): EVM coins.
    19: "ETH", 20: "USDT0_STABLE", 21: "USDC_ARC",
}

# Coin decimal places. Most are 8 (BTC-style); XMR uses 12, WOW uses 11.
# Mirrors basicswap/chainparams.py (XMR_COIN = 10**12, WOW_COIN = 10**11).
COIN_DECIMALS = {6: 12, 9: 11}
DEFAULT_DECIMALS = 8

# Offer acceptance rules mirrored from BasicSwap (basicswap.py processOffer,
# validateOfferAmounts, validateOfferValidTime and each coin's mainnet
# chainparams). A BasicSwap node drops an offer that fails any of these, so a
# user could never take it and it must not count towards the published book.
# Keep in sync with basicswap/interface/*/chainparams.py.
MIN_OFFER_VALID_S = 10 * 60
MAX_OFFER_VALID_S = 48 * 60 * 60
# The SMSG timestamp comes from the sender. Anything further ahead than this is
# a broken client (some write milliseconds), and such an offer would otherwise
# never expire.
MAX_FUTURE_SKEW_S = 5 * 60
_C8 = 10 ** 8
# coin id -> (min amount, max amount) in the coin's integer units.
COIN_AMOUNT_LIMITS = {
    1: (_C8, 10_000_000 * _C8),                 # PART
    2: (_C8 // 2000, 10_000_000 * _C8),         # BTC  0.0005
    3: (_C8 // 100, 10_000_000 * _C8),          # LTC  0.01
    4: (_C8 // 100, 10_000_000 * _C8),          # DCR  0.01
    5: (_C8, 10_000_000 * _C8),                 # NMC
    6: (10 ** 12 // 1000, 10_000_000 * 10 ** 12),  # XMR 0.001
    7: (_C8, 10_000_000 * _C8),                 # PART_BLIND
    8: (_C8, 10_000_000 * _C8),                 # PART_ANON
    9: (10 ** 11, 10_000_000 * 10 ** 11),       # WOW  1
    11: (_C8, 10_000_000 * _C8),                # PIVX
    12: (_C8 // 100, 10_000_000 * _C8),         # DASH 0.01
    13: (_C8, 10_000_000 * _C8),                # FIRO
    15: (_C8 // 100, 10_000_000 * _C8),         # LTC_MWEB 0.01
    17: (_C8 // 1000, 10_000_000 * _C8),        # BCH  0.001
    18: (_C8, 10_000_000 * _C8),                # DOGE
    19: (_C8 // 200, 10 * _C8),                 # ETH  0.005 .. 10
    20: (_C8, 15_000 * _C8),                    # USDT0_STABLE 1 .. 15000
    21: (_C8, 15_000 * _C8),                    # USDC_ARC 1 .. 15000
}


def offer_reject_reason(o: dict, now: int):
    """Why a BasicSwap node would refuse this offer, or None if it is valid.

    Works on the offer dicts the listener builds and on offers read back from
    a previously published orderbook.json.
    """
    cf, ct = o.get("coin_from_id"), o.get("coin_to_id")
    if type(cf) is not int or type(ct) is not int:
        return "bad_coin_id"
    if cf not in COIN_TICKERS or ct not in COIN_TICKERS:
        return "unknown_coin"
    if cf not in COIN_AMOUNT_LIMITS or ct not in COIN_AMOUNT_LIMITS:
        return "unsupported_coin"
    if cf == ct:
        return "same_coin"
    tv = o.get("time_valid")
    if type(tv) is not int or not MIN_OFFER_VALID_S <= tv <= MAX_OFFER_VALID_S:
        return "time_valid_out_of_range"
    ts = o.get("timestamp")
    if type(ts) is not int or ts <= 0 or ts > now + MAX_FUTURE_SKEW_S:
        return "bad_timestamp"
    af, at, mb = o.get("amount_from"), o.get("amount_to"), o.get("min_bid_amount", 0)
    if type(af) is not int or type(at) is not int:
        return "bad_amount"
    lo, hi = COIN_AMOUNT_LIMITS[cf]
    if not lo <= af <= hi:
        return "amount_from_out_of_range"
    lo, hi = COIN_AMOUNT_LIMITS[ct]
    if not lo <= at <= hi:
        return "amount_to_out_of_range"
    if type(mb) is int and af < mb:
        return "amount_below_min_bid"
    return None


def human_rate(amount_from: int, amount_to: int, coin_from: int, coin_to: int) -> float:
    """Price of one whole coin_from in whole coin_to."""
    if not amount_from:
        return 0.0
    df = COIN_DECIMALS.get(coin_from, DEFAULT_DECIMALS)
    dt = COIN_DECIMALS.get(coin_to, DEFAULT_DECIMALS)
    return (amount_to / 10 ** dt) / (amount_from / 10 ** df)

KNOWN_MESSAGE_NETS = ("smsg", "nostr", "simplex")

# Published tickers are either a known coin or "?123" for an unknown integer id.
# Anything else (HTML, paths, quotes) is not a coin and must not be published.
_TICKER_RE = re.compile(r"^(?:[A-Z][A-Z0-9_]{0,15}|\?[0-9]{1,18})$")


def valid_ticker(value) -> bool:
    if not isinstance(value, str) or not _TICKER_RE.fullmatch(value):
        return False
    if value.startswith("?"):
        return True
    return value in COIN_TICKERS.values()


def unknown_coin_report(offers) -> tuple[list[int], int]:
    """Coin ids in the published book that have no ticker in COIN_TICKERS.

    Returns (sorted ids, number of offers that use at least one of them).
    """
    ids: set[int] = set()
    offer_n = 0
    for offer in offers or []:
        touched = False
        for key in ("coin_from_id", "coin_to_id"):
            cid = offer.get(key)
            if type(cid) is int and cid not in COIN_TICKERS:
                ids.add(cid)
                touched = True
        if touched:
            offer_n += 1
    return sorted(ids), offer_n


def publishable_proof_address(value) -> str:
    """Keep a plain address. Drop HTML and other text so it cannot be published."""
    if not isinstance(value, str) or not value or len(value) > 120:
        return ""
    if any(c in value for c in '<>"\'& \t\r\n'):
        return ""
    return value


def apply_proof_policy(offer: dict) -> None:
    """Never publish the address text. has_proof is true only for a plain address."""
    kept = publishable_proof_address(offer.get("proof_address", ""))
    if kept:
        offer["has_proof"] = True
    elif "has_proof" not in offer:
        offer["has_proof"] = False
    else:
        offer["has_proof"] = bool(offer.get("has_proof"))
    offer["proof_address"] = ""


# ============================================================================
# Crypto utilities (inlined from basicswap/util/smsg.py)
# ============================================================================


def sha256(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def ripemd160(data: bytes) -> bytes:
    return hashlib.new("ripemd160", data).digest()


def hash160(data: bytes) -> bytes:
    return ripemd160(sha256(data))


def aes_decrypt(ciphertext: bytes, key: bytes, iv: bytes) -> bytes:
    cipher = AES.new(key, AES.MODE_CBC, iv)
    plaintext = cipher.decrypt(ciphertext)
    # PKCS7 unpad with validation: pad byte must be 1..16 and all pad bytes equal.
    # The MAC is checked before decrypt, so a failure here means corrupt data;
    # raising (instead of silently mis-slicing) routes it to parse_errors.
    if not plaintext:
        raise ValueError("Empty plaintext")
    pad_len = plaintext[-1]
    if pad_len < 1 or pad_len > 16 or pad_len > len(plaintext):
        raise ValueError("Bad PKCS7 padding length")
    if plaintext[-pad_len:] != bytes([pad_len]) * pad_len:
        raise ValueError("Bad PKCS7 padding bytes")
    return plaintext[:-pad_len]


def smsg_get_timestamp(msg: bytes) -> int:
    return int.from_bytes(msg[11:19], byteorder="little")


def smsg_get_id(msg: bytes) -> bytes:
    ts = int.from_bytes(msg[11:19], byteorder="little")
    return ts.to_bytes(8, byteorder="big") + ripemd160(msg[8:])


def legacy_to_canonical_id(mid_hex: str) -> str:
    """Convert a message id written by pre-fix scrapers (timestamp prefix kept in
    little-endian wire order) to the canonical big-endian form by reversing the
    first 8 bytes. Applied to an already-canonical id it yields an id that matches
    nothing, so callers can safely try both forms."""
    try:
        b = bytes.fromhex(mid_hex)
    except ValueError:
        return mid_hex
    if len(b) != SMSG_ID_LEN:
        return mid_hex
    return (b[:8][::-1] + b[8:]).hex()


B58_ALPHABET = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def pkh_to_address(version_and_hash: bytes) -> str:
    """Convert version byte + 20-byte pubkey hash to base58check address."""
    checksum = hashlib.sha256(hashlib.sha256(version_and_hash).digest()).digest()[:4]
    data = version_and_hash + checksum
    n = int.from_bytes(data, "big")
    result = b""
    while n > 0:
        n, r = divmod(n, 58)
        result = B58_ALPHABET[r:r + 1] + result
    for b in data:
        if b == 0:
            result = b"1" + result
        else:
            break
    return result.decode("ascii")


# Particl shares Bitcoin's signed-message magic (src/util/message.cpp).
BITCOIN_MESSAGE_MAGIC = b"Bitcoin Signed Message:\n"


def ser_compact_size(n: int) -> bytes:
    if n < 253:
        return n.to_bytes(1, "little")
    if n <= 0xFFFF:
        return b"\xfd" + n.to_bytes(2, "little")
    if n <= 0xFFFFFFFF:
        return b"\xfe" + n.to_bytes(4, "little")
    return b"\xff" + n.to_bytes(8, "little")


def signed_message_hash(message: bytes) -> bytes:
    data = (ser_compact_size(len(BITCOIN_MESSAGE_MAGIC)) + BITCOIN_MESSAGE_MAGIC
            + ser_compact_size(len(message)) + message)
    return sha256(sha256(data))


def verify_signed_message(address: str, message: str, signature: bytes) -> bool:
    """Verify a Bitcoin-style compact signed message against a Particl P2PKH address,
    without an RPC node (mirrors Particl's verifymessage). Used to check that an
    OfferRevokeMessage signature over "<offer_msg_id>_revoke" was produced by the
    offer's addr_from, as basicswap.processOfferRevoke does."""
    if not address or len(signature) != 65:
        return False
    header = signature[0]
    if header < 27 or header > 34:  # 27-30 uncompressed, 31-34 compressed P2PKH
        return False
    recid = (header - 27) & 3
    compressed = header >= 31
    try:
        pub = PublicKey.from_signature_and_message(
            signature[1:] + bytes([recid]),
            signed_message_hash(message.encode("ascii")),
            hasher=None,
        )
    except Exception:
        return False
    pkh = hash160(pub.format(compressed=compressed))
    return pkh_to_address(b"\x38" + pkh) == address


def smsg_decrypt(privkey: bytes, encrypted_message: bytes) -> dict:
    """Decrypt an SMSG message. Returns dict with hex payload, timestamp, etc."""
    assert len(encrypted_message) > SMSG_HDR_LEN
    smsg_ts = int.from_bytes(encrypted_message[11:19], byteorder="little")
    smsg_iv = encrypted_message[23:39]
    R = encrypted_message[39:72]
    mac = encrypted_message[72:104]
    ct_len = int.from_bytes(encrypted_message[104:108], byteorder="little")
    ciphertext = encrypted_message[108:]
    assert len(ciphertext) == ct_len

    # ECDH shared secret -> SHA-512 -> key_e (encryption) + key_m (MAC)
    p = PrivateKey(privkey).ecdh(R)
    H = hashlib.sha512(p).digest()
    key_e, key_m = H[:32], H[32:]

    # Verify MAC
    m = hmac.new(key_m, digestmod="SHA256")
    m.update(smsg_ts.to_bytes(8, byteorder="little"))
    m.update(smsg_iv)
    m.update(ciphertext)
    assert mac == m.digest()  # MAC mismatch = not encrypted to our key

    plaintext = aes_decrypt(ciphertext, key_e, smsg_iv)

    # Parse plaintext header
    ofs = 0
    if plaintext[0] == 249:  # payload format version 2
        assert plaintext[1] == 0  # no compression
        ofs += 1
    ofs += 1  # version byte
    pkh_from = plaintext[ofs:ofs + 20]; ofs += 20
    signature = plaintext[ofs:ofs + 65]; ofs += 65
    ofs += 4  # payload length
    payload = plaintext[ofs:]

    # Convert 20-byte pubkey hash to Particl address (base58check, version 0x38)
    addr_from = pkh_to_address(b"\x38" + pkh_from)

    return {"hex": payload.hex(), "sent": smsg_ts,
            "msgid": smsg_get_id(encrypted_message).hex(),
            "addr_from": addr_from}


# ============================================================================
# Protobuf parser (inlined from basicswap/messages_npb.py + util/integer.py)
# ============================================================================


def decode_varint(b: bytes, offset: int = 0):
    i, num_bytes = 0, 0
    while True:
        c = b[offset + num_bytes]
        i += (c & 0x7F) << (num_bytes * 7)
        num_bytes += 1
        if not c & 0x80:
            break
        if num_bytes > 8:
            raise ValueError("Too many bytes")
    return i, num_bytes


def _pb_take(b: bytes, offset: int, wire_type: int):
    """Read one protobuf value. Returns (value, new_offset), or None for a wire
    type this parser cannot skip (fixed32/fixed64)."""
    if wire_type == 0:
        val, lv = decode_varint(b, offset)
        return val, offset + lv
    if wire_type == 2:
        flen, lv = decode_varint(b, offset)
        offset += lv
        return b[offset:offset + flen], offset + flen
    return None


def _parse_protobuf(obj, b: bytes) -> None:
    """Fill obj from a protobuf payload using obj._map = {field: (name, wire_type)}.

    A known field sent with the wrong wire type is skipped, not stored. Coin ids
    are varints; a length-delimited blob in that slot (seen on Nostr as an HTML
    payload) must not land in the offer dict, where it breaks json.dumps.
    """
    o = 0
    while o < len(b):
        tag, lv = decode_varint(b, o)
        o += lv
        wire_type = tag & 7
        spec = obj._map.get(tag >> 3)
        if spec is None or spec[1] != wire_type:
            taken = _pb_take(b, o, wire_type)
            if taken is None:
                break
            _, o = taken
            continue
        taken = _pb_take(b, o, wire_type)
        if taken is None:
            break
        setattr(obj, spec[0], taken[0])
        o = taken[1]


class OfferMessage:
    """Minimal protobuf-like parser for BSX OfferMessage."""
    _map = {
        1: ("protocol_version", 0), 2: ("coin_from", 0), 3: ("coin_to", 0),
        4: ("amount_from", 0), 5: ("amount_to", 0), 6: ("min_bid_amount", 0),
        7: ("time_valid", 0), 8: ("lock_type", 0), 9: ("lock_value", 0),
        10: ("swap_type", 0), 11: ("proof_address", 2), 12: ("proof_signature", 2),
        13: ("pkhash_seller", 2), 14: ("secret_hash", 2),
        15: ("fee_rate_from", 0), 16: ("fee_rate_to", 0),
        17: ("amount_negotiable", 0), 18: ("rate_negotiable", 0),
        19: ("proof_utxos", 2), 20: ("auto_accept_type", 0),
        21: ("message_nets", 2),
    }

    def from_bytes(self, b: bytes):
        _parse_protobuf(self, b)


class BidMessage:
    """Minimal protobuf-like parser for BSX BidMessage; we only need offer_msg_id
    so the orderbook can attach bid_count to each offer."""
    _map = {
        1: ("protocol_version", 0), 2: ("offer_msg_id", 2),
        3: ("time_valid", 0), 4: ("amount", 0),
        5: ("pkhash_buyer", 2), 6: ("proof_address", 2),
        7: ("proof_signature", 2), 8: ("proof_utxos", 2),
        9: ("amount_to", 0), 10: ("rate", 0),
    }

    def from_bytes(self, b: bytes):
        _parse_protobuf(self, b)


class OfferRevokeMessage:
    """Minimal parser for BSX OfferRevokeMessage; we only need offer_msg_id so the
    orderbook can drop offers the maker has explicitly revoked. Mirrors basicswap's
    messages_npb.OfferRevokeMessage (fields 1=offer_msg_id, 2=signature)."""
    _map = {1: ("offer_msg_id", 2), 2: ("signature", 2)}

    def from_bytes(self, b: bytes):
        _parse_protobuf(self, b)


# ============================================================================
# SMSG Protocol Messages (wire format implementations)
# ============================================================================


class msg_smsgShow_impl:
    __slots__ = ("bucket_times",)
    msgtype = b"smsgShow"

    def __init__(self, bucket_times=None):
        self.bucket_times = bucket_times or []

    def serialize(self):
        r = len(self.bucket_times).to_bytes(4, "little")
        for bt in self.bucket_times:
            r += bt.to_bytes(8, "little")
        return ser_string(r)

    def deserialize(self, f):
        data = deser_string(f)
        self.bucket_times = []
        for i in range(0, len(data), 8):
            self.bucket_times.append(int.from_bytes(data[i:i+8], "little"))

    def __repr__(self):
        return f"msg_smsgShow(buckets={len(self.bucket_times)})"


class msg_smsgHave_impl:
    __slots__ = ("bucket_time", "msg_hashes")
    msgtype = b"smsgHave"

    def __init__(self):
        self.bucket_time = 0
        self.msg_hashes = []

    def serialize(self):
        r = self.bucket_time.to_bytes(8, "little")
        for mh in self.msg_hashes:
            r += mh
        return ser_string(r)

    def deserialize(self, f):
        data = deser_string(f)
        if len(data) < 8:
            return
        self.bucket_time = int.from_bytes(data[0:8], "little")
        self.msg_hashes = []
        ofs = 8
        while ofs + SMSG_ID_LEN <= len(data):
            self.msg_hashes.append(data[ofs:ofs + SMSG_ID_LEN])
            ofs += SMSG_ID_LEN

    def __repr__(self):
        return f"msg_smsgHave(bucket={self.bucket_time}, msgs={len(self.msg_hashes)})"


class msg_smsgWant_impl:
    __slots__ = ("bucket_time", "msg_hashes")
    msgtype = b"smsgWant"

    def __init__(self, bucket_time=0, msg_hashes=None):
        self.bucket_time = bucket_time
        self.msg_hashes = msg_hashes or []

    def serialize(self):
        r = self.bucket_time.to_bytes(8, "little")
        for mh in self.msg_hashes:
            r += mh
        return ser_string(r)

    def deserialize(self, f):
        data = deser_string(f)
        if len(data) < 8:
            return
        self.bucket_time = int.from_bytes(data[0:8], "little")
        self.msg_hashes = []
        ofs = 8
        while ofs + SMSG_ID_LEN <= len(data):
            self.msg_hashes.append(data[ofs:ofs + SMSG_ID_LEN])
            ofs += SMSG_ID_LEN

    def __repr__(self):
        return f"msg_smsgWant(bucket={self.bucket_time}, msgs={len(self.msg_hashes)})"


# ============================================================================
# Helper functions
# ============================================================================


def decode_wif_privkey(wif: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    n = 0
    for c in wif:
        n = n * 58 + alphabet.index(c)
    return n.to_bytes(38, byteorder="big")[1:33]


def getaddrinfo_timeout(host, port, timeout=DNS_RESOLVE_TIMEOUT):
    """getaddrinfo with a hard deadline so a SERVFAIL seed cannot stall the scrape."""
    box = []

    def worker():
        try:
            box.append(socket.getaddrinfo(
                host, port, socket.AF_UNSPEC, socket.SOCK_STREAM))
        except Exception as e:
            box.append(e)

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    t.join(timeout)
    if not box:
        raise socket.gaierror(socket.EAI_AGAIN, f"DNS timed out after {timeout}s")
    if isinstance(box[0], Exception):
        raise box[0]
    return box[0]


def resolve_peers(timeout=DNS_RESOLVE_TIMEOUT) -> list:
    """Unique (ip, port) from DNS seeds. SOCK_STREAM only; shuffled; parallel."""
    peers = []
    seen = set()
    lock = threading.Lock()

    def resolve_one(seed):
        try:
            infos = getaddrinfo_timeout(seed, PARTICL_MAINNET_PORT, timeout=timeout)
            added = 0
            with lock:
                for info in infos:
                    ip = info[4][0]
                    port = info[4][1] if len(info[4]) > 1 else PARTICL_MAINNET_PORT
                    key = (ip, port)
                    if key in seen:
                        continue
                    seen.add(key)
                    peers.append(key)
                    added += 1
            if added:
                log.info(f"Resolved {added} unique peer(s) from {seed}")
        except Exception as e:
            log.warning(f"Failed to resolve {seed}: {e}")

    threads = [threading.Thread(target=resolve_one, args=(seed,), daemon=True)
               for seed in DNS_SEEDS]
    for t in threads:
        t.start()
    deadline = time.monotonic() + timeout + 0.5
    for t in threads:
        t.join(max(0.05, deadline - time.monotonic()))
    random.shuffle(peers)
    return peers


def candidate_peers(timeout=DNS_RESOLVE_TIMEOUT) -> list:
    """DNS results plus bootstrap nodes. Shuffled so a dead seed is not first."""
    peers = resolve_peers(timeout=timeout)
    seen = set(peers)
    for ip in BOOTSTRAP_PEERS:
        key = (ip, PARTICL_MAINNET_PORT)
        if key not in seen:
            seen.add(key)
            peers.append(key)
    random.shuffle(peers)
    return peers


def peer_tcp_reachable(host, port, timeout=1.5) -> bool:
    """Fail-fast TCP check so refused peers skip the 8s P2P wait."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError as e:
        err = e.errno or type(e).__name__
        log.warning(f"  {host}:{port} unreachable ({err})")
        return False


def scrape_had_traffic(stats) -> bool:
    """True if SMSG, Nostr, or SimpleX produced usable scrape traffic."""
    if not stats:
        return False
    return (stats.get("msgs_received", 0) > 0
            or stats.get("nostr_offers", 0) > 0
            or stats.get("simplex_offers", 0) > 0)


def format_amount(amount: int, coin_id: int) -> str:
    decimals = COIN_DECIMALS.get(coin_id, DEFAULT_DECIMALS)
    return f"{amount / (10 ** decimals):.{decimals}f}"


def parse_message_nets(raw) -> list:
    """Decode OfferMessage.message_nets ('smsg,nostr' / 'b.simplex') to known names."""
    if raw is None:
        return []
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("ascii")
        except UnicodeDecodeError:
            return []
    if not isinstance(raw, str) or not raw.strip():
        return []
    out = []
    for part in raw.split(","):
        name = part.strip().lower()
        if name.startswith("b."):
            name = name[2:]
        if name in KNOWN_MESSAGE_NETS and name not in out:
            out.append(name)
    return out


def decode_message_nets_field(raw) -> str:
    if raw is None:
        return ""
    if isinstance(raw, (bytes, bytearray)):
        try:
            return raw.decode("ascii")
        except UnicodeDecodeError:
            return ""
    return str(raw) if raw else ""


def normalize_seen_on(seen) -> list:
    if not isinstance(seen, list) or not seen:
        return ["smsg"]
    out = []
    for name in seen:
        if name in KNOWN_MESSAGE_NETS and name not in out:
            out.append(name)
    return out or ["smsg"]


def write_text_atomic(path: str, text: str) -> None:
    """Write via a temp file + os.replace so readers (CI, the site, other runs)
    never observe a truncated file if we crash mid-write."""
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w") as f:
        f.write(text)
    os.replace(tmp, path)


def write_json_atomic(path: str, obj) -> None:
    write_text_atomic(path, json.dumps(obj, indent=2))


def offer_is_live(o: dict, now: int) -> bool:
    return (o.get("timestamp", 0) + o.get("time_valid", 0)) > now


# Repost matching (see BSXOfferListener.get_orderbook_dict). Size and rate may
# drift this much between a maker's reposts.
REPOST_TOLERANCE = 0.05
# A repost may go out this long after the copy it replaces has expired.
REPOST_GRACE_S = 5 * 60
# Fields a maker's node fills from its own settings. Two offers from different
# addresses that agree on all of these, on the exact size and on the rate are
# the same AMM template, not two makers.
REPOST_FINGERPRINT = (
    "coin_from", "coin_to", "amount_from", "min_bid_amount", "time_valid",
    "swap_type", "lock_type", "lock_value", "protocol_version",
    "amount_negotiable", "rate_negotiable", "auto_accept_type", "message_nets",
)


def _near(a, b, tol: float = REPOST_TOLERANCE) -> bool:
    a, b = a or 0, b or 0
    if a == b:
        return True
    if not a or not b:
        return False
    return abs(a - b) / max(abs(a), abs(b)) <= tol


def is_repost(old: dict, new: dict) -> bool:
    """True when `new` replaces `old` (timing is checked by link_reposts)."""
    if old.get("coin_from") != new.get("coin_from") or old.get("coin_to") != new.get("coin_to"):
        return False
    if not _near(old.get("rate"), new.get("rate")):
        return False
    addr = old.get("addr_from")
    if addr and addr == new.get("addr_from"):
        return _near(old.get("amount_from"), new.get("amount_from"))
    return all(old.get(k) is not None and old.get(k) == new.get(k)
               for k in REPOST_FINGERPRINT)


def link_reposts(offers: list, now: int) -> set:
    """Set "repost_of" on every offer that replaces an earlier one and return
    the msg ids of live offers that a live later repost supersedes."""
    by_pair = {}
    for o in offers:
        o.pop("repost_of", None)
        by_pair.setdefault((o.get("coin_from"), o.get("coin_to")), []).append(o)
    superseded = set()
    for grp in by_pair.values():
        grp.sort(key=lambda o: (o.get("timestamp", 0), o.get("msg_id", "")))
        for i, new in enumerate(grp):
            new_ts = new.get("timestamp", 0)
            for old in reversed(grp[:i]):
                old_ts = old.get("timestamp", 0)
                if old_ts >= new_ts:
                    continue
                if new_ts > old_ts + old.get("time_valid", 0) + REPOST_GRACE_S:
                    continue
                if is_repost(old, new):
                    new["repost_of"] = old.get("msg_id")
                    if offer_is_live(old, now) and offer_is_live(new, now):
                        superseded.add(old.get("msg_id"))
                    break
    return superseded


def lookup_by_offer_id(mapping: dict, mid_hex: str):
    """Look up an offer-id-keyed dict trying both the canonical id and the
    byte-swapped legacy form (pre-fix scrapers stored the timestamp prefix in
    wire order). Returns (value, matched_key) or (None, None)."""
    if not mapping or not mid_hex:
        return None, None
    for candidate in (mid_hex, legacy_to_canonical_id(mid_hex)):
        if candidate in mapping:
            return mapping[candidate], candidate
    return None, None


# ============================================================================
# BSX Offer Listener
# ============================================================================


class BSXOfferListener(P2PInterface):
    def __init__(self, network_privkey: bytes):
        super().__init__()
        self.is_part = True
        self.network_privkey = network_privkey
        self.offers = {}
        self.seen_msg_ids = set()
        self.inv_buckets = {}
        # Stats: "decrypt_errors" is kept for backward compat = not_for_us + parse_errors.
        # not_for_us = SMSGs encrypted to other recipients (not BSX) - normal background traffic.
        # parse_errors = decrypted OK but offer payload failed to parse - actual failures.
        # message_type_counts = histogram of decoded payload type bytes.
        # revokes_seen/matched/orphan diagnose why revokes do or don't drop offers:
        # orphan = revoke whose offer we never saw this run (offer expired/aged out).
        # buckets_requested/haves_received/wants_sent expose SMSG sync progress so a
        # too-short --duration is visible in the health file instead of silent.
        self.stats = {"msgs_received": 0, "msgs_decrypted": 0,
                      "offers_parsed": 0, "decrypt_errors": 0,
                      "not_for_us": 0, "parse_errors": 0,
                      "message_type_counts": {},
                      "revokes_seen": 0,
                      "buckets_requested": 0, "haves_received": 0,
                      "wants_sent": 0,
                      "offers_merged_from_previous": 0,
                      "nostr_relays_ok": 0, "nostr_relays_failed": 0,
                      "nostr_events": 0, "nostr_offers": 0,
                      "simplex_ok": 0, "simplex_messages": 0,
                      "simplex_offers": 0,
                      "relay_msgs_decrypted": 0,
                      "offers_rejected": {}}
        # msg ids of offers refused by offer_reject_reason, so an offer seen on
        # several transports is counted once; unknown coin id -> offer count.
        self.rejected_msg_ids = set()
        self.unknown_coin_counts = {}
        # Revoke ids received in this run (revoke_requests also holds the ones
        # loaded from --state-file), for the orphan count.
        self.run_revoke_ids = set()
        # SMSG callbacks run on the P2P thread; Nostr workers are extra threads.
        self._lock = threading.Lock()
        # Map of offer_msg_id -> count of bid messages observed for it.
        self.bid_counts = {}
        # Map of offer_msg_id -> list of decoded bid dicts (amount, amount_to, rate, time_valid,
        # sent). Lets the orderbook expose the highest *active* open bid per offer, which takers
        # care about more than the raw count.
        self.bids_per_offer = {}
        # Offer ids considered revoked without further checks (manual/test override).
        self.revoked_offer_ids = set()
        # Map of offer_msg_id -> revoke signature from OFFER_REVOKE messages. Verified
        # lazily in get_orderbook_dict (the offer's addr_from may not be known yet when
        # the revoke arrives); only offers with a valid maker signature are dropped.
        self.revoke_requests = {}
        # Track most-recent BSX message timestamp seen, surfaced in JSON for liveness.
        self.last_bsx_msg_ts = 0
        # Wall-clock time we last received any SMSG payload; drives --idle-exit.
        self.last_recv_monotime = time.monotonic()

    def on_version(self, msg):
        self.send_message(msg_verack())

    def on_verack(self, msg):
        log.info("P2P handshake complete")

    def on_ping(self, msg):
        self.send_message(msg_pong(msg.nonce))

    def on_getheaders(self, msg):
        self.send_message(msg_headers())

    def on_smsgPing(self, msg):
        log.info("SMSG handshake complete")
        self.send_message(msg_smsgPong(1))

    def on_smsgPong(self, msg):
        pass

    def on_smsgInv(self, msg):
        data = msg.data
        if len(data) < 4:
            return
        num_entries = int.from_bytes(data[0:4], "little")
        new_buckets = []
        for i in range(num_entries):
            ofs = 4 + i * 16
            if ofs + 16 > len(data):
                break
            bt = int.from_bytes(data[ofs:ofs+8], "little")
            bh = data[ofs+12:ofs+16]
            if bt not in self.inv_buckets or self.inv_buckets[bt] != bh:
                self.inv_buckets[bt] = bh
                new_buckets.append(bt)
        if new_buckets:
            log.info(f"Requesting {len(new_buckets)} buckets")
            self.stats["buckets_requested"] += len(new_buckets)
            self.send_message(msg_smsgShow_impl(bucket_times=new_buckets))

    def on_smsgHave(self, msg):
        bt = msg.bucket_time
        self.stats["haves_received"] += 1
        hashes = [h for h in msg.msg_hashes if h.hex() not in self.seen_msg_ids]
        if hashes:
            log.info(f"Requesting {len(hashes)} messages from bucket")
            self.stats["wants_sent"] += len(hashes)
            self.send_message(msg_smsgWant_impl(bucket_time=bt, msg_hashes=hashes))

    def on_smsgShow(self, msg):
        pass

    def on_smsgWant(self, msg):
        pass

    def on_smsgMsg(self, msg):
        self._process_smsg_data(msg.data)

    def on_smsgIgnore(self, msg):
        pass

    def on_smsgDisabled(self, msg):
        log.warning("Peer has SMSG disabled")


    def _process_smsg_data(self, data: bytes):
        self.last_recv_monotime = time.monotonic()
        ofs = 0
        while ofs < len(data):
            if ofs + SMSG_HDR_LEN > len(data):
                break
            ct_len = int.from_bytes(data[ofs + 104:ofs + 108], "little")
            msg_len = SMSG_HDR_LEN + ct_len
            if ofs + msg_len > len(data):
                break
            smsg_msg = data[ofs:ofs + msg_len]
            ofs += msg_len
            with self._lock:
                self.stats["msgs_received"] += 1
                msg_id = smsg_get_id(smsg_msg).hex()
                self.seen_msg_ids.add(msg_id)

            try:
                result = smsg_decrypt(self.network_privkey, smsg_msg)
            except AssertionError:
                # MAC mismatch = SMSG was encrypted to a different recipient pubkey
                # (private chat or other app), not addressed to BSX. Not really an error.
                with self._lock:
                    self.stats["not_for_us"] += 1
                    self.stats["decrypt_errors"] += 1
                continue
            except Exception:
                with self._lock:
                    self.stats["parse_errors"] += 1
                    self.stats["decrypt_errors"] += 1
                continue

            with self._lock:
                self.stats["msgs_decrypted"] += 1
                try:
                    self._ingest_decrypted(result, msg_id, seen_on=["smsg"])
                except Exception:
                    self.stats["parse_errors"] += 1

        log.info(f"  Processed batch: {self.stats['offers_parsed']} offers, "
                 f"{self.stats['msgs_decrypted']} decrypted, "
                 f"{self.stats['msgs_received']} total")

    def ingest_smsg_bytes(self, smsg_msg: bytes, seen_on) -> bool:
        """Decrypt one SMSG envelope and ingest it. Used by the Nostr path."""
        if len(smsg_msg) < SMSG_HDR_LEN:
            return False
        msg_id = smsg_get_id(smsg_msg).hex()
        with self._lock:
            if msg_id in self.seen_msg_ids and seen_on == ["smsg"]:
                return False
            self.seen_msg_ids.add(msg_id)
        try:
            result = smsg_decrypt(self.network_privkey, smsg_msg)
        except AssertionError:
            # Relay envelopes are not SMSG network traffic; keep them out of
            # not_for_us so msgs_decrypted + not_for_us matches msgs_received.
            with self._lock:
                self.stats["relay_not_for_us"] = self.stats.get("relay_not_for_us", 0) + 1
            return False
        except Exception:
            with self._lock:
                self.stats["parse_errors"] += 1
                self.stats["decrypt_errors"] += 1
            return False
        with self._lock:
            # Relay envelopes are not SMSG network traffic: keep them out of
            # msgs_decrypted so it never exceeds msgs_received.
            self.stats["relay_msgs_decrypted"] = self.stats.get("relay_msgs_decrypted", 0) + 1
            try:
                return self._ingest_decrypted(result, msg_id, seen_on=seen_on)
            except Exception:
                self.stats["parse_errors"] += 1
                return False

    def ingest_nostr_event(self, event: dict) -> bool:
        from nostr_scrape import (
            BSX_NOSTR_KIND, DEFAULT_NOSTR_TAG,
            event_has_tag, event_tag_value, verify_event,
        )
        if event.get("kind") != BSX_NOSTR_KIND:
            return False
        if not event_has_tag(event, "t", DEFAULT_NOSTR_TAG):
            return False
        expiration = event_tag_value(event, "expiration")
        if expiration is not None:
            try:
                if int(expiration) < time.time():
                    return False
            except ValueError:
                return False
        if not verify_event(event):
            with self._lock:
                self.stats["nostr_verify_fail"] = self.stats.get("nostr_verify_fail", 0) + 1
            return False
        try:
            raw = base64.b64decode(event["content"], validate=False)
        except Exception:
            return False
        if not self.ingest_smsg_bytes(raw, seen_on=["nostr"]):
            return False
        with self._lock:
            self.stats["nostr_offers"] = self.stats.get("nostr_offers", 0) + 1
        return True

    def ingest_simplex_smsg(self, smsg_msg: bytes) -> bool:
        if not self.ingest_smsg_bytes(smsg_msg, seen_on=["simplex"]):
            return False
        with self._lock:
            self.stats["simplex_offers"] = self.stats.get("simplex_offers", 0) + 1
        return True

    def _ingest_decrypted(self, result: dict, msg_id: str, seen_on) -> bool:
        payload_hex = result["hex"]
        msg_type = int(payload_hex[:2], 16)
        label = MESSAGE_TYPE_LABELS.get(msg_type, f"type_{msg_type}")
        self.stats["message_type_counts"][label] = (
            self.stats["message_type_counts"].get(label, 0) + 1
        )
        self.last_bsx_msg_ts = result.get("sent", self.last_bsx_msg_ts)
        if msg_type == MessageTypes.BID:
            try:
                bid_data = bytes.fromhex(payload_hex[2:])
                bm = BidMessage(); bm.from_bytes(bid_data)
                oid = getattr(bm, "offer_msg_id", b"")
                if isinstance(oid, (bytes, bytearray)) and oid:
                    oid_hex = oid.hex()
                    self.bid_counts[oid_hex] = self.bid_counts.get(oid_hex, 0) + 1
                    self.bids_per_offer.setdefault(oid_hex, []).append({
                        "amount": int(getattr(bm, "amount", 0) or 0),
                        "amount_to": int(getattr(bm, "amount_to", 0) or 0),
                        "rate": int(getattr(bm, "rate", 0) or 0),
                        "time_valid": int(getattr(bm, "time_valid", 0) or 0),
                        "sent": int(result.get("sent", 0) or 0),
                    })
            except Exception:
                pass
            return False
        if msg_type == MessageTypes.OFFER_REVOKE:
            self.stats["revokes_seen"] += 1
            try:
                rev_data = bytes.fromhex(payload_hex[2:])
                rm = OfferRevokeMessage(); rm.from_bytes(rev_data)
                oid = getattr(rm, "offer_msg_id", b"")
                sig = getattr(rm, "signature", b"")
                if isinstance(oid, (bytes, bytearray)) and oid:
                    self.revoke_requests[oid.hex()] = (
                        bytes(sig) if isinstance(sig, (bytes, bytearray)) else b""
                    )
                    self.run_revoke_ids.add(oid.hex())
            except Exception:
                pass
            return False
        if msg_type != MessageTypes.OFFER:
            return False
        msg_data = bytes.fromhex(payload_hex[2:])
        offer = OfferMessage()
        offer.from_bytes(msg_data)
        coin_from = getattr(offer, "coin_from", None)
        coin_to = getattr(offer, "coin_to", None)
        if type(coin_from) is not int or type(coin_to) is not int:
            # Coin ids are protobuf varints. A length-delimited value here is not a
            # ticker — publishing it (or its raw bytes) breaks json.dumps.
            log.warning(f"  drop offer {msg_id[:16]}: coin id is not an integer")
            return False
        ticker_from = COIN_TICKERS.get(coin_from, f"?{coin_from}")
        ticker_to = COIN_TICKERS.get(coin_to, f"?{coin_to}")
        if not valid_ticker(ticker_from) or not valid_ticker(ticker_to):
            log.warning(f"  drop offer {msg_id[:16]}: coin ticker is not publishable")
            return False
        amount_from = getattr(offer, "amount_from", 0)
        amount_to = getattr(offer, "amount_to", 0)
        min_bid = getattr(offer, "min_bid_amount", 0)
        reason = offer_reject_reason({
            "coin_from_id": coin_from, "coin_to_id": coin_to,
            "amount_from": amount_from, "amount_to": amount_to,
            "min_bid_amount": min_bid,
            "time_valid": getattr(offer, "time_valid", 0),
            "timestamp": result.get("sent", 0),
        }, int(time.time()))
        if reason:
            self._count_rejected(msg_id, reason, coin_from, coin_to)
            return False
        proof_addr_raw = getattr(offer, "proof_address", b"")
        proof_addr = ""
        if isinstance(proof_addr_raw, (bytes, bytearray)) and proof_addr_raw:
            try:
                proof_addr = proof_addr_raw.decode("ascii")
            except UnicodeDecodeError:
                proof_addr = ""
        nets_raw = decode_message_nets_field(getattr(offer, "message_nets", b""))
        offer_dict = {
            "msg_id": msg_id,
            "timestamp": result.get("sent", 0),
            "protocol_version": getattr(offer, "protocol_version", 0),
            "coin_from": ticker_from,
            "coin_to": ticker_to,
            "coin_from_id": coin_from,
            "coin_to_id": coin_to,
            "amount_from": amount_from,
            "amount_to": amount_to,
            "amount_from_str": format_amount(amount_from, coin_from),
            "amount_to_str": format_amount(amount_to, coin_to),
            "min_bid_amount": min_bid,
            "min_bid_amount_str": format_amount(min_bid, coin_from),
            "swap_type": getattr(offer, "swap_type", 0),
            "lock_type": getattr(offer, "lock_type", 0),
            "lock_value": getattr(offer, "lock_value", 0),
            "fee_rate_from": getattr(offer, "fee_rate_from", 0),
            "fee_rate_to": getattr(offer, "fee_rate_to", 0),
            "amount_negotiable": bool(getattr(offer, "amount_negotiable", 0)),
            "rate_negotiable": bool(getattr(offer, "rate_negotiable", 0)),
            "auto_accept_type": getattr(offer, "auto_accept_type", 0),
            "time_valid": getattr(offer, "time_valid", 0),
            "rate": human_rate(amount_from, amount_to, coin_from, coin_to),
            "proof_address": proof_addr,
            "has_proof": False,
            "addr_from": result.get("addr_from", ""),
            "message_nets": nets_raw,
            "networks": parse_message_nets(nets_raw),
            "seen_on": list(seen_on),
        }
        apply_proof_policy(offer_dict)
        existing = self.offers.get(msg_id)
        if existing:
            merged = list(existing.get("seen_on") or [])
            new_net = False
            for n in seen_on:
                if n not in merged:
                    merged.append(n)
                    new_net = True
            existing["seen_on"] = merged
            if nets_raw and not existing.get("message_nets"):
                existing["message_nets"] = nets_raw
                existing["networks"] = parse_message_nets(nets_raw)
            return new_net
        self.offers[msg_id] = offer_dict
        self.stats["offers_parsed"] += 1
        via = "+".join(seen_on)
        log.info(f"  OFFER [{via}]: {ticker_from}->{ticker_to} "
                 f"amt={format_amount(amount_from, coin_from)} "
                 f"id={msg_id[:16]}...")
        return True

    def _count_rejected(self, msg_id: str, reason: str, coin_from=None, coin_to=None) -> None:
        """Record an offer refused by offer_reject_reason once per msg id.
        Callers hold self._lock (or run single-threaded, as merge does)."""
        rejected = self.__dict__.setdefault("rejected_msg_ids", set())
        if msg_id in rejected:
            return
        rejected.add(msg_id)
        counts = self.stats.setdefault("offers_rejected", {})
        counts[reason] = counts.get(reason, 0) + 1
        if reason == "unknown_coin":
            unknown = self.__dict__.setdefault("unknown_coin_counts", {})
            for cid in (coin_from, coin_to):
                if type(cid) is int and cid not in COIN_TICKERS:
                    unknown[cid] = unknown.get(cid, 0) + 1
        log.info(f"  reject offer {msg_id[:16]}: {reason}")

    def get_orderbook_dict(self, anonymize_makers: bool = False,
                           drop_expired: bool = False) -> dict:
        now = int(time.time())
        # Tolerate listeners constructed without going through __init__ (test fixtures).
        revoked = getattr(self, "revoked_offer_ids", set()) or set()
        revoke_requests = getattr(self, "revoke_requests", {}) or {}
        bids_per_offer = getattr(self, "bids_per_offer", {}) or {}
        bid_counts = getattr(self, "bid_counts", {}) or {}
        offers = []
        revoked_dropped = 0
        revokes_invalid_sig = 0
        matched_revoke_ids = set()
        for o in self.offers.values():
            mid = o.get("msg_id", "")
            if mid in revoked:
                revoked_dropped += 1
                continue
            # Look the revoke up under both the canonical id and the byte-swapped
            # legacy form, so offers carried over from pre-fix snapshots still match.
            sig, matched_key = lookup_by_offer_id(revoke_requests, mid)
            if sig is not None:
                matched_revoke_ids.add(matched_key)
                # Honour the revoke only if its signature over "<offer_msg_id>_revoke"
                # verifies against the offer's maker address (as basicswap does).
                # BasicSwap signs the canonical id, so try that form first.
                if any(verify_signed_message(o.get("addr_from", ""), c + "_revoke", sig)
                       for c in dict.fromkeys([mid, legacy_to_canonical_id(mid)])):
                    revoked_dropped += 1
                    continue
                revokes_invalid_sig += 1
            if drop_expired and (o.get("timestamp", 0) + o.get("time_valid", 0)) <= now:
                continue
            if not valid_ticker(o.get("coin_from")) or not valid_ticker(o.get("coin_to")):
                continue
            o2 = dict(o)
            apply_proof_policy(o2)
            o2["message_nets"] = o2.get("message_nets") or ""
            o2["networks"] = parse_message_nets(o2["message_nets"])
            o2["seen_on"] = normalize_seen_on(o2.get("seen_on"))
            # Attach observed bid count for this offer (defaults to 0 when no BIDs seen).
            bc, _ = lookup_by_offer_id(bid_counts, mid)
            o2["bid_count"] = bc or 0
            # Compute the highest *active* open bid (max amount_to, the side the maker receives).
            # Active = sent + time_valid > now. Falls back to None if no live bids.
            best, active_n = None, 0
            offer_bids, _ = lookup_by_offer_id(bids_per_offer, mid)
            for bd in offer_bids or []:
                exp = bd["sent"] + bd["time_valid"]
                if exp <= now:
                    continue
                active_n += 1
                if best is None or bd["amount_to"] > best["amount_to"]:
                    best = {**bd, "expires_in_s": exp - now}
            if best is not None:
                cf, ct = o2.get("coin_from_id"), o2.get("coin_to_id")
                o2["highest_bid"] = {
                    "amount": best["amount"],
                    "amount_to": best["amount_to"],
                    "amount_str": format_amount(best["amount"], cf) if cf else "",
                    "amount_to_str": format_amount(best["amount_to"], ct) if ct else "",
                    "expires_in_s": best["expires_in_s"],
                    "active_bid_count": active_n,
                }
            else:
                o2["highest_bid"] = None
            if anonymize_makers and o2.get("addr_from"):
                a = o2["addr_from"]
                # Keep first 4 / last 4 of the base58 address; preserves uniqueness signal
                # without publishing the full identifier.
                o2["addr_from"] = (a[:4] + "…" + a[-4:]) if len(a) > 9 else a
            offers.append(o2)
        # Link maker reposts. BasicSwap's AMM (scripts/createoffers.py) keeps one
        # live offer per template: it posts a replacement every few minutes,
        # often slightly repriced, and revokes the copy it replaces. Every post
        # has a new SMSG id and, with the AMM's "auto" address mode, a new
        # addr_from too. When the revoke is missed (short scrape window, CI
        # outage) two or three live copies of the same offer coexist and the
        # book double counts it. See link_reposts for the matching rules. Live
        # offers that have a later repost are dropped from the book; the rest
        # keep "repost_of" so the new-offer count can skip them.
        superseded_ids = link_reposts(offers, now)
        if superseded_ids:
            offers = [o for o in offers if o.get("msg_id") not in superseded_ids]
        self.stats["reposts_collapsed"] = len(superseded_ids)

        live = [o for o in offers if offer_is_live(o, now)]
        live_addresses = len({o.get("addr_from", "") for o in live if o.get("addr_from")})
        unique_pairs = len({
            tuple(sorted([o.get("coin_from", ""), o.get("coin_to", "")]))
            for o in live if o.get("coin_from") and o.get("coin_to")
        })
        new_24h = sum(1 for o in offers
                      if o.get("timestamp", 0) >= now - 86400 and not o.get("repost_of"))
        # Record how many offers were suppressed so /health and the UI can show coverage.
        self.stats["revoked_offers_dropped"] = revoked_dropped
        self.stats["revokes_invalid_sig"] = revokes_invalid_sig
        # Revoke audit for revokes received in this run: matched = found their
        # offer in this book; orphan = their offer was never seen (already
        # expired or aged out of the SMSG buckets). Revokes loaded from the
        # state file are reported separately as revokes_persisted.
        run_revokes = getattr(self, "run_revoke_ids", None)
        if run_revokes is None:
            run_revokes = set(revoke_requests)
        self.stats["revokes_matched_offer"] = len(matched_revoke_ids & run_revokes)
        self.stats["revokes_orphan"] = len(run_revokes - matched_revoke_ids)
        self.stats["revokes_persisted"] = len(revoke_requests)
        return {
            "timestamp": now,
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(now)),
            "num_offers": len(offers),
            "active_offers": len(live),
            # BasicSwap gives each offer its own SMSG address by default, so this
            # counts addresses, not makers.
            "live_addresses": live_addresses,
            "unique_pairs": unique_pairs,
            "new_offers_24h": new_24h,
            "last_bsx_msg_ts": self.last_bsx_msg_ts,
            "stats": self.stats,
            "offers": offers,
        }

    def get_orderbook_json(self, anonymize_makers: bool = False) -> str:
        return json.dumps(self.get_orderbook_dict(anonymize_makers), indent=2)


def clean_history_snapshots(history_dir: str, revoke_requests: dict, live_offers: dict) -> int:
    """Retroactively remove revoked offers from existing history snapshots and fix
    the manifest counts. Matches both canonical msg ids and the byte-swapped legacy
    form written by pre-fix scrapers. A revoke is only honoured when its signature
    verifies against the snapshot offer's addr_from (or the live offer's, when the
    snapshot copy was anonymized). Returns the number of offers removed."""
    manifest_path = os.path.join(history_dir, "manifest.json")
    try:
        with open(manifest_path) as f:
            manifest = json.load(f)
    except Exception:
        return 0

    verified = set()

    def is_revoked(canon_id: str, addr: str) -> bool:
        if canon_id in verified:
            return True
        sig = revoke_requests.get(canon_id, b"")
        if not sig:
            return False
        message = canon_id + "_revoke"
        live_addr = (live_offers.get(canon_id) or {}).get("addr_from", "")
        for candidate in (addr, live_addr):
            if candidate and verify_signed_message(candidate, message, sig):
                verified.add(canon_id)
                return True
        return False

    removed_total = 0
    for entry in manifest.get("snapshots", []):
        path = os.path.join(history_dir, entry.get("file", ""))
        if not os.path.isfile(path):
            continue
        try:
            with open(path) as f:
                snap = json.load(f)
        except Exception:
            continue
        kept, removed = [], 0
        for o in snap.get("offers", []):
            mid = o.get("msg_id", "")
            if any(is_revoked(c, o.get("addr_from", ""))
                   for c in {mid, legacy_to_canonical_id(mid)}):
                removed += 1
            else:
                kept.append(o)
        if not removed:
            continue
        snap_ts = snap.get("timestamp", 0)
        snap["offers"] = kept
        snap["num_offers"] = len(kept)
        snap["active_offers"] = sum(
            1 for o in kept
            if (o.get("timestamp", 0) + o.get("time_valid", 0)) > snap_ts)
        with open(path, "w") as f:
            json.dump(snap, f, indent=2)
        entry["num_offers"] = snap["num_offers"]
        entry["active_offers"] = snap["active_offers"]
        if "live_pair_counts" in entry:
            entry.update(manifest_book_fields(snap))
        else:
            pair_counts = {}
            for o in kept:
                cf, ct = o.get("coin_from"), o.get("coin_to")
                if cf and ct:
                    key = "/".join(sorted([cf, ct]))
                    pair_counts[key] = pair_counts.get(key, 0) + 1
            entry["pair_counts"] = pair_counts
        removed_total += removed

    if removed_total:
        write_text_atomic(manifest_path, json.dumps(manifest, separators=(",", ":")))
    return removed_total


# Snapshot manifest retention. Every entry from the last MANIFEST_RECENT_S is
# kept; older ones are thinned to one per MANIFEST_BUCKET_S back to
# MANIFEST_SPAN_S, so "vs 24h" figures always have a snapshot near 24h ago
# while the file stays small. Entries with schema >= MANIFEST_SCHEMA carry
# live-only counts; older entries counted expired offers too and the UI
# ignores them for comparisons.
MANIFEST_SCHEMA = 2
MANIFEST_RECENT_S = 2 * 3600
MANIFEST_BUCKET_S = 15 * 60
MANIFEST_SPAN_S = 30 * 3600


def manifest_book_fields(book: dict) -> dict:
    """Live-only aggregates of a published book for its manifest entry."""
    ts = book.get("timestamp", 0)
    live = [o for o in book.get("offers", []) if offer_is_live(o, ts)]
    pair_counts, amounts = {}, {}
    for o in live:
        cf, ct = o.get("coin_from"), o.get("coin_to")
        if not cf or not ct:
            continue
        key = "/".join(sorted([cf, ct]))
        pair_counts[key] = pair_counts.get(key, 0) + 1
        try:
            amounts[cf] = amounts.get(cf, 0.0) + float(o.get("amount_from_str") or 0)
        except (TypeError, ValueError):
            pass
    return {
        "schema": MANIFEST_SCHEMA,
        "active_offers": len(live),
        "unique_pairs": len(pair_counts),
        "new_offers_24h": int(book.get("new_offers_24h", 0) or 0),
        "live_pair_counts": pair_counts,
        # Whole coins offered per coin_from ticker, so the UI can value an old
        # book at today's prices and compare like with like.
        "live_amounts": {k: round(v, 8) for k, v in amounts.items()},
    }


def thin_manifest(entries: list, now: int) -> list:
    out, seen_buckets = [], set()
    for e in sorted(entries, key=lambda e: e.get("ts", 0)):
        ts = e.get("ts", 0)
        if ts < now - MANIFEST_SPAN_S:
            continue
        if ts < now - MANIFEST_RECENT_S:
            bucket = ts // MANIFEST_BUCKET_S
            if bucket in seen_buckets:
                continue
            seen_buckets.add(bucket)
        out.append(e)
    return out


def prune_history_snapshots(history_dir: str, keep: int = HISTORY_KEEP) -> int:
    """Delete snapshot JSON files that are not in the last `keep` manifest
    entries. Leaves manifest.json and non-json files alone. Returns the number
    of files removed."""
    if keep < 1 or not os.path.isdir(history_dir):
        return 0
    manifest_path = os.path.join(history_dir, "manifest.json")
    try:
        with open(manifest_path) as f:
            manifest = json.load(f)
    except Exception:
        return 0
    keep_names = {
        entry.get("file")
        for entry in (manifest.get("snapshots") or [])[-keep:]
        if entry.get("file")
    }
    keep_names.add("manifest.json")
    deleted = 0
    for name in os.listdir(history_dir):
        if name in keep_names or not name.endswith(".json"):
            continue
        path = os.path.join(history_dir, name)
        if not os.path.isfile(path):
            continue
        try:
            os.remove(path)
            deleted += 1
        except OSError as e:
            log.warning(f"Could not prune {path}: {e}")
    return deleted


def merge_previous_offers(listener, path: str) -> int:
    """Carry still-active offers from a previous snapshot into this run so the
    published orderbook is the union of what we saw now and what we saw before
    (a single short scrape window can miss offers a peer didn't re-announce).
    Freshly scraped offers win on msg_id collision; expired offers and derived
    fields (bid_count / highest_bid, recomputed at publish) are not carried."""
    try:
        with open(path) as f:
            prev = json.load(f)
    except FileNotFoundError:
        return 0
    except Exception as e:
        log.warning(f"merge-from read failed ({path}): {e}")
        return 0
    now = int(time.time())
    merged = 0
    for o in prev.get("offers", []):
        mid = o.get("msg_id", "")
        if not mid or mid in listener.offers:
            continue
        if legacy_to_canonical_id(mid) in listener.offers:
            continue
        if (o.get("timestamp", 0) + o.get("time_valid", 0)) <= now:
            continue
        if not valid_ticker(o.get("coin_from")) or not valid_ticker(o.get("coin_to")):
            log.warning(f"merge-from skipped {mid[:16]}: coin ticker is not publishable")
            continue
        # Books written before offer validation existed carry offers a
        # BasicSwap node would refuse. Never carry those forward.
        reason = offer_reject_reason(o, now)
        if reason:
            listener._count_rejected(mid, reason, o.get("coin_from_id"), o.get("coin_to_id"))
            continue
        o = dict(o)
        apply_proof_policy(o)
        o.pop("bid_count", None)
        o.pop("highest_bid", None)
        o.pop("repost_of", None)
        # Older books stored the rate in integer units; republish it in whole coins.
        o["rate"] = human_rate(o["amount_from"], o["amount_to"],
                               o["coin_from_id"], o["coin_to_id"])
        listener.offers[mid] = o
        merged += 1
    if merged:
        log.info(f"Merged {merged} still-active offer(s) from previous snapshot")
    listener.stats["offers_merged_from_previous"] = merged
    return merged


def scrape_nostr(listener, relays, duration: int, since_s: int) -> None:
    from nostr_scrape import (
        DEFAULT_NOSTR_RELAYS, DEFAULT_NOSTR_SINCE_S,
        collect_nostr_events, parse_relay_list,
    )
    urls = parse_relay_list(relays) if relays else list(DEFAULT_NOSTR_RELAYS)
    lookback = since_s if since_s > 0 else DEFAULT_NOSTR_SINCE_S
    since_ts = int(time.time()) - lookback
    log.info(f"Nostr: scraping {len(urls)} relay(s) for {duration}s "
             f"(since {lookback}s ago)")
    events, ok_urls, fail_urls = collect_nostr_events(urls, duration, since_ts)
    with listener._lock:
        listener.stats["nostr_relays_ok"] = len(ok_urls)
        listener.stats["nostr_relays_failed"] = len(fail_urls)
        listener.stats["nostr_events"] = len(events)
    ingested = 0
    for event in events:
        try:
            if listener.ingest_nostr_event(event):
                ingested += 1
        except Exception:
            continue
    log.info(f"Nostr: {len(ok_urls)} relay(s) ok, {len(fail_urls)} failed, "
             f"{len(events)} event(s), {ingested} new/merged offer(s)")


def scrape_simplex(listener, ws_url, group_link, duration, client_path, data_dir,
                   own_port=None):
    from simplex_scrape import DEFAULT_OWN_PORT, collect_simplex_smsgs
    blobs, meta = collect_simplex_smsgs(
        ws_url=ws_url,
        group_link=group_link,
        duration=duration,
        client_path=client_path,
        data_dir=data_dir,
        own_port=own_port or DEFAULT_OWN_PORT,
    )
    with listener._lock:
        listener.stats["simplex_ok"] = 1 if meta.get("ok") else 0
        listener.stats["simplex_messages"] = meta.get("messages", 0)
        if meta.get("error"):
            listener.stats["simplex_error"] = meta["error"]
    ingested = 0
    for raw in blobs:
        try:
            if listener.ingest_simplex_smsg(raw):
                ingested += 1
        except Exception:
            continue
    log.info(f"SimpleX: {len(blobs)} blob(s), {ingested} new/merged offer(s)")


# ============================================================================
# Main
# ============================================================================


def main():
    parser = argparse.ArgumentParser(description="BSX Orderbook Scraper")
    parser.add_argument("--peer", help="Particl node IP:port")
    parser.add_argument("--auto", action="store_true", help="Auto-discover peers via DNS")
    parser.add_argument("-o", "--output", help="Output JSON file path")
    parser.add_argument("--duration", type=int, default=15, help="Seconds to listen (default: 15)")
    parser.add_argument("--debug", action="store_true", help="Debug logging")
    parser.add_argument("--anonymize-makers", action="store_true",
                        help="Truncate maker addresses in published JSON (privacy mode)")
    parser.add_argument("--history-dir",
                        help="If set, also write a timestamped snapshot file under this dir "
                             "and update <history-dir>/manifest.json")
    parser.add_argument("--health-file",
                        help="If set, write a small liveness JSON (last-run + msg rate) here")
    parser.add_argument("--state-file",
                        help="If set, persist observed offer revocations here (JSON) so a "
                             "revoke seen in one run still suppresses the offer in later "
                             "runs that miss the revoke message")
    parser.add_argument("--merge-from",
                        help="Path to a previous orderbook JSON; still-active offers from it "
                             "are carried into this run (fresh data wins on collision) so a "
                             "short scrape window doesn't drop offers the peer didn't resend")
    parser.add_argument("--idle-exit", type=int, default=0,
                        help="End the listen window early after this many seconds without "
                             "any incoming SMSG payload (0 = disabled, always wait full "
                             "--duration)")
    parser.add_argument("--max-peers", type=int, default=1,
                        help="Scrape up to N peers sequentially, merging results "
                             "(default: 1). Each peer gets its own --duration window")
    parser.add_argument("--connect-timeout", type=float, default=1.5,
                        help="TCP probe timeout in seconds before a P2P handshake "
                             "(default: 1.5). Refused peers skip the 8s wait")
    parser.add_argument("--drop-expired", action="store_true",
                        help="Exclude expired offers from the published JSON instead of "
                             "leaving them for the UI to filter")
    parser.add_argument("--strict", action="store_true",
                        help="Exit non-zero if SMSG, Nostr, and SimpleX all produced "
                             "no traffic (for CI to catch silent failures)")
    parser.add_argument("--plain-dir",
                        help="If set, generate plain/stats.txt, summary.json, feed.xml, etc. "
                             "under this directory after a successful scrape")
    parser.add_argument("--nostr", action="store_true", default=True,
                        help="Also scrape BasicSwap offers from public Nostr relays (default)")
    parser.add_argument("--no-nostr", dest="nostr", action="store_false",
                        help="Skip the Nostr relay scrape")
    parser.add_argument("--nostr-relays",
                        help="Comma-separated Nostr relay URLs (default: primal, nos.lol, damus, momostr, nostr.mom)")
    parser.add_argument("--nostr-since", type=int, default=0,
                        help="Look back this many seconds on relays (default: 48h)")
    parser.add_argument("--simplex", action="store_true", default=True,
                        help="Also scrape the SimpleX #bsx group (default; skipped if "
                             "no client is reachable)")
    parser.add_argument("--no-simplex", dest="simplex", action="store_false",
                        help="Skip the SimpleX scrape")
    parser.add_argument("--simplex-ws", default="ws://127.0.0.1:5225",
                        help="simplex-chat WebSocket URL (default: ws://127.0.0.1:5225)")
    parser.add_argument("--simplex-client",
                        help="Path to simplex-chat if nothing is listening on --simplex-ws")
    parser.add_argument("--simplex-data",
                        help="Data dir when starting our own simplex-chat "
                             "(default: ~/.cache/bsx_orderbook/simplex)")
    parser.add_argument("--simplex-group-link",
                        help="Group invite if this client is not already in #bsx")
    parser.add_argument("--simplex-port", type=int, default=15225,
                        help="Port for a scraper-owned simplex-chat (default: 15225, "
                             "so it does not clash with a BasicSwap node on 5225)")
    args = parser.parse_args()

    if args.debug:
        logging.getLogger().setLevel(logging.DEBUG)

    # Decode network key
    privkey = decode_wif_privkey(NETWORK_KEY_WIF)

    # Load persisted revoke requests (oid_hex -> {"sig": hex, "first_seen": ts}).
    revoke_state = {}
    if args.state_file:
        try:
            with open(args.state_file) as f:
                revoke_state = json.load(f).get("revoke_requests", {})
            log.info(f"Loaded {len(revoke_state)} revoke request(s) from {args.state_file}")
        except FileNotFoundError:
            pass
        except Exception as e:
            log.warning(f"state-file read failed: {e}")

    # Build the candidate peer list. --auto used to pick only the first resolved peer; we now
    # try each in turn so a single dead/refused IP doesn't abort the whole scrape.
    if args.peer:
        parts = args.peer.split(":")
        candidates = [(parts[0], int(parts[1]) if len(parts) > 1 else PARTICL_MAINNET_PORT)]
    elif args.auto:
        candidates = candidate_peers()
        if not candidates:
            log.error("No peers found"); return 1
        log.info(f"Resolved {len(candidates)} candidate peer(s)")
    else:
        parser.print_help()
        print("\nSpecify --peer or --auto")
        return 1

    # Patch MESSAGEMAP with our SMSG implementations
    MESSAGEMAP[b"smsgShow"] = msg_smsgShow_impl
    MESSAGEMAP[b"smsgHave"] = msg_smsgHave_impl
    MESSAGEMAP[b"smsgWant"] = msg_smsgWant_impl

    # Connect
    net = NetworkThread()
    net.start()
    store = BSXOfferListener(privkey)
    for oid, ent in revoke_state.items():
        try:
            store.revoke_requests[oid] = bytes.fromhex(ent.get("sig", ""))
        except Exception:
            pass
    listener = None
    prev_listener = None
    peers_scraped = 0
    started_ts = int(time.time())
    extra_threads = []
    if args.nostr:
        extra_threads.append(threading.Thread(
            target=scrape_nostr,
            args=(store, args.nostr_relays, args.duration, args.nostr_since),
            daemon=True,
        ))
    if args.simplex:
        from simplex_scrape import DEFAULT_GROUP_LINK
        extra_threads.append(threading.Thread(
            target=scrape_simplex,
            args=(store, args.simplex_ws,
                  args.simplex_group_link or DEFAULT_GROUP_LINK,
                  args.duration, args.simplex_client, args.simplex_data,
                  args.simplex_port),
            daemon=True,
        ))
    for t in extra_threads:
        t.start()

    try:
        for idx, (cand_ip, cand_port) in enumerate(candidates):
            log.info(f"[{idx + 1}/{len(candidates)}] Trying peer {cand_ip}:{cand_port}")
            if not peer_tcp_reachable(cand_ip, cand_port, timeout=args.connect_timeout):
                continue
            listener = BSXOfferListener(privkey)
            # Share the store so SMSG / Nostr / SimpleX mutate the same book.
            src = prev_listener if prev_listener is not None else store
            listener.offers = src.offers
            listener.seen_msg_ids = src.seen_msg_ids
            listener.bid_counts = src.bid_counts
            listener.bids_per_offer = src.bids_per_offer
            listener.revoke_requests = src.revoke_requests
            listener.rejected_msg_ids = src.rejected_msg_ids
            listener.unknown_coin_counts = src.unknown_coin_counts
            listener.run_revoke_ids = src.run_revoke_ids
            listener.stats = src.stats
            listener.last_bsx_msg_ts = src.last_bsx_msg_ts
            listener._lock = src._lock
            listener.p2p_connected_to_node = True
            try:
                listener.peer_connect(
                    dstaddr=cand_ip, dstport=cand_port,
                    services=NODE_NETWORK | NODE_WITNESS | NODE_SMSG,
                    send_version=True, net="mainnet",
                    timeout_factor=1, supports_v2_p2p=False,
                )()
                listener.wait_for_connect(timeout=8)
                listener.wait_for_verack(timeout=8)
            except (AssertionError, OSError, ConnectionError) as e:
                log.warning(f"  peer failed ({type(e).__name__}); trying next")
                try:
                    listener.peer_disconnect()
                except Exception:
                    pass
                listener = prev_listener
                continue

            listener.send_message(msg_smsgPing())
            log.info(f"Connected to {cand_ip}:{cand_port}. Listening for {args.duration}s"
                     f"{f' (idle-exit {args.idle_exit}s)' if args.idle_exit else ''}...")
            listener.last_recv_monotime = time.monotonic()
            deadline = time.monotonic() + args.duration
            while time.monotonic() < deadline:
                time.sleep(1)
                if (args.idle_exit
                        and listener.stats["msgs_received"] > 0
                        and time.monotonic() - listener.last_recv_monotime >= args.idle_exit):
                    log.info(f"No new messages for {args.idle_exit}s; ending listen early")
                    break
            peers_scraped += 1
            if peers_scraped >= max(1, args.max_peers):
                break
            try:
                listener.peer_disconnect()
            except Exception:
                pass
            prev_listener = listener

        if peers_scraped == 0:
            log.warning(f"All {len(candidates)} peer(s) failed to connect")

    except KeyboardInterrupt:
        log.info("Interrupted")
    finally:
        net.close()
        time.sleep(0.5)
        for t in extra_threads:
            t.join(timeout=max(8, args.duration + 45))

    if listener is None:
        listener = store
    else:
        store.last_bsx_msg_ts = max(store.last_bsx_msg_ts, listener.last_bsx_msg_ts)
        listener.last_bsx_msg_ts = store.last_bsx_msg_ts
    if peers_scraped == 0 and not listener.offers:
        log.error("No data collected; skipping output")
        return 1
    if peers_scraped == 0:
        log.warning("No SMSG peers connected; publishing results from Nostr/SimpleX")

    # Carry still-active offers from the previous published snapshot, if requested.
    if args.merge_from:
        merge_previous_offers(listener, args.merge_from)

    # Output
    book_dict = listener.get_orderbook_dict(
        anonymize_makers=args.anonymize_makers, drop_expired=args.drop_expired)
    orderbook = json.dumps(book_dict, indent=2)
    if args.output:
        try:
            write_text_atomic(args.output, orderbook)
            log.info(f"Saved {len(book_dict['offers'])} offers to {args.output}")
        except Exception as e:
            log.error(f"output write failed: {e}")
            return 1
    else:
        print(orderbook)

    # Persist revoke requests so revokes outlive a single scrape window. Entries are
    # pruned after 7 days - well past the max offer validity, so no offer they could
    # apply to can still be live.
    if args.state_file:
        try:
            now_ts = int(time.time())
            merged = dict(revoke_state)
            for oid, sig in listener.revoke_requests.items():
                if oid not in merged:
                    merged[oid] = {"sig": sig.hex(), "first_seen": now_ts}
            cutoff = now_ts - 7 * 86400
            merged = {k: v for k, v in merged.items()
                      if int(v.get("first_seen", now_ts)) >= cutoff}
            write_json_atomic(args.state_file, {"revoke_requests": merged})
            log.info(f"Saved {len(merged)} revoke request(s) to {args.state_file}")
        except Exception as e:
            log.warning(f"state-file write failed: {e}")

    # Snapshot manifest: <history-dir>/<UTC-iso>.json + manifest.json with
    # the last HISTORY_KEEP entries. Older snapshot files are deleted.
    if args.history_dir:
        try:
            os.makedirs(args.history_dir, exist_ok=True)
            snap_name = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + ".json"
            snap_path = os.path.join(args.history_dir, snap_name)
            write_text_atomic(snap_path, orderbook)
            manifest_path = os.path.join(args.history_dir, "manifest.json")
            try:
                with open(manifest_path) as f:
                    manifest = json.load(f)
            except Exception:
                manifest = {"snapshots": []}
            snap_stats = book_dict.get("stats") or {}
            snap_duration = max(1, int(time.time()) - started_ts)
            entry = {
                "file": snap_name, "ts": book_dict["timestamp"],
                "num_offers": book_dict["num_offers"],
                "msgs_received": snap_stats.get("msgs_received", 0),
                "revokes_invalid_sig": snap_stats.get("revokes_invalid_sig", 0),
                "parse_errors": snap_stats.get("parse_errors", 0),
                "msg_rate_per_s": round(
                    snap_stats.get("msgs_received", 0) / snap_duration, 3),
            }
            # Live-only pair counts, amounts and totals so the UI can draw
            # per-pair sparklines and 24h deltas without fetching snapshot files.
            entry.update(manifest_book_fields(book_dict))
            manifest.setdefault("snapshots", []).append(entry)
            manifest["snapshots"] = thin_manifest(manifest["snapshots"], book_dict["timestamp"])
            write_text_atomic(manifest_path, json.dumps(manifest, separators=(",", ":")))
            log.info(f"Wrote snapshot {snap_name} + updated manifest")
            pruned = prune_history_snapshots(args.history_dir, HISTORY_KEEP)
            if pruned:
                log.info(f"Pruned {pruned} snapshot file(s) beyond the last {HISTORY_KEEP}")
            # Retroactively scrub offers from older snapshots whose revoke we have
            # since observed (covers snapshots written before a revoke arrived and
            # pre-fix snapshots with byte-swapped msg ids).
            removed = clean_history_snapshots(
                args.history_dir, listener.revoke_requests, listener.offers)
            if removed:
                log.info(f"Retro-removed {removed} revoked offer(s) from history snapshots")
        except Exception as e:
            log.warning(f"history-dir write failed: {e}")

    health = None
    if args.health_file:
        try:
            duration = max(1, int(time.time()) - started_ts)
            health = {
                "last_run_ts": book_dict["timestamp"],
                "last_run_iso": book_dict["updated_at"],
                "last_bsx_msg_ts": listener.last_bsx_msg_ts,
                "duration_s": duration,
                "peers_scraped": peers_scraped,
                "msgs_received": listener.stats.get("msgs_received", 0),
                "msgs_decrypted": listener.stats.get("msgs_decrypted", 0),
                "offers_parsed": listener.stats.get("offers_parsed", 0),
                "offers_merged_from_previous":
                    listener.stats.get("offers_merged_from_previous", 0),
                "revokes_seen": listener.stats.get("revokes_seen", 0),
                "revokes_matched_offer": listener.stats.get("revokes_matched_offer", 0),
                "revokes_orphan": listener.stats.get("revokes_orphan", 0),
                "revoked_offers_dropped": listener.stats.get("revoked_offers_dropped", 0),
                "buckets_requested": listener.stats.get("buckets_requested", 0),
                "wants_sent": listener.stats.get("wants_sent", 0),
                "msg_rate_per_s": round(listener.stats.get("msgs_received", 0) / duration, 3),
                "nostr_relays_ok": listener.stats.get("nostr_relays_ok", 0),
                "nostr_relays_failed": listener.stats.get("nostr_relays_failed", 0),
                "nostr_events": listener.stats.get("nostr_events", 0),
                "nostr_offers": listener.stats.get("nostr_offers", 0),
                "simplex_ok": listener.stats.get("simplex_ok", 0),
                "simplex_messages": listener.stats.get("simplex_messages", 0),
                "simplex_offers": listener.stats.get("simplex_offers", 0),
                "ok": scrape_had_traffic(listener.stats),
            }
            # Offers on unknown coins are refused (as BasicSwap does) and never
            # reach the book; report them from the listener instead.
            unknown = getattr(listener, "unknown_coin_counts", {}) or {}
            health["unknown_coin_ids"] = sorted(unknown)
            health["unknown_coin_offers"] = sum(unknown.values())
            health["offers_rejected"] = dict(listener.stats.get("offers_rejected") or {})
            health["reposts_collapsed"] = listener.stats.get("reposts_collapsed", 0)
            health["relay_msgs_decrypted"] = listener.stats.get("relay_msgs_decrypted", 0)
            write_json_atomic(args.health_file, health)
        except Exception as e:
            log.warning(f"health-file write failed: {e}")

    if args.plain_dir:
        try:
            from scripts.plain_stats import generate_plain_artifacts
            manifest_path = None
            if args.history_dir:
                manifest_path = os.path.join(args.history_dir, "manifest.json")
            generate_plain_artifacts(
                book_dict,
                args.plain_dir,
                health=health,
                manifest_path=manifest_path,
            )
            log.info(f"Wrote plain stats artifacts to {args.plain_dir}")
        except Exception as e:
            log.warning(f"plain-dir write failed: {e}")

    log.info(f"Done. {listener.stats}")

    if args.strict and not scrape_had_traffic(listener.stats):
        log.error("Strict mode: no SMSG / Nostr / SimpleX traffic")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
