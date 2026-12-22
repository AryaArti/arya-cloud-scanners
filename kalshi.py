
import os, time, base64, requests
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import padding, ed25519

BASE = "https://api.elections.kalshi.com"
PREFIX = "/trade-api/v2"

def load_key():
    raw = os.environ["KALSHI_PRIVATE_KEY"]
    if "\\n" in raw and "\n" not in raw:
        raw = raw.replace("\\n", "\n")
    return serialization.load_pem_private_key(raw.encode(), password=None)

KEY = load_key()
KEYTYPE = "ed25519" if isinstance(KEY, ed25519.Ed25519PrivateKey) else type(KEY).__name__

def headers(method, path):
    ts = str(int(time.time()*1000))
    msg = (ts + method + path).encode()
    if isinstance(KEY, ed25519.Ed25519PrivateKey):
        sig = KEY.sign(msg)
    else:
        sig = KEY.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    return {
        "KALSHI-ACCESS-KEY": os.environ["KALSHI_API_KEY_ID"],
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
        "KALSHI-ACCESS-TIMESTAMP": ts,
    }

def get(path, params=None, auth=True):
    full = PREFIX + path
    h = headers("GET", full) if auth else {}
    r = requests.get(BASE + full, params=params, headers=h, timeout=30)
    return r
