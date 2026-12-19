"""True Markets API-key authentication and payload signing.

Matches the official Python SDK (truemarkets 0.4.0, truemarkets/auth.py) and
https://docs.truemarkets.co/trading-api/requests-and-signing/ :
  * token challenge: ES256 over "{key_id}.{timestamp}", raw r||s, base64url
  * order payloads:  ECDSA P-256/SHA-256 DER signature hex, wrapped in the Turnkey
    stamp JSON {"publicKey", "signature", "scheme": "SIGNATURE_SCHEME_TK_API_P256"}, base64url
Never logs key material or tokens.
"""
from __future__ import annotations

import base64
import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import httpx
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

USER_AGENT = "truemarket-telegram-bot/1.0"


class AuthError(Exception):
    pass


def b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def b64u_decode(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def load_private_key_jwk(jwk: dict) -> ec.EllipticCurvePrivateKey:
    if jwk.get("kty") != "EC" or jwk.get("crv") != "P-256":
        raise AuthError("API key JWK must be kty=EC, crv=P-256")
    if "d" not in jwk:
        raise AuthError("API key JWK is missing private scalar 'd'")
    return ec.derive_private_key(int.from_bytes(b64u_decode(jwk["d"]), "big"), ec.SECP256R1())


def parse_key_bundle(bundle: dict) -> tuple[str, ec.EllipticCurvePrivateKey]:
    key_id = bundle.get("key_id")
    pk = bundle.get("private_key")
    if not key_id or not isinstance(pk, dict):
        raise AuthError("API key JSON must contain 'key_id' and 'private_key' (JWK)")
    algo = bundle.get("algorithm")
    if algo and algo != "ES256":
        raise AuthError("unsupported API key algorithm (expected ES256)")
    return str(key_id), load_private_key_jwk(pk)


def load_key_from_env() -> tuple[str, ec.EllipticCurvePrivateKey] | None:
    """Load from TRUEMARKET_API_KEY_FILE, TRUEMARKET_KEY_ID+TRUEMARKET_PRIVATE_KEY_D, or TRUEMARKET_API_KEY_JSON."""
    path = os.environ.get("TRUEMARKET_API_KEY_FILE", "").strip()
    if path:
        p = Path(path).expanduser()
        if not p.is_file():
            raise AuthError("TRUEMARKET_API_KEY_FILE does not exist")
        return parse_key_bundle(json.loads(p.read_text()))
    key_id_env = os.environ.get("TRUEMARKET_KEY_ID", "").strip()
    priv_d_env = os.environ.get("TRUEMARKET_PRIVATE_KEY_D", "").strip().strip('"').strip("'")
    if key_id_env and priv_d_env:
        return key_id_env, load_private_key_jwk({"kty": "EC", "crv": "P-256", "d": priv_d_env})
    raw = os.environ.get("TRUEMARKET_API_KEY_JSON", "").strip()
    if raw:
        if not raw.startswith("{"):
            try:
                raw = base64.b64decode(raw + "=" * (-len(raw) % 4)).decode("utf-8")
            except Exception as exc:  # noqa: BLE001
                raise AuthError("TRUEMARKET_API_KEY_JSON is neither JSON nor base64 JSON") from exc
        try:
            return parse_key_bundle(json.loads(raw))
        except json.JSONDecodeError as exc:
            raise AuthError("TRUEMARKET_API_KEY_JSON is not valid JSON") from exc
    return None


def sign_challenge(key: ec.EllipticCurvePrivateKey, key_id: str, timestamp: int) -> str:
    der = key.sign(f"{key_id}.{timestamp}".encode("utf-8"), ec.ECDSA(hashes.SHA256()))
    r, s = decode_dss_signature(der)
    return b64u(r.to_bytes(32, "big") + s.to_bytes(32, "big"))


def compressed_pubkey_hex(key: ec.EllipticCurvePrivateKey) -> str:
    return key.public_key().public_bytes(Encoding.X962, PublicFormat.CompressedPoint).hex()


def turnkey_stamp(key: ec.EllipticCurvePrivateKey, payload: str | bytes) -> str:
    data = payload.encode("utf-8") if isinstance(payload, str) else payload
    der = key.sign(data, ec.ECDSA(hashes.SHA256()))
    stamp = {
        "publicKey": compressed_pubkey_hex(key),
        "signature": der.hex(),
        "scheme": "SIGNATURE_SCHEME_TK_API_P256",
    }
    return b64u(json.dumps(stamp, separators=(",", ":")).encode("utf-8"))


def _parse_expiry(value, fallback_seconds: int = 3600) -> float:
    if value is None:
        return time.time() + fallback_seconds
    if isinstance(value, (int, float)):
        return time.time() + float(value)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        try:
            return time.time() + float(value)
        except ValueError:
            return time.time() + fallback_seconds


@dataclass
class TokenState:
    access_token: str
    refresh_token: str | None
    expires_at: float


class TrueMarketsAuth:
    """Mints and refreshes bearer tokens for a personal True Markets API key."""

    def __init__(self, key_id: str, key: ec.EllipticCurvePrivateKey, base_url: str = "https://api.truemarkets.co",
                 client: httpx.AsyncClient | None = None):
        self.key_id = key_id
        self._key = key
        self.base_url = base_url.rstrip("/")
        self._client = client
        self._owns_client = client is None
        self._token: TokenState | None = None

    @property
    def key(self) -> ec.EllipticCurvePrivateKey:
        return self._key

    def __repr__(self) -> str:  # never expose key material
        return f"TrueMarketsAuth(key_id={self.key_id!r})"

    async def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=30, headers={"User-Agent": USER_AGENT})
        return self._client

    async def close(self) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    async def mint(self) -> TokenState:
        ts = int(time.time())
        body = {"key_id": self.key_id, "timestamp": ts, "signature": sign_challenge(self._key, self.key_id, ts)}
        client = await self._http()
        resp = await client.post(f"{self.base_url}/v1/auth/api-key/token", json=body)
        if resp.status_code >= 400:
            raise AuthError(f"token mint failed: HTTP {resp.status_code}")
        return self._store(resp.json())

    async def refresh(self) -> TokenState:
        if not self._token or not self._token.refresh_token:
            return await self.mint()
        client = await self._http()
        resp = await client.post(f"{self.base_url}/v1/auth/token/refresh",
                                 json={"refresh_token": self._token.refresh_token})
        if resp.status_code >= 400:
            return await self.mint()
        return self._store(resp.json())

    def _store(self, data: dict) -> TokenState:
        access = data.get("access_token")
        if not access:
            raise AuthError("token response missing access_token")
        self._token = TokenState(access, data.get("refresh_token"), _parse_expiry(data.get("expires_in")))
        return self._token

    async def access_token(self, force_refresh: bool = False) -> str:
        if self._token is None:
            return (await self.mint()).access_token
        if force_refresh or time.time() > self._token.expires_at - 120:
            return (await self.refresh()).access_token
        return self._token.access_token

    def stamp(self, payload: str | bytes) -> str:
        return turnkey_stamp(self._key, payload)

