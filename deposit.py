"""Deposit helpers: build deposit options only from live True Markets API data.

Addresses always come from GET /v1/account/me/trading (the user's own main wallet).
Assets/networks come from the public crypto catalog. Nothing is hardcoded.
"""
from __future__ import annotations

import io
from decimal import Decimal, InvalidOperation

EVM_PREFIX = "0x"

CHAIN_LABELS = {
    "solana": "Solana",
    "base": "Base",
    "arbitrum": "Arbitrum",
    "ethereum": "Ethereum",
    "robinhood": "Robinhood Chain",
}


def chain_label(chain: str) -> str:
    return CHAIN_LABELS.get(chain, chain.replace("-", " ").title())


def main_wallet_addresses(setup: dict) -> dict[str, dict]:
    """chain family ('solana' | 'evm') -> {'address', 'settlement_authority'} for the main wallet."""
    out: dict[str, dict] = {}
    for w in setup.get("wallets") or []:
        if str(w.get("name")) != "main":
            continue
        for a in w.get("addresses") or []:
            chain = str(a.get("chain") or "").lower()
            addr = str(a.get("address") or "").strip()
            if chain and addr:
                out[chain] = {"address": addr, "settlement_authority": a.get("settlement_authority")}
    return out


def address_family(chain: str, addresses: dict[str, dict]) -> str | None:
    """Which main-wallet address family receives deposits on chain (None if unsupported)."""
    chain = (chain or "").lower()
    if chain == "solana":
        return "solana" if "solana" in addresses else None
    if chain.startswith("hypercore") or not chain:
        return None  # HyperCore is not an on-chain deposit network for the wallet address
    evm = addresses.get("evm")
    if evm and evm["address"].lower().startswith(EVM_PREFIX):
        return "evm"
    return None


def deposit_options(setup: dict, crypto_assets: list[dict]) -> list[dict]:
    """Stablecoin x network options, each with the exact main-wallet address for that network."""
    addresses = main_wallet_addresses(setup)
    opts: list[dict] = []
    seen = set()
    for a in crypto_assets:
        if not a.get("stable") or a.get("venue") != "defi" or a.get("is_active") is False:
            continue
        chain = str(a.get("chain") or "").lower()
        fam = address_family(chain, addresses)
        if fam is None:
            continue
        sym = str(a.get("symbol") or "").upper()
        key = (sym, chain)
        if not sym or key in seen:
            continue
        seen.add(key)
        opts.append({
            "symbol": sym,
            "chain": chain,
            "family": fam,
            "address": addresses[fam]["address"],
            "token_contract": a.get("address"),
            "name": a.get("name") or sym,
        })
    order = {"solana": 0, "base": 1, "arbitrum": 2, "robinhood": 3}
    opts.sort(key=lambda o: (order.get(o["chain"], 9), o["chain"], o["symbol"] != "USDC", o["symbol"]))
    return opts


def option_id(o: dict) -> str:
    return f"{o['chain']}:{o['symbol']}"


def find_option(opts: list[dict], oid: str) -> dict | None:
    return next((o for o in opts if option_id(o) == oid), None)


def _dec(x) -> Decimal:
    try:
        return Decimal(str(x or 0))
    except (InvalidOperation, ValueError):
        return Decimal(0)


def incoming_deposits(transactions: list[dict], main_addresses: dict[str, dict], limit: int = 5) -> list[dict]:
    """Incoming transfers whose destination is one of the user's own main wallet addresses."""
    mine = {v["address"].lower() for v in main_addresses.values()}
    out = []
    for t in transactions:
        kind = t.get("type")
        if kind not in ("transfer", "received_transfer"):
            continue
        if kind == "received_transfer":
            # External deposit: nested under `received_transfer` with its own field names.
            rt = t.get("received_transfer") or {}
            tr = {"to": rt.get("to_address"), "chain": rt.get("chain"),
                  "asset_symbol": rt.get("token_symbol"), "qty": rt.get("amount"),
                  "direction": t.get("asset_flow") or "in", "suspected_spam": rt.get("suspected_spam")}
        else:
            tr = t.get("transfer") or {}
        direction = tr.get("direction") or t.get("asset_flow")
        if direction != "in" or tr.get("suspected_spam"):
            continue
        to = str(tr.get("to") or "").lower()
        if mine and to and to not in mine:
            continue
        out.append({
            "symbol": t.get("asset_symbol") or tr.get("asset_symbol"),
            "qty": _dec(t.get("qty") or tr.get("qty")),
            "chain": tr.get("chain"),
            "status": t.get("status") or tr.get("status"),
            "created_at": t.get("created_at"),
            "explorer_url": t.get("explorer_url") or tr.get("explorer_url"),
        })
        if len(out) >= limit:
            break
    return out


def stable_balances(balances: list[dict]) -> list[dict]:
    out = []
    for b in balances:
        if b.get("stable") or str(b.get("symbol", "")).upper() in ("USDC", "PYUSD", "USDG", "UUSD"):
            tot = _dec(b.get("total"))
            if tot > 0:
                out.append({"symbol": b.get("symbol"), "chain": b.get("chain"), "venue": b.get("venue"),
                            "total": tot, "available": _dec(b.get("available"))})
    return out


def qr_png(address: str) -> bytes:
    import qrcode
    from qrcode.constants import ERROR_CORRECT_M
    qr = qrcode.QRCode(error_correction=ERROR_CORRECT_M, box_size=12, border=4)
    qr.add_data(address)
    qr.make(fit=True)
    img = qr.make_image(fill_color="black", back_color="white").convert("RGB")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()
