"""Withdrawal helpers for on-chain transfers out of the user's True Markets wallet.

Everything here is driven by live True Markets data: balances from GET /v1/gateway/balances and
asset metadata (id, venue, chain, decimals, networks) from GET /v1/gateway/assets. Nothing moves
funds; the bot only calls the transfer API after the user taps Confirm Withdrawal.
"""
from __future__ import annotations

import html
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN

CHAIN_LABELS = {
    "solana": "Solana",
    "sol": "Solana",
    "base": "Base",
    "arbitrum": "Arbitrum",
    "ethereum": "Ethereum",
    "eth": "Ethereum",
    "robinhood": "Robinhood Chain",
    "optimism": "Optimism",
    "polygon": "Polygon",
    "bitcoin": "Bitcoin",
    "btc": "Bitcoin",
    "bsc": "BNB Chain",
    "avalanche": "Avalanche",
}

SOLANA_NETWORKS = {"solana", "sol"}
BITCOIN_NETWORKS = {"bitcoin", "btc"}
EVM_NETWORKS = {"base", "arbitrum", "ethereum", "eth", "robinhood", "optimism", "polygon", "bsc", "bnb",
                "avalanche", "linea", "zksync", "scroll", "blast", "mantle", "celo", "gnosis"}
# Chains that are not an on-chain withdrawal destination for a wallet address.
UNSUPPORTED_CHAINS = {"hypercore-spot", "hypercore-perp", "hypercore"}

_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_INDEX = {c: i for i, c in enumerate(_B58)}
_EVM_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
_AMOUNT_RE = re.compile(r"^(?:\d+(?:\.\d*)?|\.\d+)$")

STATUS_LABELS = {
    "awaiting_signature": "✍️ Awaiting signature",
    "pending": "⏳ Pending",
    "completed": "✅ Completed",
    "failed": "❌ Failed",
}


def chain_label(chain: str | None) -> str:
    c = str(chain or "").lower()
    if not c:
        return ""
    return CHAIN_LABELS.get(c, c.replace("-", " ").replace("_", " ").title())


def network_family(network: str | None) -> str | None:
    n = str(network or "").lower()
    if n in SOLANA_NETWORKS:
        return "solana"
    if n in BITCOIN_NETWORKS:
        return "bitcoin"
    if n in EVM_NETWORKS:
        return "evm"
    return None


def _b58decode(s: str) -> bytes | None:
    num = 0
    for ch in s:
        if ch not in _B58_INDEX:
            return None
        num = num * 58 + _B58_INDEX[ch]
    body = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    pad = len(s) - len(s.lstrip("1"))
    return b"\x00" * pad + body


def validate_address(network: str | None, address: str) -> tuple[bool, str]:
    """Return (ok, cleaned_address_or_error_hint) for the destination network."""
    addr = (address or "").strip()
    fam = network_family(network)
    label = chain_label(network) or "this network"
    if not addr:
        return False, "Please paste the destination wallet address."
    if any(ch.isspace() for ch in addr):
        return False, "That address contains spaces. Please paste only the wallet address."
    if fam == "solana":
        raw = _b58decode(addr) if 32 <= len(addr) <= 44 else None
        if raw is None or len(raw) != 32:
            return False, ("That doesn't look like a Solana address. A Solana address is 32–44 letters and "
                           "numbers (no 0, O, I or l). Please check it and paste it again.")
        return True, addr
    if fam == "evm":
        if not _EVM_RE.match(addr):
            return False, (f"That doesn't look like a {label} address. {label} uses EVM addresses: "
                           "0x followed by 40 letters and numbers. Please check it and paste it again.")
        if addr.lower() == "0x" + "0" * 40:
            return False, "That is the zero address, which would burn the funds. Please paste your wallet address."
        return True, addr
    if fam == "bitcoin":
        low = addr.lower()
        ok = False
        if low.startswith("bc1"):
            ok = bool(re.match(r"^bc1[02-9ac-hj-np-z]{11,71}$", low)) and (addr == low or addr == addr.upper())
        elif addr[0] in "13":
            raw = _b58decode(addr)
            ok = raw is not None and 26 <= len(addr) <= 35 and len(raw) == 25
        if not ok:
            return False, ("That doesn't look like a Bitcoin address. Bitcoin addresses start with bc1, 1 or 3. "
                           "Please check it and paste it again.")
        return True, addr
    # Unknown network family: accept a plausible single-token address rather than guessing a format.
    if 20 <= len(addr) <= 120 and re.match(r"^[A-Za-z0-9:_\-]+$", addr):
        return True, addr
    return False, f"That address doesn't look valid for {label}. Please check it and paste it again."


def to_decimal(x) -> Decimal:
    try:
        d = Decimal(str(x if x is not None else "0").strip())
        return d if d.is_finite() else Decimal(0)
    except (InvalidOperation, ValueError):
        return Decimal(0)


def plain(d: Decimal) -> str:
    """Decimal string without scientific notation and without trailing zeros."""
    s = format(d, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def quantize_down(d: Decimal, decimals: int | None) -> Decimal:
    if decimals is None:
        return d
    q = Decimal(1).scaleb(-int(decimals))
    return d.quantize(q, rounding=ROUND_DOWN)


def validate_amount(text: str, available: Decimal, decimals: int | None = None) -> tuple[bool, Decimal | None, str]:
    raw = (text or "").strip().replace(",", "")
    if raw.startswith("$"):
        raw = raw[1:].strip()
    if not raw:
        return False, None, "Please type an amount, for example 5 or 12.5."
    if not _AMOUNT_RE.match(raw):
        return False, None, "Please enter the amount as a plain number, for example 5 or 12.5."
    amount = Decimal(raw)
    if amount <= 0:
        return False, None, "The amount must be greater than 0."
    if decimals is not None:
        exp = -amount.normalize().as_tuple().exponent if amount.normalize().as_tuple().exponent < 0 else 0
        if exp > int(decimals):
            return False, None, f"This asset supports up to {int(decimals)} decimal places."
    if amount > available:
        return False, None, f"That's more than your available balance of {plain(available)}."
    return True, amount, ""


def percent_amount(available: Decimal, pct: str, decimals: int | None = None) -> Decimal:
    if pct == "max":
        amt = available
    else:
        amt = available * Decimal(pct) / Decimal(100)
    amt = quantize_down(amt, decimals)
    return amt if amt > 0 else Decimal(0)


def _asset_networks(asset: dict) -> list[str]:
    out: list[str] = []
    for n in asset.get("networks") or []:
        if isinstance(n, dict):
            names = [n.get("network")] + list(n.get("compatible_networks") or [])
        else:
            names = [n]
        for name in names:
            name = str(name or "").lower().strip()
            if name and name not in out and name not in UNSUPPORTED_CHAINS:
                out.append(name)
    return out


def withdrawable_assets(balances: list[dict], catalog: list[dict]) -> list[dict]:
    """Balance rows with available > 0 matched to catalog metadata, with their withdrawal networks."""
    by_id = {str(a.get("id")): a for a in catalog if a.get("id")}
    out: list[dict] = []
    for b in balances:
        avail = to_decimal(b.get("available"))
        if avail <= 0:
            continue
        venue = str(b.get("venue") or "").lower()
        asset = by_id.get(str(b.get("asset_id") or ""))
        if asset is None:
            sym = str(b.get("symbol") or "").upper()
            chain = b.get("chain")
            for a in catalog:
                if (str(a.get("symbol") or "").upper() == sym and str(a.get("venue") or "").lower() == venue
                        and (a.get("chain") or None) == (chain or None)):
                    asset = a
                    break
        asset = asset or {}
        asset_id = str(b.get("asset_id") or asset.get("id") or "")
        if not asset_id:
            continue
        chain = str(b.get("chain") or asset.get("chain") or "").lower() or None
        venue = venue or str(asset.get("venue") or "").lower()
        nets = _asset_networks(asset)
        if venue == "cefi":
            if not nets:
                continue  # exchange-held CeFi asset with no withdrawal rail
            send_network = True
        else:
            if chain in UNSUPPORTED_CHAINS:
                continue
            if not nets:
                nets = [chain] if chain else []
            if not nets:
                continue
            send_network = False
        decimals = b.get("decimals", asset.get("decimals"))
        try:
            decimals = int(decimals) if decimals is not None else None
        except (TypeError, ValueError):
            decimals = None
        out.append({
            "asset_id": asset_id,
            "symbol": str(b.get("symbol") or asset.get("symbol") or "").upper(),
            "venue": venue,
            "chain": chain,
            "networks": nets,
            "send_network": send_network,
            "available": avail,
            "total": to_decimal(b.get("total")),
            "decimals": decimals,
        })
    out.sort(key=lambda a: (not (a["symbol"] in ("USDC", "PYUSD", "USDG", "UUSD")), a["symbol"], a["chain"] or ""))
    return out


def asset_button_label(a: dict) -> str:
    where = chain_label(a.get("chain")) if a.get("venue") != "cefi" else "Exchange"
    label = f"{a['symbol']} · {plain(a['available'])}"
    return f"{label} ({where})" if where else label


def asset_where(a: dict) -> str:
    if a.get("venue") == "cefi":
        return "Exchange balance"
    return chain_label(a.get("chain"))


def confirm_text(a: dict, network: str, address: str, amount: Decimal) -> str:
    return (
        "💸 <b>Confirm withdrawal</b>\n\n"
        f"<b>Asset:</b> {html.escape(a['symbol'])}\n"
        f"<b>Network:</b> {html.escape(chain_label(network))}\n"
        f"<b>Amount:</b> {plain(amount)} {html.escape(a['symbol'])}\n"
        f"<b>Destination:</b>\n<code>{html.escape(address)}</code>\n\n"
        "⚠️ <b>Withdrawals are final.</b> Once sent, this transfer can't be reversed. "
        f"Double-check the address and make sure it can receive {html.escape(a['symbol'])} on "
        f"{html.escape(chain_label(network))}. A wrong address or network can mean lost funds.\n\n"
        "Nothing is sent until you tap <b>✅ Confirm Withdrawal</b>."
    )


def status_label(status) -> str:
    s = str(status or "").lower()
    return STATUS_LABELS.get(s, html.escape(s.replace("_", " ").title()) if s else "Unknown")


def receipt_text(t: dict, a: dict | None = None, network: str | None = None, address: str | None = None,
                 amount: Decimal | None = None) -> str:
    sym = str(t.get("asset_symbol") or (a or {}).get("symbol") or "")
    net = t.get("network") or t.get("chain") or network
    qty = t.get("qty") if t.get("qty") not in (None, "") else (plain(amount) if amount is not None else "")
    to = t.get("to") or address or ""
    status = str(t.get("status") or "").lower()
    head = {"completed": "✅ <b>Withdrawal completed</b>", "failed": "❌ <b>Withdrawal failed</b>",
            "pending": "⏳ <b>Withdrawal submitted</b>"}.get(status, "💸 <b>Withdrawal update</b>")
    lines = [head, "",
             f"<b>Asset:</b> {html.escape(sym)}",
             f"<b>Network:</b> {html.escape(chain_label(net))}",
             f"<b>Amount:</b> {html.escape(str(qty))} {html.escape(sym)}",
             f"<b>Destination:</b>\n<code>{html.escape(str(to))}</code>",
             f"<b>Status:</b> {status_label(status)}",
             f"<b>Transfer ID:</b> <code>{html.escape(str(t.get('id') or ''))}</code>"]
    fee = t.get("fee")
    if fee not in (None, "", "0") and to_decimal(fee) > 0:
        lines.append(f"<b>Network fee:</b> {html.escape(str(fee))} {html.escape(sym)}")
    if t.get("received") not in (None, "") and status == "completed":
        lines.append(f"<b>Received:</b> {html.escape(str(t.get('received')))} {html.escape(sym)}")
    if t.get("tx_hash"):
        lines.append(f"<b>Tx hash:</b>\n<code>{html.escape(str(t.get('tx_hash')))}</code>")
    if t.get("explorer_url"):
        lines.append(f"<a href=\"{html.escape(str(t.get('explorer_url')))}\">View on explorer</a>")
    if t.get("failure_reason"):
        lines.append(f"<b>Reason:</b> {html.escape(str(t.get('failure_reason')))}")
    if status == "pending":
        lines += ["", "The network hasn't confirmed it yet. Tap <b>🔄 Check Status</b> in a moment."]
    elif status == "awaiting_signature":
        lines += ["", "This transfer was created but not executed. It won't be sent unless it is signed."]
    return "\n".join(lines)


def _short_time(value) -> str:
    if not value:
        return ""
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%d %b %H:%M UTC")
    except ValueError:
        return str(value)[:16]


def outgoing_transfers(transfers: list[dict]) -> list[dict]:
    return [t for t in transfers if str(t.get("direction") or "out").lower() == "out" and not t.get("suspected_spam")]


def recent_text(transfers: list[dict], limit: int = 10) -> str:
    rows = outgoing_transfers(transfers)[:limit]
    lines = ["📜 <b>Recent withdrawals</b>", ""]
    if not rows:
        lines.append("No withdrawals yet.")
        return "\n".join(lines)
    for t in rows:
        sym = html.escape(str(t.get("asset_symbol") or ""))
        net = chain_label(t.get("network") or t.get("chain"))
        to = str(t.get("to") or "")
        short_to = to if len(to) <= 14 else f"{to[:6]}…{to[-4:]}"
        when = _short_time(t.get("created_at"))
        line = (f"• {html.escape(str(t.get('qty') or ''))} {sym}"
                + (f" on {html.escape(net)}" if net else "")
                + f" → <code>{html.escape(short_to)}</code>\n   {status_label(t.get('status'))}"
                + (f" · {html.escape(when)}" if when else ""))
        if t.get("tx_hash"):
            h = str(t["tx_hash"])
            line += f"\n   Tx: <code>{html.escape(h if len(h) <= 20 else h[:10] + '…' + h[-6:])}</code>"
        lines.append(line)
    return "\n".join(lines)


def friendly_error(exc: Exception) -> str:
    status = getattr(exc, "status", None)
    body = getattr(exc, "body", None)
    code = str(getattr(exc, "code", "") or "")
    msg = ""
    if isinstance(body, dict):
        msg = str(body.get("message") or "")
        code = code or str(body.get("code") or "")
    low = (code + " " + msg).lower()
    if "funds_allocated" in low or status == 422:
        return ("Some of these funds are held by open orders. Cancel those orders (or stop Auto Trade) "
                "and try again.")
    if "release_settling" in low or status == 409:
        return "Your funds are still settling from CeFi trading. Please wait a minute and try again."
    if status == 400:
        return "True Markets rejected this withdrawal" + (f": {html.escape(msg)}" if msg else ".") 
    if status in (401, 403):
        return "True Markets didn't authorize this withdrawal. Reconnect your API key with /connect and try again."
    if status == 429:
        return "Too many withdrawal requests right now. Please wait a minute and try again."
    if msg:
        return "True Markets couldn't complete this withdrawal: " + html.escape(msg)
    return "True Markets couldn't complete this withdrawal right now. Please try again shortly."
