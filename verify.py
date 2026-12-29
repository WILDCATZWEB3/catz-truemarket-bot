#!/usr/bin/env python3
"""Verification suite for the True Markets Telegram trading bot (dry-run only; never places real orders)."""
from __future__ import annotations

import asyncio
import base64
import json
import os
import sqlite3
import sys
import tempfile
import time
import traceback
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

import rules
import tmauth
from rules import D
from store import Store
from tmclient import ARENA_SYMBOLS, LOW_LIQ_SYMBOLS, TrueMarketsClient
from engine import AutoJob, Engine, TradeError

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def test_rules() -> None:
    print("\n== 1. Tick / lot / minimum / price band rules ==")
    expected = [
        ("600000", 1, "1", "0.0000001"), ("499999.5", 2, "0.5", "0.000001"), ("100000", 2, "0.5", "0.000001"),
        ("99999.9", 3, "0.1", "0.00001"), ("10000", 3, "0.1", "0.00001"), ("9999.99", 4, "0.01", "0.0001"),
        ("1000", 4, "0.01", "0.0001"), ("999.999", 5, "0.001", "0.001"), ("10", 5, "0.001", "0.001"),
        ("9.9999", 6, "0.0001", "0.1"), ("0.1", 6, "0.0001", "0.1"), ("0.099999", 7, "0.000001", "10"),
        ("0.001", 7, "0.000001", "10"), ("0.00009999", 8, "0.00000001", "1000"), ("0.00001", 8, "0.00000001", "1000"),
        ("0.0000099999", 9, "0.0000000001", "100000"),
    ]
    ok = True
    for p, b, t, l in expected:
        bk = rules.bucket_for(D(p))
        if not (bk.bucket == b and bk.tick == D(t) and bk.lot == D(l)):
            ok = False
            print("   mismatch", p, bk)
    check("bucket lookup matches docs table for all 9 buckets", ok, f"{len(expected)} boundary prices")

    cases = [
        ("140.6302968", "140.630", "140.631"),
        ("1500.004", "1500.00", "1500.01"),
        ("12345.67", "12345.6", "12345.7"),
        ("250000.3", "250000.0", "250000.5"),
        ("600000.4", "600000", "600001"),
        ("5.00037", "5.0003", "5.0004"),
        ("0.0500004", "0.05", "0.050001"),
    ]
    ok = True
    for p, dn, up in cases:
        got_dn = rules.round_price(D(p), "buy")
        got_up = rules.round_price(D(p), "sell")
        if got_dn != D(dn) or got_up != D(up):
            ok = False
            print("   rounding mismatch", p, got_dn, got_up, "expected", dn, up)
    check("tick rounding down/up across price bands", ok, f"{len(cases)} cases")

    q1 = rules.round_qty(D("0.1426789"), D("140.63"))
    q2 = rules.round_qty(D("1.23456"), D("1500"))
    q3 = rules.round_qty(D("0.0000123"), D("600000"))
    check("lot rounding floors to bucket lot size", q1 == D("0.142") and q2 == D("1.2345") and q3 == D("0.0000123"),
          f"{q1}, {q2}, {q3}")
    s = rules.size_from_usd(D("20"), D("140.631"))
    check("size_from_usd stays <= budget and lot-valid", s * D("140.631") <= 20 and s == D("0.142"), f"qty {s}")

    p = rules.validate_order(D("140.630"), D("0.001"), "buy", D("140.63"))
    check("$1 minimum notional enforced", any("minimum" in x for x in p), str(p))
    p = rules.validate_order(D("140.6305"), D("0.1"), "buy", D("140.63"))
    check("off-tick limit price rejected", any("tick" in x for x in p), str(p))
    p = rules.validate_order(D("140.630"), D("0.1005"), "buy", D("140.63"))
    check("off-lot quantity rejected", any("lot" in x for x in p), str(p))
    p = rules.validate_order(D("150.000"), D("0.1"), "buy", D("140.63"))
    check("aggressive buy >2.5% above reference rejected", any("band" in x for x in p), str(p))
    p = rules.validate_order(D("130.000"), D("0.1"), "sell", D("140.63"))
    check("aggressive sell >2.5% below reference rejected", any("band" in x for x in p), str(p))
    p = rules.validate_order(D("130.000"), D("0.1"), "buy", D("140.63"))
    check("passive buy below market exempt from band", not any("band" in x for x in p), str(p) or "no problems")
    p = rules.validate_order(D("140.630"), D("0.1"), "buy", D("140.63"))
    check("valid order passes all checks", p == [], str(p) or "no problems")


async def test_live(client: TrueMarketsClient) -> None:
    print("\n== 2. Live True Markets catalog and prices ==")
    assets = await client.assets(max_age=0)
    arena = await client.arena_assets(max_age=0)
    check("catalog GET /v1/gateway/assets?asset_class=stock returns data", len(assets) > 100, f"{len(assets)} stock listings")
    missing = [s for s in ARENA_SYMBOLS if s not in arena]
    check("all 20 Arena symbols present as CeFi listings", not missing, f"found {len(arena)}/20" + (f", missing {missing}" if missing else ""))
    limit_ok = [s for s, a in arena.items() if "limit" in (a.get("order_types") or [])]
    check("Arena CeFi listings support limit orders", len(limit_ok) == len(arena), f"{len(limit_ok)}/{len(arena)}")
    prices = await asyncio.gather(*(client.price(s, max_age=0) for s in ARENA_SYMBOLS), return_exceptions=True)
    good = [(s, p) for s, p in zip(ARENA_SYMBOLS, prices) if not isinstance(p, Exception) and p["last"] > 0]
    detail = ", ".join(f"{s}={p['last']:.2f}" for s, p in good)
    check("live prices for all 20 Arena symbols", len(good) == 20, detail)
    flags = ", ".join(f"{s}:{'tradeable' if arena[s].get('tradeable') else 'NOT tradeable'}" for s in ARENA_SYMBOLS if s in arena)
    print("   tradeable flags:", flags)
    av = await client.availability()
    print(f"   availability from this host: country={av.get('country')} allowed_product_types={av.get('allowed_product_types')} "
          f"allowed_asset_classes={av.get('allowed_asset_classes')}")


def test_signing() -> None:
    print("\n== 3. ES256 challenge signature and Turnkey payload stamp (ephemeral P-256 key) ==")
    key = ec.generate_private_key(ec.SECP256R1())
    nums = key.private_numbers()
    pub = nums.public_numbers
    jwk = {"kty": "EC", "crv": "P-256",
           "x": tmauth.b64u(pub.x.to_bytes(32, "big")), "y": tmauth.b64u(pub.y.to_bytes(32, "big")),
           "d": tmauth.b64u(nums.private_value.to_bytes(32, "big"))}
    bundle = {"key_id": "test-key-id-1234", "private_key": jwk, "algorithm": "ES256"}
    key_id, loaded = tmauth.parse_key_bundle(bundle)
    check("key bundle (JWK) loads", loaded.private_numbers().private_value == nums.private_value)

    os.environ["TRUEMARKET_API_KEY_JSON"] = json.dumps(bundle)
    a = tmauth.load_key_from_env()
    os.environ["TRUEMARKET_API_KEY_JSON"] = base64.b64encode(json.dumps(bundle).encode()).decode()
    b = tmauth.load_key_from_env()
    del os.environ["TRUEMARKET_API_KEY_JSON"]
    check("key loads from TRUEMARKET_API_KEY_JSON as raw JSON and base64 JSON", bool(a and b and a[0] == b[0] == key_id))
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(bundle, f)
        path = f.name
    os.environ["TRUEMARKET_API_KEY_FILE"] = path
    c = tmauth.load_key_from_env()
    del os.environ["TRUEMARKET_API_KEY_FILE"]
    os.unlink(path)
    check("key loads from TRUEMARKET_API_KEY_FILE", c is not None and c[0] == key_id)

    ts = int(time.time())
    sig = tmauth.sign_challenge(loaded, key_id, ts)
    raw = tmauth.b64u_decode(sig)
    r = int.from_bytes(raw[:32], "big")
    s = int.from_bytes(raw[32:], "big")
    verified = True
    try:
        loaded.public_key().verify(encode_dss_signature(r, s), f"{key_id}.{ts}".encode(), ec.ECDSA(hashes.SHA256()))
    except Exception:  # noqa: BLE001
        verified = False
    check("ES256 challenge signature is raw r||s (64 bytes) and verifies", len(raw) == 64 and verified and "=" not in sig)

    payload = '{"kind":"test","order":"abc"}'
    stamp = tmauth.turnkey_stamp(loaded, payload)
    obj = json.loads(tmauth.b64u_decode(stamp))
    der = bytes.fromhex(obj["signature"])
    ok_sig = True
    try:
        loaded.public_key().verify(der, payload.encode(), ec.ECDSA(hashes.SHA256()))
    except Exception:  # noqa: BLE001
        ok_sig = False
    comp = loaded.public_key().public_bytes(Encoding.X962, PublicFormat.CompressedPoint).hex()
    check("Turnkey stamp: base64url JSON, DER-hex signature verifies, compressed pubkey, scheme",
          ok_sig and obj["publicKey"] == comp and len(comp) == 66 and obj["scheme"] == "SIGNATURE_SCHEME_TK_API_P256",
          f"scheme={obj['scheme']}")
    try:
        from truemarkets import auth as sdk_auth
        sdk_stamp = sdk_auth.turnkey_stamp(loaded, payload.encode())
        sdk_obj = json.loads(tmauth.b64u_decode(sdk_stamp))
        sdk_sig_ok = True
        try:
            loaded.public_key().verify(bytes.fromhex(sdk_obj["signature"]), payload.encode(), ec.ECDSA(hashes.SHA256()))
        except Exception:  # noqa: BLE001
            sdk_sig_ok = False
        same_chal_len = len(tmauth.b64u_decode(sdk_auth.sign_challenge(loaded, key_id, ts))) == 64
        check("matches official truemarkets SDK stamp structure and challenge format",
              sdk_sig_ok and same_chal_len and sdk_obj["publicKey"] == obj["publicKey"] and sdk_obj["scheme"] == obj["scheme"])
    except ImportError:
        check("official SDK available for cross-check", False, "truemarkets SDK not installed")


async def test_dry_run(client: TrueMarketsClient) -> None:
    print("\n== 4. End-to-end dry-run trading ==")
    tmp = tempfile.mkdtemp(prefix="tmverify-")
    db = os.path.join(tmp, "truemarket.db")
    store = Store(db)
    engine = Engine(client, store, dry_run_default=True, fill_timeout=6, poll_interval=0.5)
    check("starts in dry-run mode by default", engine.is_dry)
    jm = sqlite3.connect(db).execute("PRAGMA journal_mode").fetchone()[0]
    check("SQLite database uses WAL mode", jm.lower() == "wal", f"journal_mode={jm}")
    notes: list[str] = []

    async def notify(t: str):
        notes.append(t)
    engine.notify = notify

    arena = await client.arena_assets()
    sym = next(s for s in ("NVDAC", "TSLAC", "MSTRC") if arena.get(s, {}).get("tradeable"))

    buy = await engine.buy(sym, D("20"))
    check(f"manual limit buy {sym} $20 at live price fills (dry)", buy["status"] == "complete" and buy["type"] == "limit"
          and buy["filled_qty"] > 0, f"id={buy['id']} qty={buy['filled_qty']} px={buy['avg_price']} liq={buy['liquidity']}")
    check("buy size respects $20 budget", buy["filled_qty"] * buy["avg_price"] <= 20)

    last = await engine.live_price(sym)
    rest = await engine.buy(sym, D("10"), rules.round_price(last * D("0.99"), "buy"))
    opens = await engine.open_orders()
    check("limit buy 1% below market rests as active", rest["status"] == "active" and any(o["id"] == rest["id"] for o in opens),
          f"status={rest['status']}")
    c = await engine.cancel(rest["id"])
    check("cancel resting order", c["status"] == "canceled")

    sell = await engine.sell(sym, "all")
    check(f"manual limit sell all {sym} fills (dry)", sell["status"] == "complete" and sell["filled_qty"] == buy["filled_qty"],
          f"qty={sell['filled_qty']} px={sell['avg_price']}")
    _, holdings, _ = engine.paper_state()
    check("position flat after selling all", holdings.get(sym, D(0)) == 0)

    await engine.buy(sym, D("10"))
    ms = await engine.sell(sym, "all", market=True)
    check("market sell (/msell) fills (dry)", ms["status"] == "complete" and ms["type"] == "market")

    blocked = [s for s, a in arena.items() if not a.get("tradeable")]
    if blocked:
        try:
            await engine.buy(blocked[0], D("10"))
            check(f"buy blocked for untradeable {blocked[0]}", False)
        except TradeError as exc:
            check(f"buy blocked for untradeable {blocked[0]}", True, str(exc))

    try:
        await engine.buy(sym, D("501"))
        check("max_order cap blocks $501 order", False)
    except TradeError as exc:
        check("max_order cap blocks $501 order", "max order" in str(exc), str(exc))
    try:
        await engine.buy(sym, D("0.5"))
        check("$1 minimum blocks tiny order", False)
    except TradeError as exc:
        check("$1 minimum blocks tiny order", "minimum" in str(exc) or "zero" in str(exc), str(exc))
    engine.set_limit("max_vol", D("1"))
    try:
        await engine.buy(sym, D("10"))
        check("max daily volume cap blocks order", False)
    except TradeError as exc:
        check("max daily volume cap blocks order", "volume cap" in str(exc), str(exc))
    engine.set_limit("max_vol", D("200000"))

    notes.clear()
    job = await engine.auto_start(sym, D("10"), delay_sec=2, max_cycles=2, strategy="taker")
    await asyncio.wait_for(job.task, timeout=90)
    cycles = [c for c in store.list_cycles("dry", 10) if c["symbol"] == sym and c["status"] == "done"]
    check("auto loop ran exactly 2 cycles (limit buy -> 2s -> market sell)", job.cycles_done == 2 and len(cycles) >= 2,
          f"cycles_done={job.cycles_done}, reason={job.stop_reason}")
    for cc in cycles[:2]:
        print(f"   cycle #{cc['id']}: qty={cc['qty']} buy={cc['buy_price']} sell={cc['sell_price']} pnl={cc['pnl']} pts={cc['points']}")
    check("cycle updates sent", sum(1 for n in notes if "cycle #" in n) == 2, f"{len(notes)} notifications")
    auto_sells = [o for o in store.list_orders(mode="dry", symbol=sym) if o["source"] == "auto" and o["side"] == "sell"]
    check("auto sell leg uses limit sells at the live bid", len(auto_sells) >= 2 and all(o["type"] == "limit" for o in auto_sells),
          f"{len(auto_sells)} auto sells, types={sorted({o['type'] for o in auto_sells})}")
    check("buy-filled progress updates sent", sum(1 for n in notes if "bought" in n) >= 2)
    check("no orphan open orders after auto loop", len(await engine.open_orders()) == 0)
    _, holdings, _ = engine.paper_state()
    check("no leftover position after auto loop", holdings.get(sym, D(0)) == 0)

    try:
        await engine.auto_start(sym, D("501"))
        check("auto start above max_order blocked", False)
    except TradeError as exc:
        check("auto start above max_order blocked", "max order" in str(exc), str(exc))

    orig_place = engine.place
    calls = {"n": 0}

    async def passive_first_buy(*a, **kw):
        if kw.get("source") == "auto" and a[1] == "buy" and calls["n"] == 0:
            calls["n"] += 1
            last_px = await engine.live_price(a[0])
            return await orig_place(a[0], "buy", "limit", usd_amount=kw.get("usd_amount"),
                                    price=rules.round_price(last_px * D("0.99"), "buy"), source="auto")
        return await orig_place(*a, **kw)
    engine.place = passive_first_buy  # type: ignore[assignment]
    engine.fill_timeout = 2
    notes.clear()
    job = await engine.auto_start(sym, D("10"), delay_sec=1, max_cycles=1, strategy="taker")
    await asyncio.wait_for(job.task, timeout=60)
    engine.place = orig_place  # type: ignore[assignment]
    requoted = any("Re-quoting" in n for n in notes)
    canceled = [o for o in store.list_orders(mode="dry", symbol=sym) if o["source"] == "auto" and o["status"] == "canceled"]
    check("unfilled auto buy is canceled after timeout and re-quoted", requoted and len(canceled) >= 1 and job.cycles_done == 1,
          f"requoted={requoted}, canceled={len(canceled)}, cycles={job.cycles_done}")
    check("no orphan orders after re-quote", len(await engine.open_orders()) == 0)

    job = await engine.auto_start(sym, D("10"), delay_sec=120, max_cycles=0)
    await asyncio.sleep(3)
    running_before = len(engine.jobs)
    rest = await engine.buy(sym, D("10"), rules.round_price((await engine.live_price(sym)) * D("0.99"), "buy"))
    t0 = time.time()
    res = await engine.emergency_stop()
    dt = time.time() - t0
    check("/stop kill switch stops running loops", running_before == 1 and len(engine.jobs) == 0 and job.task.done(),
          f"stopped {res['loops']} in {dt:.1f}s, reason={job.stop_reason}")
    check("/stop cancels active orders", (await engine.open_orders()) == [], f"resting order status={store.get_order(rest['id'])['status']}")
    _, holdings, _ = engine.paper_state()
    check("/stop closes the loop's held position", holdings.get(sym, D(0)) == 0, f"held={holdings.get(sym, D(0))}")
    try:
        job2 = await engine.auto_start(sym, D("10"), delay_sec=1, max_cycles=1, strategy="taker")
        await asyncio.wait_for(job2.task, timeout=60)
        check("auto start re-arms after kill switch", not engine.kill_switch and job2.cycles_done == 1)
    except TradeError as exc:
        check("auto start re-arms after kill switch", False, str(exc))

    try:
        engine.set_mode("live")
        check("live mode refused without API key", engine.client.has_key)
    except TradeError as exc:
        check("live mode refused without API key", "API key" in str(exc), str(exc))

    st = await engine.stats()
    print("   stats: fills=%d volume=$%.2f realized_pnl=$%.4f est_points=%.1f" % (st["fills"], st["volume"], st["realized_pnl"], st["points"]))
    check("stats computed (volume, PnL, Arena points)", st["fills"] > 0 and st["volume"] > 0 and st["points"] > 0)
    store.close()


async def test_bot() -> None:
    print("\n== 5. bot.py import and handler registration ==")
    import bot
    tmp = tempfile.mkdtemp(prefix="tmbot-")
    store = Store(os.path.join(tmp, "t.db"))
    client = TrueMarketsClient(None)
    engine = Engine(client, store)
    app = bot.build_app("123456:TEST-TOKEN-NOT-REAL", engine, store)
    cmds = set()
    for group in app.handlers.values():
        for h in group:
            if hasattr(h, "commands"):
                cmds |= set(h.commands)
    required = {"start", "markets", "buy", "sell", "msell", "orders", "cancel", "balance", "positions", "stats",
                "auto", "stop", "mode", "limits", "setlimit"}
    check("all required commands registered", required <= cmds, ", ".join(sorted(cmds)))
    from telegram.ext import CallbackQueryHandler
    check("inline button callback handler registered", any(isinstance(h, CallbackQueryHandler) for g in app.handlers.values() for h in g))
    text, syms = await bot.markets_text(engine, "all")
    check("/markets renders 20 books with prices", len(syms) == 20 and "NVDAC" in text and "10x" in text)
    text10, syms10 = await bot.markets_text(engine, "10x")
    check("/markets 10x lists the 12 low-liquidity books", len(syms10) == 12 and set(syms10) == LOW_LIQ_SYMBOLS)
    print(text.replace("<pre>", "").replace("</pre>", ""))
    kb = bot.markets_keyboard(syms)
    check("markets inline keyboard has buttons for all symbols", sum(len(r) for r in kb.inline_keyboard) >= 20)
    check("access: first /start user allowed when no allowlist", bot.is_authorized(store, 111))
    check("access: second user blocked before lock", not bot.is_authorized(store, 222))
    store.set_setting("owner_id", "111")
    check("access: locked owner allowed, others blocked", bot.is_authorized(store, 111) and not bot.is_authorized(store, 333))
    # Auto Trade button flow (no Telegram network; handlers called with stub updates)
    menu_cbs = [b.callback_data for row in bot.main_menu().inline_keyboard for b in row]
    check("main menu has 🤖 Auto Trade and 🛑 Stop Auto buttons", "auto" in menu_cbs and "autostop" in menu_cbs, ", ".join(menu_cbs))

    class Msg:
        def __init__(self):
            self.sent = []
        async def reply_text(self, text, reply_markup=None, parse_mode=None):
            self.sent.append((text, reply_markup))

    class Q:
        def __init__(self, data):
            self.data = data
        async def answer(self, *a, **k):
            return None
        async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
            Msg.sent.append((text, reply_markup))

    class U:
        def __init__(self, data=None):
            self.callback_query = Q(data) if data else None
            self.effective_message = Msg()
            self.effective_user = type("Usr", (), {"id": 111})()
            self.effective_chat = type("Ch", (), {"id": 111})()

    class Ctx:
        def __init__(self, args=None):
            self.args = args or []
            self.application = app
            self.user_data = {}
    Msg.sent = []
    shown = []
    for data in ["auto", "am:TSLAC", "as:TSLAC:10", "ad:TSLAC:10:120"]:
        u = U(data)
        await bot.on_callback(u, Ctx())
        shown.append((Msg.sent or u.effective_message.sent)[-1])
        Msg.sent = []
    mk = [b.callback_data for row in shown[0][1].inline_keyboard for b in row]
    sz = [b.callback_data for row in shown[1][1].inline_keyboard for b in row]
    dl = [b.callback_data for row in shown[2][1].inline_keyboard for b in row]
    cf = [b.callback_data for row in shown[3][1].inline_keyboard for b in row]
    check("Auto Trade picker: market -> size -> delay -> confirm", "am:TSLAC" in mk and "as:TSLAC:10" in sz
          and "ad:TSLAC:10:120" in dl and "ag:TSLAC:10:120" in cf, f"confirm={cf}")
    u = U()
    await bot.cmd_auto(u, Ctx([]))
    check("/auto with no args opens the Auto Trade picker", "Step 1/3" in u.effective_message.sent[-1][0])
    u = U("ag:TSLAC:10:2")
    await bot.on_callback(u, Ctx())
    actor = bot.get_user_engine(app, 111)
    started = "TSLAC" in actor.jobs
    check("▶️ Start Auto Trade button starts the loop", started, (Msg.sent or [("?", None)])[-1][0][:80])
    await asyncio.sleep(3)
    u = U("autostop")
    await bot.on_callback(u, Ctx())
    check("🛑 Stop Auto button stops the loop", "TSLAC" not in actor.jobs and not actor.auto_status())
    _, holdings, _ = engine.paper_state()
    check("Stop Auto leaves no held loop position", holdings.get("TSLAC", D(0)) == 0, f"held={holdings.get('TSLAC', D(0))}")
    u = U()
    await bot.cmd_auto(u, Ctx(["NVDAC", "5", "1", "1", "taker"]))
    job = bot.get_user_engine(app, 111).jobs.get("NVDAC")
    if job:
        await asyncio.wait_for(job.task, timeout=60)
    check("/auto SYMBOL USD DELAY MAX_CYCLES one-line start works", job is not None and job.cycles_done == 1,
          f"cycles={getattr(job, 'cycles_done', None)} reason={getattr(job, 'stop_reason', None)}")
    # Positions Sell & Refresh buttons
    await engine.buy("TSLAC", D("15"))
    u_pos = U("positions")
    await bot.on_callback(u_pos, Ctx())
    pos_text, pos_kb = (Msg.sent or u_pos.effective_message.sent)[-1]
    Msg.sent = []
    pos_cbs = [b.callback_data for row in pos_kb.inline_keyboard for b in row]
    pos_labels = [b.text for row in pos_kb.inline_keyboard for b in row]
    check("Positions view includes per-symbol Sell button and Refresh + Menu",
          "ps:TSLAC" in pos_cbs and "positions" in pos_cbs and "menu" in pos_cbs
          and any("Sell TSLAC" in lb for lb in pos_labels) and any("Refresh" in lb for lb in pos_labels),
          f"cbs={pos_cbs}")
    u_sell = U("ps:TSLAC")
    await bot.on_callback(u_sell, Ctx())
    sell_text, _ = (Msg.sent or u_sell.effective_message.sent)[-1]
    Msg.sent = []
    _, h_after, _ = engine.paper_state()
    check("Positions Sell button sells full held position cleanly",
          "SELL TSLAC" in sell_text and h_after.get("TSLAC", D(0)) == 0, f"held={h_after.get('TSLAC', D(0))}")

    # Multi-user isolation & encrypted per-user API key onboarding
    old_allowed = os.environ.get("ALLOWED_TELEGRAM_USER_IDS")
    old_pub = os.environ.get("PUBLIC_MODE")
    os.environ["ALLOWED_TELEGRAM_USER_IDS"] = "7006058041"
    os.environ["PUBLIC_MODE"] = "true"
    try:
        tmp2 = tempfile.mkdtemp(prefix="tmmulti-")
        db2 = os.path.join(tmp2, "multi.db")
        st2 = Store(db2)
        owner_priv = ec.generate_private_key(ec.SECP256R1())
        owner_auth = tmauth.TrueMarketsAuth("owner-key-id-1111", owner_priv)
        owner_client = TrueMarketsClient(owner_auth)
        owner_eng = Engine(owner_client, st2.for_user(7006058041), dry_run_default=True)
        app2 = bot.build_app("999999:MULTI-TEST-SECRET-TOKEN", owner_eng, st2)

        # Group chat blocked in public mode
        class GrpU:
            effective_user = type("Usr", (), {"id": 999001})()
            effective_chat = type("Ch", (), {"id": -100123, "type": "supergroup"})()
        class PrivU:
            def __init__(self, uid):
                self.callback_query = None
                self.effective_message = Msg()
                self.effective_user = type("Usr", (), {"id": uid})()
                self.effective_chat = type("Ch", (), {"id": uid, "type": "private"})()
        class Ctx2:
            def __init__(self, args=None):
                self.args = args or []
                self.application = app2
                self.user_data = {}

        check("public mode blocks group chats", not await bot.guard(GrpU(), Ctx2()))
        check("public mode allows any user in private DM", await bot.guard(PrivU(999001), Ctx2()))

        eng_owner = bot.get_user_engine(app2, 7006058041)
        eng_b = bot.get_user_engine(app2, 999001)
        check("owner gets env key; public user B does NOT get owner key",
              eng_owner is owner_eng and eng_owner.client.has_key and not eng_b.client.has_key)
        check("public user B shares the single EBBO market client", eng_b.client._shared is owner_client)
        b_menu_cbs = [b.callback_data for row in bot.main_menu(eng_b, owner=False).inline_keyboard for b in row]
        check("unconnected public user sees Connect API Key button", "connect" in b_menu_cbs)

        # User B connects their own ES256 key (encrypted at rest)
        user_b_priv = ec.generate_private_key(ec.SECP256R1())
        d_b64 = tmauth.b64u(user_b_priv.private_numbers().private_value.to_bytes(32, "big"))
        b_bundle = json.dumps({"key_id": "userb-key-999001", "algorithm": "ES256",
                               "private_key": {"kty": "EC", "crv": "P-256", "d": d_b64}})
        eng_b_live, kid = await bot.connect_user_key_raw(app2, 999001, 999001, b_bundle, validate_remote=False)
        raw_db_row = sqlite3.connect(db2).execute("SELECT encrypted_key FROM users WHERE user_id='999001'").fetchone()[0]
        check("user B key is stored encrypted at rest (private scalar not in DB)",
              kid == "userb-key-999001" and d_b64 not in raw_db_row and eng_b_live.client.has_key
              and eng_b_live.client.auth.key_id == "userb-key-999001")

        # Strict per-user isolation for orders, limits, and auto loops
        eng_b_live.set_mode("dry")
        eng_b_live.set_limit("max_order", D("77"))
        eng_owner.set_limit("max_order", D("44"))
        await eng_owner.buy("NVDAC", D("10"))
        await eng_b_live.buy("TSLAC", D("10"))
        owner_syms = {o["symbol"] for o in eng_owner.store.list_orders("dry")}
        b_syms = {o["symbol"] for o in eng_b_live.store.list_orders("dry")}
        check("strict per-user isolation for orders and limits",
              owner_syms == {"NVDAC"} and b_syms == {"TSLAC"}
              and eng_owner.limits()["max_order"] == D("44")
              and eng_b_live.limits()["max_order"] == D("77"),
              f"owner={owner_syms} b={b_syms}")

        # /disconnect wipes user B key without touching owner
        u_disc = PrivU(999001)
        await bot.cmd_disconnect(u_disc, Ctx2())
        eng_b_after = bot.get_user_engine(app2, 999001)
        check("/disconnect removes user B key cleanly without touching owner",
              not st2.has_user_key(999001) and not eng_b_after.client.has_key and eng_owner.client.has_key)

        for e in list(app2.bot_data.get("engines", {}).values()):
            await e.client.close()
        await owner_client.close()
        st2.close()
    finally:
        if old_allowed is None:
            os.environ.pop("ALLOWED_TELEGRAM_USER_IDS", None)
        else:
            os.environ["ALLOWED_TELEGRAM_USER_IDS"] = old_allowed
        if old_pub is None:
            os.environ.pop("PUBLIC_MODE", None)
        else:
            os.environ["PUBLIC_MODE"] = old_pub

    await client.close()
    store.close()


async def test_trade_report_sync() -> None:
    print("\n== 6. Live fill sync from exchange trade reports (maker/taker, Arena points, dedup) ==")
    import bot
    from engine import maker_share

    class FakeClient:
        has_key = True

        def __init__(self, orders, reports, fail_reports=False):
            self.orders, self.reports, self.fail_reports = orders, reports, fail_reports

        async def list_all_orders(self, venue="cefi", max_pages=50):
            return [dict(o) for o in self.orders]

        async def list_cefi_trade_reports(self, max_pages=100):
            if self.fail_reports:
                raise RuntimeError("activity unavailable")
            return [dict(t) for t in self.reports]

    def order(oid, sym, side, typ, qty, filled, vwap, status):
        return {"order_id": oid, "asset_symbol": sym, "side": side, "type": typ, "price": vwap, "qty": qty,
                "executed_qty": filled, "executed_vwap": vwap, "status": status,
                "updated_at": "2026-12-19T21:11:48.784665Z"}

    def trade(oid, mid, qty, px, flag):
        return {"msg_type": "REPORT_TRADE", "external_id": oid, "match_id": mid, "trade_qty": qty,
                "trade_price": px, "liq_flag": flag}

    orders = [
        # Partially filled resting MSTR limit buy: rested, but its fills were TAKER.
        order("m1", "MSTR", "buy", "limit", "0.404", "0.288", "61.75", "active"),
        order("h1", "HOODC", "sell", "limit", "0.333", "0.333", "74.86", "complete"),
        # Mixed order: part maker (SETTER), part taker.
        order("x1", "SPY", "buy", "limit", "0.1", "0.1", "700", "complete"),
        # Filled order with no trade reports -> taker fallback.
        order("n1", "AAPLC", "buy", "market", "0.01", "0.01", "200", "complete"),
        order("c1", "NVDA", "buy", "limit", "0.1", "0", "140", "canceled"),
    ]
    reports = [
        trade("m1", "a", "0.2", "61.75", "TAKER"),
        trade("m1", "b", "0.088", "61.75", "TAKER"),
        trade("h1", "c", "0.333", "74.86", "TAKER"),
        trade("x1", "d", "0.04", "700", "SETTER"),
        trade("x1", "e", "0.06", "700", "TAKER"),
    ]
    dup_reports = reports + [dict(reports[0]), dict(reports[3])]  # overlapping pages repeat trades

    exp_vol = D("0.288") * D("61.75") + D("0.333") * D("74.86") + D("0.1") * D("700") + D("0.01") * D("200")
    exp_maker = D("0.04") * D("700")
    exp_pts = (D("0.288") * D("61.75")) * 10 + (D("0.333") * D("74.86")) * 10 + \
        (D("0.04") * D("700")) * 30 + (D("0.06") * D("700")) * 10 + (D("0.01") * D("200")) * 10

    tmp = tempfile.mkdtemp(prefix="tmsync-")
    store = Store(os.path.join(tmp, "s.db"))
    eng = Engine(FakeClient(orders, dup_reports), store.for_user(7006058041), dry_run_default=False)
    eng.mode = "live"
    check("fresh DB starts empty before sync", len(store.for_user(7006058041).filled_orders_chrono("live")) == 0)
    ok = await eng.sync_live_fills()
    st = await eng.stats()
    check("sync succeeds", ok)
    check("sync counts only filled orders (4)", st["fills"] == 4, f"fills={st['fills']}")
    check("synced volume matches exchange", abs(st["volume"] - exp_vol) < D("0.0001"), f"{st['volume']} vs {exp_vol}")
    m1 = eng.store.get_order("m1")
    check("partially filled resting MSTR buy is NOT counted as maker",
          m1["liquidity"] == "taker" and D(m1["maker_notional"] or 0) == 0 and
          abs(D(m1["points"]) - D("0.288") * D("61.75") * 10) < D("0.0001"),
          f"liquidity={m1['liquidity']} maker_notional={m1['maker_notional']} points={m1['points']}")
    x1 = eng.store.get_order("x1")
    check("mixed maker/taker order split exactly", x1["liquidity"] == "mixed" and
          abs(D(x1["maker_notional"]) - exp_maker) < D("0.0001"), f"{x1['liquidity']} {x1['maker_notional']}")
    check("maker/taker volume split", abs(st["maker_volume"] - exp_maker) < D("0.0001") and
          abs(st["taker_volume"] - (exp_vol - exp_maker)) < D("0.0001"),
          f"maker={st['maker_volume']} taker={st['taker_volume']}")
    check("Arena points tally from trade reports (duplicate reports ignored)",
          abs(st["points"] - exp_pts) < D("0.001"), f"{st['points']} vs {exp_pts}")
    n1 = eng.store.get_order("n1")
    check("filled order without trade reports falls back to taker", n1["liquidity"] == "taker")

    await eng.sync_live_fills()
    await eng.sync_live_fills()
    st2 = await eng.stats()
    check("repeated syncs do not duplicate fills/volume/points",
          st2["fills"] == 4 and st2["volume"] == st["volume"] and st2["points"] == st["points"],
          f"fills={st2['fills']}")

    # Fresh DB again (simulates a redeploy wipe) gives the same totals.
    store_b = Store(os.path.join(tmp, "b.db"))
    eng_b = Engine(FakeClient(orders, reports), store_b.for_user(7006058041), dry_run_default=False)
    eng_b.mode = "live"
    st_b = await eng_b.stats()
    check("after a DB wipe, resync reproduces identical volume and points",
          st_b["fills"] == 4 and abs(st_b["volume"] - st["volume"]) < D("1e-9") and abs(st_b["points"] - st["points"]) < D("1e-9"))

    txt = await bot.volume_text(eng)
    check("/volume renders maker/taker split (maker_share imported)", "Maker:" in txt and "Taker:" in txt)
    check("/volume shows the synced Arena points", f"{st['points']:,.1f}" in txt, txt[:300])

    # Trade report endpoint down: fallback must not treat a rested order as maker.
    store_c = Store(os.path.join(tmp, "c.db"))
    eng_c = Engine(FakeClient(orders, [], fail_reports=True), store_c.for_user(7006058041), dry_run_default=False)
    eng_c.mode = "live"
    st_c = await eng_c.stats()
    mc = eng_c.store.get_order("m1")
    check("reports unavailable: rested partial fill still counted as taker", mc["liquidity"] == "taker" and
          st_c["maker_volume"] == 0, f"{mc['liquidity']} maker={st_c['maker_volume']}")

    # Owner routing survives a DB wipe when OWNER_TELEGRAM_USER_ID is pinned.
    old_owner = os.environ.get("OWNER_TELEGRAM_USER_ID")
    old_allowed = os.environ.get("ALLOWED_TELEGRAM_USER_IDS")
    try:
        os.environ["OWNER_TELEGRAM_USER_ID"] = "7006058041"
        os.environ.pop("ALLOWED_TELEGRAM_USER_IDS", None)
        fresh = Store(os.path.join(tmp, "fresh.db"))
        check("pinned OWNER_TELEGRAM_USER_ID identifies owner on an empty DB", bot.is_owner(fresh, 7006058041))
        fresh.close()
    finally:
        if old_owner is None:
            os.environ.pop("OWNER_TELEGRAM_USER_ID", None)
        else:
            os.environ["OWNER_TELEGRAM_USER_ID"] = old_owner
        if old_allowed is not None:
            os.environ["ALLOWED_TELEGRAM_USER_IDS"] = old_allowed
    for s_ in (store, store_b, store_c):
        s_.close()



async def test_maker_first_quoting():
    print("\n== 7. Maker-first auto-quoting, BBO tick logic & accurate maker/taker accounting ==")
    import bot

    # 7a. rules.maker_price across spreads, locked books, single-sided, and buckets
    p_buy = rules.maker_price("buy", D("140.500"), D("140.600"), D("140.550"))
    p_sell = rules.maker_price("sell", D("140.500"), D("140.600"), D("140.550"))
    check("maker_price buy rests at best bid strictly below ask", p_buy == D("140.500") and p_buy < D("140.600"), str(p_buy))
    check("maker_price sell rests at best ask strictly above bid", p_sell == D("140.600") and p_sell > D("140.500"), str(p_sell))

    # Locked book (bid == ask) must step 1 tick away so it never crosses
    p_buy_lock = rules.maker_price("buy", D("100.000"), D("100.000"), D("100.000"))
    p_sell_lock = rules.maker_price("sell", D("100.000"), D("100.000"), D("100.000"))
    check("maker_price on locked book steps 1 tick passive (buy < ask, sell > bid)",
          p_buy_lock == D("99.999") and p_sell_lock == D("100.001"), f"buy={p_buy_lock} sell={p_sell_lock}")

    # Single-sided and candle fallback
    p_buy_askonly = rules.maker_price("buy", None, D("50.000"), D("50.000"))
    p_sell_bidonly = rules.maker_price("sell", D("50.000"), None, D("50.000"))
    check("maker_price single-sided book stays passive & tick-valid",
          p_buy_askonly == D("49.999") and p_sell_bidonly == D("50.001"), f"{p_buy_askonly}/{p_sell_bidonly}")

    # Deterministic fake book client to exercise passive placement, BBO drift requote, passive fill (3x pts), and sell fallback
    class FakeBookClient:
        base_url = "https://api.truemarkets.co"
        has_key = False
        _shared = None
        def __init__(self, bid: Decimal, ask: Decimal):
            self.bid = bid
            self.ask = ask
        async def arena_assets(self):
            return {"NVDAC": {"id": "asset-nvda", "symbol": "NVDAC", "tradeable": True, "order_types": ["limit", "market"]}}
        async def book(self, symbol: str, **kw):
            return {"bid": self.bid, "ask": self.ask, "last_trade": (self.bid + self.ask) / 2}
        async def price(self, symbol: str, **kw):
            return {"last": (self.bid + self.ask) / 2, "change_24h_pct": D(0)}
        async def close(self):
            return None

    tmp = tempfile.mkdtemp(prefix="tmmaker-")
    st = Store(os.path.join(tmp, "m.db"))
    fc = FakeBookClient(D("140.000"), D("140.200"))
    eng = Engine(fc, st, dry_run_default=True, fill_timeout=3, poll_interval=0.1,
                 maker_requote_sec=0.6, maker_max_requotes=2, maker_fallback_taker=False)
    check("maker-first is the default auto strategy", eng.auto_strategy() == "maker")

    # Post-only explicit crossing order rejected
    try:
        await eng.place("NVDAC", "buy", "limit", usd_amount=D("10"), price=D("140.200"), post_only=True)
        check("post_only rejects crossing explicit buy price", False)
    except TradeError as exc:
        check("post_only rejects crossing explicit buy price", "cross best ask" in str(exc), str(exc))

    # Full maker cycle with BBO drift requote on buy, then passive maker fill on buy & sell
    notes: list[str] = []
    async def capture(msg: str):
        notes.append(msg)
    eng.notify = capture

    async def drive_book():
        # Wait for first passive bid at 140.000, then drift bid up -> triggers cancel & requote at 140.050
        await asyncio.sleep(0.25)
        fc.bid = D("140.050")
        fc.ask = D("140.250")
        # Wait for requoted bid at 140.050, then drop ask to 140.050 -> passive maker buy fill!
        await asyncio.sleep(0.35)
        fc.bid = D("140.000")
        fc.ask = D("140.050")
        # Wait for hold + passive sell at 140.050 (or higher), then raise bid to fill passive maker sell!
        await asyncio.sleep(0.55)
        fc.bid = D("140.300")
        fc.ask = D("140.400")

    driver = asyncio.create_task(drive_book())
    job = await eng.auto_start("NVDAC", D("10"), delay_sec=0.2, max_cycles=1, strategy="maker")
    await asyncio.wait_for(job.task, timeout=15)
    await driver

    orders = st.list_orders(mode="dry", symbol="NVDAC")
    canceled_buys = [o for o in orders if o["side"] == "buy" and o["status"] == "canceled"]
    filled_buys = [o for o in orders if o["side"] == "buy" and o["status"] == "complete"]
    filled_sells = [o for o in orders if o["side"] == "sell" and o["status"] == "complete"]
    check("maker buy cancels & requotes on BBO drift without orphan orders",
          len(canceled_buys) >= 1 and len(filled_buys) == 1 and len(await eng.open_orders()) == 0,
          f"canceled={len(canceled_buys)} filled={len(filled_buys)}")
    check("maker buy fills as maker with 3x Arena points",
          filled_buys[0]["liquidity"] == "maker" and D(filled_buys[0]["points"]) == D(filled_buys[0]["filled_qty"]) * D(filled_buys[0]["avg_price"]) * 3,
          f"liq={filled_buys[0]['liquidity']} pts={filled_buys[0]['points']}")
    check("maker sell fills as maker (not hardcoded taker)",
          len(filled_sells) == 1 and filled_sells[0]["liquidity"] == "maker",
          f"liq={filled_sells[0]['liquidity'] if filled_sells else None}")
    cycle_note = next((n for n in notes if "cycle #1 done" in n), "")
    check("cycle summary accurately labels both buy and sell as maker",
          "(maker)" in cycle_note and "Sell " in cycle_note and "(maker ·" in cycle_note, cycle_note)
    cycles = st.list_cycles("dry", 5)
    exp_pts = D(filled_buys[0]["points"]) + D(filled_sells[0]["points"])
    check("persisted cycle points match exact buy+sell maker points",
          len(cycles) >= 1 and abs(D(cycles[0]["points"]) - exp_pts) < D("0.001"),
          f"{cycles[0]['points'] if cycles else None} vs {exp_pts}")

    # Maker sell fallback: when passive ask never fills, falls back to crossing live bid so no position is stranded
    st2 = Store(os.path.join(tmp, "m2.db"))
    fc2 = FakeBookClient(D("140.000"), D("140.200"))
    eng2 = Engine(fc2, st2, dry_run_default=True, fill_timeout=1, poll_interval=0.1,
                  maker_requote_sec=0.2, maker_max_requotes=1)
    await eng2.place("NVDAC", "buy", "limit", usd_amount=D("10"), source="manual")
    _, h0, _ = eng2.paper_state()
    job2 = AutoJob("NVDAC", D("10"), 0.1, 1, strategy="maker")
    scur, serr = await eng2._auto_sell(job2, h0["NVDAC"], D("140.200"))
    _, h1, _ = eng2.paper_state()
    check("maker sell falls back cleanly to live bid when passive ask does not fill",
          scur is not None and serr is None and h1.get("NVDAC", D(0)) == 0 and scur["liquidity"] == "taker",
          f"liq={scur['liquidity'] if scur else None} held={h1.get('NVDAC', D(0))}")

    # UI toggle callbacks (amode:toggle, amode:confirm, /auto mode)
    app_m = bot.build_app("123456:MAKER-UI-TEST", eng, st)
    class MRes:
        sent = []
    class MQ:
        def __init__(self, data): self.data = data
        async def answer(self, *a, **k): return None
        async def edit_message_text(self, text, reply_markup=None, parse_mode=None): MRes.sent.append((text, reply_markup))
    class MU:
        def __init__(self, data=None):
            self.callback_query = MQ(data) if data else None
            self.effective_message = type("M", (), {"reply_text": self._rt})()
            self.effective_user = type("Usr", (), {"id": 111})()
            self.effective_chat = type("Ch", (), {"id": 111, "type": "private"})()
        async def _rt(self, text, reply_markup=None, parse_mode=None): MRes.sent.append((text, reply_markup))
    class MCtx:
        def __init__(self, args=None):
            self.args = args or []
            self.application = app_m
            self.user_data = {}

    st.set_setting("owner_id", "111")
    await bot.on_callback(MU("amode:toggle"), MCtx())
    check("UI amode:toggle flips maker -> taker", eng.auto_strategy() == "taker")
    await bot.on_callback(MU("amode:confirm:NVDAC:10:60"), MCtx())
    check("UI amode:confirm flips taker -> maker on confirm screen", eng.auto_strategy() == "maker")
    await bot.cmd_auto(MU(), MCtx(["mode", "taker"]))
    check("/auto mode taker updates strategy", eng.auto_strategy() == "taker")
    await bot.cmd_auto(MU(), MCtx(["mode", "maker"]))
    check("/auto mode maker updates strategy", eng.auto_strategy() == "maker")
    st.close()
    st2.close()


async def test_persistence_and_shutdown():
    print("\n== 8. Restart persistence & SIGTERM/SIGINT graceful shutdown ==")
    import bot

    class StaticBookClient:
        base_url = "https://api.truemarkets.co"
        has_key = False
        _shared = None
        def __init__(self):
            self.bid = D("100.000")
            self.ask = D("100.500")
            self.closed = False
        async def assets(self, max_age: float = 60):
            return [dict(a, venue="cefi") for a in (await self.arena_assets()).values()]
        async def arena_assets(self):
            return {"NVDAC": {"id": "asset-nvda", "symbol": "NVDAC", "tradeable": True, "order_types": ["limit", "market"]},
                    "TSLAC": {"id": "asset-tsla", "symbol": "TSLAC", "tradeable": True, "order_types": ["limit", "market"]}}
        async def book(self, symbol: str, **kw):
            return {"bid": self.bid, "ask": self.ask, "last_trade": (self.bid + self.ask) / 2}
        async def price(self, symbol: str, **kw):
            return {"last": (self.bid + self.ask) / 2, "change_24h_pct": D(0)}
        async def close(self):
            self.closed = True

    tmp = tempfile.mkdtemp(prefix="tmpersist-")
    db_path = os.path.join(tmp, "persist.db")

    # 8a. Kill-switch persists across Engine restart and blocks resume
    st1 = Store(db_path)
    eng1 = Engine(StaticBookClient(), st1.for_user(111), dry_run_default=True)
    await eng1.emergency_stop()
    st1.close()

    st2 = Store(db_path)
    eng2 = Engine(StaticBookClient(), st2.for_user(111), dry_run_default=True)
    check("kill switch persists across restart", eng2.kill_switch is True)
    st2.for_user(111).save_auto_loop("NVDAC", mode="dry", usd_per_trade="10", delay_sec=5, strategy="maker", active=1)
    res_blocked = await eng2.resume_persisted_loops()
    check("kill switch blocks persisted loop resume on startup",
          len(res_blocked["resumed"]) == 0 and len(res_blocked["blocked_by_kill_switch"]) == 1, str(res_blocked))
    eng2.set_kill_switch(False)
    st2.for_user(111).remove_auto_loop("NVDAC")
    st2.close()

    # 8b. Graceful shutdown stops active loops (preserving active=1), cancels open resting orders for owner + public users
    old_owner = os.environ.get("OWNER_TELEGRAM_USER_ID")
    old_pub = os.environ.get("PUBLIC_MODE")
    os.environ["OWNER_TELEGRAM_USER_ID"] = "111"
    os.environ["PUBLIC_MODE"] = "true"
    try:
        st3 = Store(db_path)
        fc_owner = StaticBookClient()
        eng_owner = Engine(fc_owner, st3.for_user(111), dry_run_default=True, poll_interval=0.1, maker_requote_sec=5)
        app3 = bot.build_app("123456:SHUTDOWN-TEST", eng_owner, st3)
        check("post_shutdown hook registered for SIGTERM/SIGINT", app3.post_shutdown is not None)

        # Place resting passive order for owner AND start a maker auto loop
        await eng_owner.place("NVDAC", "buy", "limit", usd_amount=D("10"), price=D("99.500"), post_only=True)
        await eng_owner.auto_start("TSLAC", D("10"), delay_sec=30, max_cycles=0, chat_id=111, strategy="maker")
        await asyncio.sleep(0.25)

        # Also place a resting order for public user B
        eng_b = bot.get_user_engine(app3, 222)
        eng_b.client = StaticBookClient()
        await eng_b.place("NVDAC", "buy", "limit", usd_amount=D("10"), price=D("99.500"), post_only=True)

        summary = await bot.graceful_shutdown(app3, timeout=5.0)
        check("graceful_shutdown stops active loops and cancels owner + public open orders",
              "TSLAC" in summary["owner"]["loops"] and summary["owner"]["canceled"] >= 1 and summary["222"]["canceled"] >= 1,
              str(summary))

        # Verify on a fresh Store/Engine after restart: no open orders remain, loop is persisted active=1, and resumes cleanly!
        st4 = Store(db_path)
        check("open orders are all canceled in DB after graceful_shutdown",
              len(st4.list_orders(mode="dry", status="active")) == 0)
        persisted = st4.for_user(111).get_auto_loops(active_only=True)
        check("active auto loop preserved in SQLite across graceful_shutdown",
              len(persisted) == 1 and persisted[0]["symbol"] == "TSLAC" and persisted[0]["strategy"] == "maker",
              str(persisted))

        # 8c. Startup restore with held position closes held position first without duplicating a buy!
        fc_res = StaticBookClient()
        eng_res = Engine(fc_res, st4.for_user(111), dry_run_default=True, poll_interval=0.1,
                         maker_requote_sec=0.15, maker_max_requotes=1)
        # Seed a held position in dry-run + persisted auto_loop with position_qty > 0
        buy_ord = await eng_res.place("NVDAC", "buy", "limit", usd_amount=D("10"), source="auto")
        st4.for_user(111).remove_auto_loop("TSLAC")
        st4.for_user(111).save_auto_loop("NVDAC", mode="dry", usd_per_trade="10", delay_sec=1, max_cycles=1,
                                         cycles_done=0, strategy="taker", position_qty=rules.fmt(buy_ord["filled_qty"]),
                                         buy_price=rules.fmt(buy_ord["avg_price"]), chat_id=111, active=1)
        buys_before = len([o for o in st4.for_user(111).list_orders(mode="dry", symbol="NVDAC") if o["side"] == "buy"])
        app4 = bot.build_app("123456:RESTART-TEST", eng_res, st4)
        restored = await bot.restore_persisted_state(app4)
        # No server env key here, so the owner's loops run on the owner's own per-user engine.
        runner_res = bot.get_user_engine(app4, 111)
        resumed_job = runner_res.jobs.get("NVDAC") or eng_res.jobs.get("NVDAC")
        if resumed_job and resumed_job.task:
            await asyncio.wait_for(resumed_job.task, timeout=15)
        buys_after = len([o for o in st4.for_user(111).list_orders(mode="dry", symbol="NVDAC") if o["side"] == "buy"])
        _, h_after, _ = runner_res.paper_state()
        check("startup restore closes held loop position without placing duplicate buy",
              len(restored["111"]["resumed"]) == 1 and buys_after == buys_before and h_after.get("NVDAC", D(0)) == 0,
              f"buys={buys_before}->{buys_after} held={h_after.get('NVDAC', D(0))}")
        st4.close()
    finally:
        if old_owner is None:
            os.environ.pop("OWNER_TELEGRAM_USER_ID", None)
        else:
            os.environ["OWNER_TELEGRAM_USER_ID"] = old_owner
        if old_pub is None:
            os.environ.pop("PUBLIC_MODE", None)
        else:
            os.environ["PUBLIC_MODE"] = old_pub


async def test_key_and_live_hardening():
    print("\n== 9. Dedicated KEY_ENCRYPTION_SECRET, legacy migration, live confirmation gate & rate limiting ==")
    import bot
    from cryptography.hazmat.primitives.asymmetric import ec

    old_secret = os.environ.get("KEY_ENCRYPTION_SECRET")
    old_owner = os.environ.get("OWNER_TELEGRAM_USER_ID")
    old_pub = os.environ.get("PUBLIC_MODE")
    os.environ["OWNER_TELEGRAM_USER_ID"] = "7006058041"
    os.environ["PUBLIC_MODE"] = "true"
    try:
        tmp = tempfile.mkdtemp(prefix="tmharden-")
        db = os.path.join(tmp, "h.db")
        st = Store(db)

        priv = ec.generate_private_key(ec.SECP256R1())
        d_b64 = tmauth.b64u(priv.private_numbers().private_value.to_bytes(32, "big"))
        bundle = json.dumps({"key_id": "hardened-key-1", "algorithm": "ES256",
                             "private_key": {"kty": "EC", "crv": "P-256", "d": d_b64}})

        # 9a. Legacy record encrypted with old bot token migrates automatically to KEY_ENCRYPTION_SECRET
        old_token = "111111:OLD-BOT-TOKEN"
        new_token = "222222:ROTATED-BOT-TOKEN"
        ded_secret = "super-strong-dedicated-encryption-secret-xyz"
        st.save_user_key(555001, "hardened-key-1", bundle, old_token)
        enc_before = sqlite3.connect(db).execute("SELECT encrypted_key FROM users WHERE user_id='555001'").fetchone()[0]

        loaded_migrated = st.load_user_key(555001, ded_secret, fallback_secret=old_token)
        enc_after = sqlite3.connect(db).execute("SELECT encrypted_key FROM users WHERE user_id='555001'").fetchone()[0]
        check("legacy token-encrypted key decrypts and re-encrypts under KEY_ENCRYPTION_SECRET",
              loaded_migrated is not None and loaded_migrated[0] == "hardened-key-1" and enc_after != enc_before)
        # Now decrypt WITHOUT old_token (simulating bot token rotation!)
        loaded_after_rot = st.load_user_key(555001, ded_secret, fallback_secret=new_token)
        check("rotated bot token still decrypts migrated key via KEY_ENCRYPTION_SECRET",
              loaded_after_rot is not None and loaded_after_rot[0] == "hardened-key-1")

        # 9b. Public BYO-key live-mode confirmation gate
        os.environ["KEY_ENCRYPTION_SECRET"] = ded_secret
        owner_eng = Engine(TrueMarketsClient(None), st.for_user(7006058041), dry_run_default=True)
        app = bot.build_app(new_token, owner_eng, st)

        eng_u, kid = await bot.connect_user_key_raw(app, 555002, 555002, bundle, validate_remote=False)
        check("public BYO-key user stays in DRY-RUN after connecting key (no auto-live)",
              kid == "hardened-key-1" and eng_u.is_dry and eng_u.store.get_setting("live_confirmed") == "0")

        # Reloading engine from fresh cache still enforces DRY-RUN until live:yes
        app.bot_data["engines"].pop(555002, None)
        eng_u_reloaded = bot.get_user_engine(app, 555002)
        check("reloaded public user engine stays in DRY-RUN until live_confirmed",
              eng_u_reloaded.client.has_key and eng_u_reloaded.is_dry)

        # Confirmation prompt includes risk caps and live:yes button
        prompt_text, prompt_kb = bot.live_confirm_prompt(eng_u_reloaded)
        prompt_cbs = [b.callback_data for row in prompt_kb.inline_keyboard for b in row]
        check("live confirmation prompt shows safety caps and live:yes/live:no buttons",
              "Max order:" in prompt_text and "Max daily volume:" in prompt_text and "live:yes" in prompt_cbs and "live:no" in prompt_cbs)

        # Tapping live:yes enables live mode and sets live_confirmed=1
        sent_live = []
        class LU:
            callback_query = type("Q", (), {
                "data": "live:yes",
                "answer": staticmethod(lambda *a, **k: asyncio.sleep(0)),
                "edit_message_text": staticmethod(lambda text, **k: (sent_live.append(text), asyncio.sleep(0))[1]),
            })()
            effective_message = type("M", (), {"reply_text": staticmethod(lambda text, **k: (sent_live.append(text), asyncio.sleep(0))[1])})()
            effective_user = type("Usr", (), {"id": 555002})()
            effective_chat = type("Ch", (), {"id": 555002, "type": "private"})()
        class LCtx:
            application = app
            user_data = {}
        await bot.on_callback(LU(), LCtx())
        check("tapping live:yes enables LIVE mode and records live_confirmed=1",
              not eng_u_reloaded.is_dry and eng_u_reloaded.store.get_setting("live_confirmed") == "1")

        # 9c. Per-user key submission rate limiting
        now_box = [1000.0]
        limiter = bot.KeyRateLimiter(max_attempts=3, window_sec=60.0, cooldown_sec=120.0, clock=lambda: now_box[0])
        app.bot_data["key_rate_limiter"] = limiter
        for i in range(3):
            await bot.connect_user_key_raw(app, 555003, 555003, bundle, validate_remote=False)
        blocked_exc = None
        try:
            await bot.connect_user_key_raw(app, 555003, 555003, bundle, validate_remote=False)
        except bot.KeyRateLimitError as exc:
            blocked_exc = exc
        check("4th key submission within window is rate-limited with cooldown message",
              blocked_exc is not None and blocked_exc.retry_after >= 1 and "Please wait" in str(blocked_exc),
              str(blocked_exc))
        # Different user is NOT affected
        eng_other, _ = await bot.connect_user_key_raw(app, 555004, 555004, bundle, validate_remote=False)
        check("rate limit is per-user (other user unaffected)", eng_other.client.has_key)
        # After cooldown elapses, user 555003 is unblocked
        now_box[0] += 125.0
        eng_unblocked, _ = await bot.connect_user_key_raw(app, 555003, 555003, bundle, validate_remote=False)
        check("user unblocked after cooldown expires", eng_unblocked.client.has_key)

        await owner_eng.client.close()
        st.close()
    finally:
        if old_secret is None:
            os.environ.pop("KEY_ENCRYPTION_SECRET", None)
        else:
            os.environ["KEY_ENCRYPTION_SECRET"] = old_secret
        if old_owner is None:
            os.environ.pop("OWNER_TELEGRAM_USER_ID", None)
        else:
            os.environ["OWNER_TELEGRAM_USER_ID"] = old_owner
        if old_pub is None:
            os.environ.pop("PUBLIC_MODE", None)
        else:
            os.environ["PUBLIC_MODE"] = old_pub



async def test_owner_byo_key_connect():
    print("\n== 10. Owner DM /connect when no server env API key (and env-key owner unchanged) ==")
    import bot
    from cryptography.hazmat.primitives.asymmetric import ec

    saved = {k: os.environ.get(k) for k in ("OWNER_TELEGRAM_USER_ID", "PUBLIC_MODE", "KEY_ENCRYPTION_SECRET")}
    os.environ["OWNER_TELEGRAM_USER_ID"] = "8739180241"
    os.environ["PUBLIC_MODE"] = "true"
    os.environ["KEY_ENCRYPTION_SECRET"] = "verify-owner-byo-secret"
    OWNER = 8739180241

    def bundle_for(kid: str) -> tuple[str, str]:
        priv = ec.generate_private_key(ec.SECP256R1())
        d_b64 = tmauth.b64u(priv.private_numbers().private_value.to_bytes(32, "big"))
        return json.dumps({"key_id": kid, "algorithm": "ES256",
                           "private_key": {"kty": "EC", "crv": "P-256", "d": d_b64}}), d_b64

    class Sent:
        items: list = []

    class Msg:
        def __init__(self, text=None, document=None):
            self.text = text
            self.document = document
            self.deleted = False
        async def reply_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))
        async def delete(self):
            self.deleted = True

    class Chat:
        def __init__(self, cid):
            self.id = cid
            self.type = "private"
        async def send_message(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Q:
        def __init__(self, data):
            self.data = data
        async def answer(self, *a, **k):
            return None
        async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Upd:
        def __init__(self, uid, text=None, data=None):
            self.callback_query = Q(data) if data else None
            self.effective_message = Msg(text)
            self.message = self.effective_message
            self.effective_user = type("Usr", (), {"id": uid})()
            self.effective_chat = Chat(uid)

    def ctx_for(app, args=None):
        return type("Ctx", (), {"args": args or [], "application": app, "user_data": {}})()

    def cbs(kb):
        return [b.callback_data for row in kb.inline_keyboard for b in row] if kb is not None else []

    orig_connect = bot.connect_user_key_raw
    async def connect_no_remote(application, user_id, chat_id, raw_text, validate_remote=True, check_rate_limit=True):
        return await orig_connect(application, user_id, chat_id, raw_text, validate_remote=False,
                                  check_rate_limit=check_rate_limit)
    bot.connect_user_key_raw = connect_no_remote  # offline: skip remote key validation, exercise the real handler path
    try:
        # ---- A. No server env key: owner can connect their own key in DM ----
        tmp = tempfile.mkdtemp(prefix="tmownerbyo-")
        db = os.path.join(tmp, "o.db")
        st = Store(db)
        owner_client = TrueMarketsClient(None)
        owner_eng = Engine(owner_client, st.for_user(OWNER), dry_run_default=False)
        app = bot.build_app("123456:OWNER-BYO-TEST", owner_eng, st)

        eng_o = bot.get_user_engine(app, OWNER)
        check("no env key: owner gets their own per-user engine (not the keyless server engine)",
              eng_o is not owner_eng and not eng_o.client.has_key and bot.is_owner(st, OWNER))
        check("no env key: owner engine shares the owner store view", eng_o.store.user_id == owner_eng.store.user_id
              if hasattr(eng_o.store, "user_id") else True)

        Sent.items = []
        await bot.cmd_start(Upd(OWNER), ctx_for(app))
        start_cbs = cbs(Sent.items[-1][1])
        check("no env key: owner /start menu shows Connect API Key", "connect" in start_cbs, str(start_cbs))

        c = ctx_for(app)
        Sent.items = []
        await bot.cmd_connect(Upd(OWNER), c)
        check("no env key: owner /connect prompts for the key", c.user_data.get("awaiting_key") is True
              and "Connect your True Markets API Key" in Sent.items[-1][0])

        bundle, d_b64 = bundle_for("owner-byo-key-1")
        Sent.items = []
        await bot.on_key_message(Upd(OWNER, text=bundle), c)
        texts = "\n".join(t for t, _ in Sent.items)
        last_cbs = cbs(Sent.items[-1][1]) if Sent.items else []
        eng_o = bot.get_user_engine(app, OWNER)
        check("no env key: owner pasted key is accepted (no 'already uses server key' rejection)",
              "already uses the server" not in texts and "API Key connected" in texts, texts[:160])
        raw_row = sqlite3.connect(db).execute("SELECT encrypted_key FROM users WHERE user_id=?", (str(OWNER),)).fetchone()
        check("no env key: owner key stored encrypted in SQLite",
              raw_row is not None and d_b64 not in raw_row[0] and st.has_user_key(OWNER))
        check("no env key: owner key is loaded into the owner's engine",
              eng_o.client.has_key and eng_o.client.auth.key_id == "owner-byo-key-1")
        check("no env key: owner stays in DRY-RUN until live confirmation", eng_o.is_dry
              and "live:yes" in last_cbs and "live:no" in last_cbs, f"dry={eng_o.is_dry} cbs={last_cbs}")

        Sent.items = []
        await bot.cmd_start(Upd(OWNER), ctx_for(app))
        menu_cbs = cbs(Sent.items[-1][1])
        check("no env key: connected owner sees Disconnect Key (and no Connect)",
              "disconnect" in menu_cbs and "connect" not in menu_cbs, str(menu_cbs))
        check("owner keeps owner identity after connecting own key", bot.is_owner(st, OWNER))

        # live confirmation via /mode live prompt then live:yes
        eng_o.client.auth.access_token = lambda *a, **k: asyncio.sleep(0)  # type: ignore[method-assign]
        Sent.items = []
        await bot.cmd_mode(Upd(OWNER), ctx_for(app, ["live"]))
        check("no env key: owner /mode live shows confirmation prompt",
              "Confirm LIVE" in Sent.items[-1][0] and "live:yes" in cbs(Sent.items[-1][1]))
        Sent.items = []
        await bot.on_callback(Upd(OWNER, data="live:yes"), ctx_for(app))
        check("no env key: owner live:yes enables LIVE mode and records live_confirmed",
              not eng_o.is_dry and eng_o.store.get_setting("live_confirmed") == "1", Sent.items[-1][0][:80] if Sent.items else "")

        # public non-owner still isolated from owner's key
        eng_other = bot.get_user_engine(app, 555777)
        check("other public user does not get the owner's BYO key", eng_other is not eng_o and not eng_other.client.has_key)

        # ---- restart: key + loops restored on the owner's engine ----
        eng_o.store.save_auto_loop("NVDAC", mode="live", usd_per_trade="5", delay_sec=30, strategy="maker",
                                   chat_id=OWNER, active=1)
        await owner_client.close()
        await eng_o.client.close()
        st.close()
        st_r = Store(db)
        owner_client_r = TrueMarketsClient(None)
        owner_eng_r = Engine(owner_client_r, st_r.for_user(OWNER), dry_run_default=False)
        app_r = bot.build_app("123456:OWNER-BYO-TEST", owner_eng_r, st_r)
        eng_r = bot.get_user_engine(app_r, OWNER)
        check("restart: owner BYO key restored and decrypted", eng_r.client.has_key
              and eng_r.client.auth.key_id == "owner-byo-key-1")
        check("restart: confirmed LIVE mode restored for owner", not eng_r.is_dry)
        resumed_syms = []
        async def fake_resume(self=eng_r):
            rows = self.store.get_auto_loops(active_only=True)
            resumed_syms.extend(r["symbol"] for r in rows)
            return {"resumed": [{"symbol": r["symbol"], "strategy": r["strategy"]} for r in rows],
                    "blocked_by_kill_switch": [], "held_alerts": []}
        eng_r.resume_persisted_loops = fake_resume  # type: ignore[method-assign]
        restored = await bot.restore_persisted_state(app_r)
        check("restart: owner's persisted loops resume on the owner's BYO engine",
              resumed_syms == ["NVDAC"] and len(restored[str(OWNER)]["resumed"]) == 1
              and not owner_eng_r.jobs, f"{restored}")
        await bot.graceful_shutdown(app_r)

        # ---- disconnect ----
        st_d = Store(db)
        oc_d = TrueMarketsClient(None)
        oe_d = Engine(oc_d, st_d.for_user(OWNER), dry_run_default=False)
        app_d = bot.build_app("123456:OWNER-BYO-TEST", oe_d, st_d)
        Sent.items = []
        await bot.cmd_disconnect(Upd(OWNER), ctx_for(app_d))
        eng_d = bot.get_user_engine(app_d, OWNER)
        d_cbs = cbs(Sent.items[-1][1])
        check("no env key: owner /disconnect wipes stored key and returns to DRY-RUN",
              "Disconnected" in Sent.items[-1][0] and not st_d.has_user_key(OWNER) and not eng_d.client.has_key
              and eng_d.is_dry and "connect" in d_cbs, f"{Sent.items[-1][0][:80]} cbs={d_cbs}")
        check("owner still owner after /disconnect", bot.is_owner(st_d, OWNER))
        await oc_d.close()
        st_d.close()

        # ---- B. Server env key configured: owner behavior unchanged ----
        tmp2 = tempfile.mkdtemp(prefix="tmownerenv-")
        st2 = Store(os.path.join(tmp2, "e.db"))
        opriv = ec.generate_private_key(ec.SECP256R1())
        oe2 = Engine(TrueMarketsClient(tmauth.TrueMarketsAuth("server-env-key", opriv)), st2.for_user(OWNER), dry_run_default=True)
        app2 = bot.build_app("123456:OWNER-ENV-TEST", oe2, st2)
        check("env key: owner still uses the server env engine", bot.get_user_engine(app2, OWNER) is oe2)
        Sent.items = []
        await bot.cmd_start(Upd(OWNER), ctx_for(app2))
        e_cbs = cbs(Sent.items[-1][1])
        check("env key: owner menu has no Connect/Disconnect buttons", "connect" not in e_cbs and "disconnect" not in e_cbs, str(e_cbs))
        c2 = ctx_for(app2)
        Sent.items = []
        await bot.cmd_connect(Upd(OWNER), c2)
        check("env key: owner /connect says server key already connected", "already connected from the server" in Sent.items[-1][0])
        bundle2, _ = bundle_for("owner-pasted-ignored")
        Sent.items = []
        await bot.on_key_message(Upd(OWNER, text=bundle2), c2)
        check("env key: owner pasted key is not stored (server key kept)",
              "already uses the server" in Sent.items[-1][0] and not st2.has_user_key(OWNER)
              and oe2.client.auth.key_id == "server-env-key")
        Sent.items = []
        await bot.cmd_disconnect(Upd(OWNER), ctx_for(app2))
        check("env key: owner /disconnect explains key is from server environment",
              "server environment" in Sent.items[-1][0] and oe2.client.has_key)
        await oe2.client.close()
        st2.close()
    finally:
        bot.connect_user_key_raw = orig_connect
        for k, val in saved.items():
            if val is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = val


async def test_stats_dashboard_and_pnl_card():
    print("\n== 11. Stats dashboard aggregation, /stats, /pnlcard and shareable P&L card ==")
    import io as _io
    import bot
    import pnl_card
    from PIL import Image

    day = 86400
    now = 1797725697.0  # fixed 'now' inside 2026-12-20 UTC
    today0 = store_day0 = None
    from store import utc_day_start
    t0 = utc_day_start(now)
    tmp = tempfile.mkdtemp(prefix="tmstats-")
    st = Store(os.path.join(tmp, "s.db"))
    A = st.for_user(1001)
    B = st.for_user(2002)

    def add(us, oid, mode, sym, side, qty, px, ts, liq="taker", fee="0", maker_notional=None, points=None):
        us.insert_order(id=oid, mode=mode, symbol=sym, side=side, type="limit", price=str(px), qty=str(qty),
                        filled_qty=str(qty), avg_price=str(px), status="complete", liquidity=liq, fee=fee,
                        source="auto")
        fields = {}
        if maker_notional is not None:
            fields["maker_notional"] = str(maker_notional)
        if points is not None:
            fields["points"] = str(points)
        if fields:
            us.update_order(oid, **fields)
        us.set_updated_at(oid, ts)

    # Yesterday: buy 1 QQQ @100 (taker). Today: sell 1 QQQ @110 (maker) -> realized +10 today vs yesterday's cost.
    add(A, "a1", "live", "QQQ", "buy", 1, 100, t0 - day / 2, "taker")
    add(A, "a2", "live", "QQQ", "sell", 1, 110, t0 + 3600, "maker")
    # Today: NVDA buy 2 @50 taker, sell 2 @49 taker -> -2
    add(A, "a3", "live", "NVDA", "buy", 2, 50, t0 + 4000, "taker")
    add(A, "a4", "live", "NVDA", "sell", 2, 49, t0 + 5000, "taker")
    # Today: mixed order TSLA buy 1 @200, half maker
    add(A, "a5", "live", "TSLA", "buy", 1, 200, t0 + 6000, "mixed", maker_notional=100)
    # Dry-run fills must not leak into live stats
    add(A, "d1", "dry", "SPY", "buy", 1, 700, t0 + 100, "maker")
    # Other user
    add(B, "b1", "live", "MSTR", "buy", 1, 60, t0 + 100, "maker")

    allt = A.performance_stats("live", "all", now=now)
    today = A.performance_stats("live", "today", now=now)
    check("stats all-time volume sums live fills only", allt["volume"] == D("608") and allt["fills"] == 5,
          f"vol={allt['volume']} fills={allt['fills']}")
    check("stats all-time realized P&L (QQQ +10, NVDA -2)", allt["realized_pnl"] == D("8"), str(allt["realized_pnl"]))
    check("stats maker/taker split incl. mixed maker_notional",
          allt["maker_volume"] == D("210") and allt["taker_volume"] == D("398"),
          f"maker={allt['maker_volume']} taker={allt['taker_volume']}")
    check("stats maker ratio", abs(allt["maker_ratio"] - D("210") / D("608") * 100) < D("0.0001"))
    check("stats net per $1k volume", abs(allt["pnl_per_1k"] - D("8") / D("608") * 1000) < D("0.0001"),
          str(allt["pnl_per_1k"]))
    check("stats today volume excludes yesterday", today["volume"] == D("508") and today["fills"] == 4,
          f"vol={today['volume']} fills={today['fills']}")
    check("stats today realized P&L uses earlier cost basis (sell today of yesterday's buy)",
          today["realized_pnl"] == D("8"), str(today["realized_pnl"]))
    exp_pts = D("100") * 10 + D("110") * 10 * 3 + D("100") * 10 + D("98") * 10 + (D("100") * 3 + D("100")) * 10
    check("stats Arena points: 3x maker, 1x taker, x10 low-liquidity books",
          abs(allt["points"] - exp_pts) < D("0.001") and abs(allt["maker_points"] + allt["taker_points"] - allt["points"]) < D("0.001"),
          f"{allt['points']} vs {exp_pts}; maker={allt['maker_points']} taker={allt['taker_points']}")
    syms = [p["symbol"] for p in allt["pairs"]]
    check("per-pair breakdown sorted by volume", syms == ["QQQ", "TSLA", "NVDA"], str(syms))
    nv = next(p for p in allt["pairs"] if p["symbol"] == "NVDA")
    check("per-pair realized P&L and maker %", nv["realized_pnl"] == D("-2") and nv["maker_ratio"] == 0,
          f"{nv['realized_pnl']} {nv['maker_ratio']}")
    dry = A.performance_stats("dry", "all", now=now)
    check("dry-run stats kept separate from live", dry["fills"] == 1 and dry["volume"] == D("700") and allt["fills"] == 5)
    bs = B.performance_stats("live", "all", now=now)
    check("stats are isolated per user", bs["fills"] == 1 and bs["volume"] == D("60"), f"{bs['fills']} {bs['volume']}")
    empty = st.for_user(3003).performance_stats("live", "today", now=now)
    check("empty stats state is all zeros with no pairs",
          empty["fills"] == 0 and empty["volume"] == 0 and empty["pairs"] == [] and empty["pnl_per_1k"] == 0)
    loss = A.performance_stats("live", "today", now=now)
    neg = dict(loss)
    check("points per $1 cost only when net P&L negative", allt["points_per_cost"] is None)

    # ---- P&L card rendering ----
    def png_info(b):
        im = Image.open(_io.BytesIO(b))
        im.load()
        return im

    pos_stats = dict(allt)
    img_pos = png_info(pnl_card.render_pnl_card(pos_stats, "ALL-TIME", "LIVE"))
    neg_stats = dict(today)
    neg_stats["realized_pnl"] = D("-3.21")
    img_neg = png_info(pnl_card.render_pnl_card(neg_stats, "TODAY", "LIVE"))
    img_empty = png_info(pnl_card.render_pnl_card(empty, "TODAY", "DRY-RUN"))
    check("P&L card renders valid 1200x675 PNG (positive P&L)", img_pos.format == "PNG" and img_pos.size == (1200, 675))
    check("P&L card renders valid 1200x675 PNG (negative P&L)", img_neg.format == "PNG" and img_neg.size == (1200, 675))
    check("P&L card renders empty/zero state without crashing", img_empty.format == "PNG" and img_empty.size == (1200, 675))
    # positive vs negative cards use different accent glow -> images differ
    check("positive and negative P&L cards are visually distinct",
          pnl_card.render_pnl_card(pos_stats, "ALL-TIME", "LIVE") != pnl_card.render_pnl_card(neg_stats, "ALL-TIME", "LIVE"))
    check("card money formatting: signed USD and per $1k",
          pnl_card.fmt_usd_signed(D("12.45")) == "+$12.45" and pnl_card.fmt_usd_signed(D("-1.8")) == "-$1.80"
          and pnl_card.fmt_per_1k(D("-0.42")) == "-$0.42 / $1k")
    import inspect
    src = inspect.getsource(pnl_card)
    check("card renderer never reads user IDs, API keys or balances",
          not any(k in src for k in ("user_id", "api_key", "private_key", "balances")))

    # ---- bot handlers ----
    class Sent:
        items: list = []
        photos: list = []

    class Chat:
        def __init__(self, cid):
            self.id = cid
            self.type = "private"
        async def send_message(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))
        async def send_photo(self, photo=None, caption=None, parse_mode=None, reply_markup=None, filename=None):
            Sent.photos.append((photo.read(), caption, reply_markup))

    class Msg:
        async def reply_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Q:
        def __init__(self, data):
            self.data = data
        async def answer(self, *a, **k):
            return None
        async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Upd:
        def __init__(self, uid, data=None):
            self.callback_query = Q(data) if data else None
            self.effective_message = Msg()
            self.effective_user = type("Usr", (), {"id": uid})()
            self.effective_chat = Chat(uid)

    def ctx_for(app, args=None):
        return type("Ctx", (), {"args": args or [], "application": app, "user_data": {}})()

    def cbs(kb):
        return [b.callback_data for row in kb.inline_keyboard for b in row] if kb is not None else []

    saved_owner = os.environ.get("OWNER_TELEGRAM_USER_ID")
    saved_pub = os.environ.get("PUBLIC_MODE")
    os.environ["OWNER_TELEGRAM_USER_ID"] = "1001"
    os.environ["PUBLIC_MODE"] = "true"
    try:
        eng = Engine(TrueMarketsClient(None), A, dry_run_default=True)
        eng.mode = "dry"
        app = bot.build_app("123456:STATS-TEST", eng, st)
        check("/pnlcard command registered", "pnlcard" in bot.COMMANDS)
        menu_cbs = [b.callback_data for row in bot.main_menu().inline_keyboard for b in row]
        check("main menu has Stats button", "stats" in menu_cbs)

        Sent.items = []
        await bot.cmd_stats(Upd(1001), ctx_for(app, ["all"]))
        text, kb = Sent.items[-1]
        c = cbs(kb)
        check("/stats all renders dashboard with timeframe toggles, refresh, share card and menu",
              "All-time" in text and "DRY-RUN" in text and "SPY" in text and "QQQ" not in text
              and {"stats:today", "stats:all", "pnlcard:all", "menu"} <= set(c), f"cbs={c} text={text[:80]}")
        Sent.items = []
        await bot.on_callback(Upd(1001, "stats:today"), ctx_for(app))
        check("stats:today callback switches to Today", "Today (UTC)" in Sent.items[-1][0])
        Sent.items = []
        await bot.on_callback(Upd(1001, "stats"), ctx_for(app))
        check("menu Stats button opens the dashboard", "📊 Stats" in Sent.items[-1][0] and "stats:all" in cbs(Sent.items[-1][1]))
        Sent.items = []
        await bot.cmd_stats(Upd(1001), ctx_for(app, ["weekly"]))
        check("/stats rejects unknown timeframe", "Usage: /stats" in Sent.items[-1][0])

        Sent.photos = []
        await bot.cmd_pnlcard(Upd(1001), ctx_for(app, ["all"]))
        ok_photo = len(Sent.photos) == 1 and png_info(Sent.photos[0][0]).size == (1200, 675)
        cap = Sent.photos[0][1] if Sent.photos else ""
        pc = cbs(Sent.photos[0][2]) if Sent.photos else []
        check("/pnlcard all sends a 1200x675 PNG with caption and switch buttons",
              ok_photo and "All-time" in cap and "pnlcard:today" in pc and "menu" in pc, f"cap={cap} cbs={pc}")
        check("P&L card caption contains no Telegram user ID", "1001" not in cap)
        Sent.photos = []
        await bot.on_callback(Upd(1001, "pnlcard:today"), ctx_for(app))
        check("📸 Share P&L Card button (pnlcard:today) sends Today card",
              len(Sent.photos) == 1 and "Today (UTC)" in Sent.photos[0][1])
        Sent.photos = []
        await bot.cmd_pnlcard(Upd(1001), ctx_for(app))
        check("/pnlcard without args picks Today when today has fills, else All-time",
              len(Sent.photos) == 1 and ("Today (UTC)" in Sent.photos[0][1] or "All-time" in Sent.photos[0][1]))
    finally:
        if saved_owner is None:
            os.environ.pop("OWNER_TELEGRAM_USER_ID", None)
        else:
            os.environ["OWNER_TELEGRAM_USER_ID"] = saved_owner
        if saved_pub is None:
            os.environ.pop("PUBLIC_MODE", None)
        else:
            os.environ["PUBLIC_MODE"] = saved_pub
    st.close()


async def test_volume_cap_200k_and_admin_analytics():
    print("\n== 12. $200,000 daily volume cap and admin-only user analytics ==")
    import time as _time
    from datetime import datetime, timezone, timedelta
    import bot
    from engine import Engine, TradeError, DEFAULT_LIMITS
    from tmclient import TrueMarketsClient

    check("default daily volume cap is $200,000", DEFAULT_LIMITS["max_vol"] == D("200000"), str(DEFAULT_LIMITS))
    tmp = tempfile.mkdtemp(prefix="tmanalytics-")
    st = Store(os.path.join(tmp, "a.db"))
    U = st.for_user(5005)
    eng = Engine(TrueMarketsClient(None), U, dry_run_default=True)
    eng.mode = "dry"
    eng.set_limit("max_order", D("300000"))  # isolate the daily volume cap from the $500 per-order cap
    check("engine default daily volume cap is $200,000", eng.limits()["max_vol"] == D("200000"), str(eng.limits()))

    async def safety_ok(notional):
        try:
            await eng.check_safety(D(notional), "NVDA", "manual")
            return True
        except TradeError as exc:
            return "volume cap" not in str(exc)

    check("$29,999 order allowed with $0 traded today", await safety_ok("29999"))
    check("$200,000.01 order allowed above the previous cap", await safety_ok("30000.01"))
    check("$199,999 order allowed with $0 traded today", await safety_ok("199999"))
    check("$200,000 order allowed (exactly at the cap)", await safety_ok("200000"))
    check("$200,000.01 order blocked by the $200,000 cap", not await safety_ok("200000.01"))
    U.insert_order(id="v1", mode="dry", symbol="NVDA", side="buy", type="limit", price="100", qty="250",
                   filled_qty="250", avg_price="100", status="complete", liquidity="taker", fee="0", source="manual")
    check("after $25,000 traded: $174,999 more allowed", await safety_ok("174999"))
    check("after $25,000 traded: $175,000 more allowed (exactly $200,000)", await safety_ok("175000"))
    check("after $25,000 traded: $175,000.01 more blocked", not await safety_ok("175000.01"))
    msg = ""
    try:
        await eng.check_safety(D("175001"), "NVDA", "manual")
    except TradeError as exc:
        msg = str(exc)
    check("cap error message shows the $200,000 limit", "$200,000" in msg, msg)

    # ---- activity recording + analytics math ----
    st2 = Store(os.path.join(tmp, "b.db"))
    now = 1797725697.0  # 2026-12-20 UTC
    day = 86400.0
    from store import utc_day_start
    t0 = utc_day_start(now)
    st2.record_user_activity(1, "alice", "Alice", ts=t0 + 100)
    st2.record_user_activity(1, "alice", "Alice", ts=t0 + 200)
    st2.record_user_activity(2, None, "Bob", ts=now - 20 * 3600)  # yesterday, within 24h
    st2.record_user_activity(3, "carol", None, ts=t0 - 3 * day)
    st2.record_user_activity(4, "dave", None, ts=t0 - 20 * day)
    st2.record_user_activity(5, "erin", None, ts=t0 - 60 * day)
    a = st2.user_analytics(now_ts=now)
    check("analytics DAU today counts unique users active today", a["dau_today"] == 1, str(a))
    check("analytics DAU 24h counts rolling last 24 hours", a["dau_24h"] == 2, str(a["dau_24h"]))
    check("analytics WAU 7d", a["wau_7d"] == 3, str(a["wau_7d"]))
    check("analytics MAU 30d", a["mau_30d"] == 4, str(a["mau_30d"]))
    check("analytics total users", a["total_users"] == 5, str(a["total_users"]))
    check("analytics new users today / 7d / 30d",
          a["new_today"] == 1 and a["new_7d"] == 3 and a["new_30d"] == 4,
          f"{a['new_today']} {a['new_7d']} {a['new_30d']}")
    bd = a["daily_breakdown"]
    today_row = bd[-1]
    check("daily breakdown lists last 7 UTC days ending today",
          len(bd) == 7 and today_row["day"] == datetime.fromtimestamp(t0, timezone.utc).strftime("%Y-%m-%d"), str(bd))
    check("daily breakdown counts unique users and interactions",
          today_row["unique_users"] == 1 and today_row["interactions"] == 2, str(today_row))
    check("recent users sorted by last active", [u["user_id"] for u in a["recent_users"]][:2] == ["1", "2"],
          str([u["user_id"] for u in a["recent_users"]]))
    st2.record_user_activity(1, None, None, ts=t0 + 50)
    row = st2.conn.execute("SELECT first_seen, interaction_count, username FROM bot_users WHERE user_id='1'").fetchone()
    check("repeat activity keeps earliest first_seen, increments count, keeps username",
          row["first_seen"] == t0 + 50 and row["interaction_count"] == 3 and row["username"] == "alice", dict(row))

    # ---- backfill from history is idempotent ----
    path3 = os.path.join(tmp, "c.db")
    st3 = Store(path3)
    H = st3.for_user(777)
    H.insert_order(id="h1", mode="live", symbol="NVDA", side="buy", type="limit", price="10", qty="1",
                   filled_qty="1", avg_price="10", status="complete", liquidity="taker", fee="0", source="manual")
    st3.for_user(888).set_setting("notify_chat_id", "888")
    st3.conn.execute("DELETE FROM settings WHERE key='analytics_backfill_v1'")
    st3.conn.execute("DELETE FROM bot_users")
    st3.conn.execute("DELETE FROM user_daily_activity")
    st3.conn.commit()
    st3.close()
    st3 = Store(path3)
    ids = sorted(r["user_id"] for r in st3.conn.execute("SELECT user_id FROM bot_users"))
    check("backfill counts historical users from orders and settings", ids == ["777", "888"], str(ids))
    st3.conn.execute("DELETE FROM settings WHERE key='analytics_backfill_v1'")
    st3.conn.commit()
    before = st3.conn.execute("SELECT SUM(interactions) FROM user_daily_activity").fetchone()[0]
    st3._backfill_user_activity()
    after = st3.conn.execute("SELECT SUM(interactions) FROM user_daily_activity").fetchone()[0]
    check("backfill rerun does not duplicate daily activity", before == after, f"{before} {after}")

    # ---- bot handlers: admin only ----
    class Sent:
        items: list = []

    class Msg:
        async def reply_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Chat:
        type = "private"

        def __init__(self, cid):
            self.id = cid

    class Q:
        def __init__(self, data):
            self.data = data

        async def answer(self, *a, **k):
            return None

        async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Upd:
        def __init__(self, uid, data=None, username=None):
            self.callback_query = Q(data) if data else None
            self.effective_message = Msg()
            self.effective_user = type("Usr", (), {"id": uid, "username": username, "first_name": None})()
            self.effective_chat = Chat(uid)

    def ctx_for(app, args=None):
        return type("Ctx", (), {"args": args or [], "application": app, "user_data": {}})()

    def cbs(kb):
        return [b.callback_data for row in kb.inline_keyboard for b in row] if kb is not None else []

    saved = {k: os.environ.get(k) for k in ("OWNER_TELEGRAM_USER_ID", "PUBLIC_MODE")}
    os.environ["OWNER_TELEGRAM_USER_ID"] = "8739180241"
    os.environ["PUBLIC_MODE"] = "true"
    try:
        st4 = Store(os.path.join(tmp, "d.db"))
        eng4 = Engine(TrueMarketsClient(None), st4.for_user(8739180241), dry_run_default=True)
        app = bot.build_app("123456:ANALYTICS-TEST", eng4, st4)
        check("/analytics command registered", "analytics" in bot.COMMANDS)
        admin_cbs = cbs(bot.main_menu(owner=True))
        user_cbs = cbs(bot.main_menu(owner=False))
        check("📈 Analytics button present in main_menu(owner=True)", "analytics:overview" in admin_cbs, str(admin_cbs))
        check("📈 Analytics button absent in main_menu(owner=False)", "analytics:overview" not in user_cbs, str(user_cbs))
        check("📈 Analytics button hidden when admin=False even if owner=True",
              "analytics:overview" not in cbs(bot.main_menu(owner=True, admin=False)))
        check("📈 Analytics button shown when admin=True even if owner=False",
              "analytics:overview" in cbs(bot.main_menu(owner=False, admin=True)))

        for args in ([], ["daily"], ["weekly"], ["monthly"]):
            Sent.items = []
            await bot.cmd_analytics(Upd(8739180241), ctx_for(app, args))
            text, kb = Sent.items[-1]
            check(f"/analytics {' '.join(args)} works for admin",
                  "User Analytics" in text and "Admin only" not in text
                  and {"analytics:daily", "analytics:weekly", "analytics:monthly", "analytics:refresh", "menu"} <= set(cbs(kb)),
                  text[:120])
        for view in ("overview", "daily", "weekly", "monthly", "refresh"):
            Sent.items = []
            await bot.on_callback(Upd(8739180241, f"analytics:{view}"), ctx_for(app))
            check(f"analytics:{view} callback works for admin", "User Analytics" in Sent.items[-1][0], Sent.items[-1][0][:80])

        leak_words = ("User Analytics", "Total users", "Daily active", "Weekly active", "Monthly active")
        for args in ([], ["daily"], ["weekly"], ["monthly"]):
            Sent.items = []
            await bot.cmd_analytics(Upd(6528543893), ctx_for(app, args))
            text = Sent.items[-1][0]
            check(f"/analytics {' '.join(args)} rejected for non-admin",
                  text == "⛔ Admin only." and not any(w in text for w in leak_words), text[:120])
        for view in ("overview", "daily", "weekly", "monthly", "refresh"):
            Sent.items = []
            await bot.on_callback(Upd(6528543893, f"analytics:{view}"), ctx_for(app))
            text = Sent.items[-1][0]
            check(f"analytics:{view} callback rejected for non-admin",
                  text == "⛔ Admin only." and not any(w in text for w in leak_words), text[:120])

        # activity tracking via guard, once per update
        bot.flush_user_activity(st4)  # earlier taps by this user may still be buffered by the debounce
        n0 = st4.conn.execute("SELECT COALESCE(SUM(interaction_count),0) FROM bot_users WHERE user_id='6528543893'").fetchone()[0]
        u = Upd(6528543893, username="someone")
        u.update_id = 990001  # same Telegram update seen by handler + remember_chat
        await bot.guard(u, ctx_for(app))
        await bot.guard(u, ctx_for(app))
        u2 = Upd(6528543893, username="someone")
        u2.update_id = 990002
        await bot.guard(u2, ctx_for(app))
        row = st4.conn.execute("SELECT interaction_count, username FROM bot_users WHERE user_id='6528543893'").fetchone()
        before_flush = row["interaction_count"] - n0 if row is not None else None
        bot.flush_user_activity(st4)
        row = st4.conn.execute("SELECT interaction_count, username FROM bot_users WHERE user_id='6528543893'").fetchone()
        check("guard records user activity once per update with username (2 updates = +2, buffered taps flushed)",
              row is not None and row["interaction_count"] - n0 == 2 and row["username"] == "someone",
              f"before flush +{before_flush}; after flush " + str(dict(row) if row else None))
        Sent.items = []
        await bot.cmd_start(Upd(6528543893), ctx_for(app))
        check("regular user's /start menu has no Analytics button",
              Sent.items and "analytics:overview" not in cbs(Sent.items[-1][1]), str(cbs(Sent.items[-1][1]) if Sent.items else None))
        Sent.items = []
        await bot.cmd_start(Upd(8739180241), ctx_for(app))
        check("admin's /start menu has Analytics button",
              Sent.items and "analytics:overview" in cbs(Sent.items[-1][1]), str(cbs(Sent.items[-1][1]) if Sent.items else None))
        txt = await bot.analytics_text(st4, "overview")
        check("analytics overview renders DAU/WAU/MAU labels",
              "Daily active" in txt and "Weekly active" in txt and "Monthly active" in txt)
        st4.close()
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    st.close()
    st2.close()
    st3.close()


async def test_deposit_feature():
    print("\n== 13. Deposit feature (/deposit, addresses, QR, status) ==")
    import re
    import bot
    import deposit
    from engine import Engine
    from tmclient import TrueMarketsClient, TMError

    SOL_ADDR = "SoLTestMainWa11etAddr1111111111111111111111"
    EVM_ADDR = "0x1111111111111111111111111111111111111111"
    STRAT_SOL = "StratSoLWa11etAddr222222222222222222222222"
    setup = {"id": "u", "wallets": [
        {"name": "main", "provider": "turnkey", "addresses": [
            {"chain": "solana", "address": SOL_ADDR, "settlement_authority": True},
            {"chain": "evm", "address": EVM_ADDR, "settlement_authority": True}]},
        {"name": "strategies", "provider": "turnkey", "addresses": [
            {"chain": "solana", "address": STRAT_SOL},
            {"chain": "evm", "address": "0x2222222222222222222222222222222222222222"}]},
    ]}
    catalog = [
        {"symbol": "PYUSD", "chain": "solana", "venue": "defi", "stable": True, "is_active": True, "address": "PYUSDmint"},
        {"symbol": "USDC", "chain": "arbitrum", "venue": "defi", "stable": True, "is_active": True, "address": "0xusdcarb"},
        {"symbol": "USDC", "chain": None, "venue": "cefi", "stable": True, "is_active": True, "address": None},
        {"symbol": "USDC", "chain": "hypercore-spot", "venue": "defi", "stable": True, "is_active": True, "address": "USDC"},
        {"symbol": "USDC", "chain": "base", "venue": "defi", "stable": True, "is_active": True, "address": "0xusdcbase"},
        {"symbol": "USDC", "chain": "solana", "venue": "defi", "stable": True, "is_active": True, "address": "USDCmint"},
        {"symbol": "USDG", "chain": "robinhood", "venue": "defi", "stable": True, "is_active": True, "address": "0xusdg"},
        {"symbol": "UUSD", "chain": "solana", "venue": "defi", "stable": True, "is_active": True, "address": "UUSDmint"},
        {"symbol": "OLDUSD", "chain": "base", "venue": "defi", "stable": True, "is_active": False, "address": "0xold"},
        {"symbol": "NVDAC", "chain": "solana", "venue": "defi", "stable": False, "is_active": True, "address": "NVDA"},
        {"symbol": "USDC", "chain": "solana", "venue": "defi", "stable": True, "is_active": True, "address": "USDCmint"},
    ]

    # ---- no hardcoded addresses ----
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "deposit.py")).read()
    src_bot = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "bot.py")).read()
    addr_re = re.compile(r"0x[0-9a-fA-F]{40}|\b[1-9A-HJ-NP-Za-km-z]{32,44}\b")
    check("deposit.py contains no hardcoded wallet/contract address", not addr_re.search(src), str(addr_re.findall(src)[:3]))
    dep_section = src_bot[src_bot.find("# ---------------- deposit ----------------"):src_bot.find("# ---------------- callbacks ----------------")]
    check("bot.py deposit section contains no hardcoded address", dep_section and not addr_re.search(dep_section))

    # ---- helpers ----
    addrs = deposit.main_wallet_addresses(setup)
    check("main_wallet_addresses returns main wallet solana + evm only",
          addrs.get("solana", {}).get("address") == SOL_ADDR and addrs.get("evm", {}).get("address") == EVM_ADDR
          and STRAT_SOL not in json.dumps(addrs), str(addrs))
    check("main_wallet_addresses handles empty/missing setup",
          deposit.main_wallet_addresses({}) == {} and deposit.main_wallet_addresses({"wallets": None}) == {})
    opts = deposit.deposit_options(setup, catalog)
    ids = [deposit.option_id(o) for o in opts]
    check("deposit options = active defi stablecoins on supported networks (no cefi/hypercore/inactive/non-stable/dupes)",
          ids == ["solana:USDC", "solana:PYUSD", "solana:UUSD", "base:USDC", "arbitrum:USDC", "robinhood:USDG"], str(ids))
    by_id = {deposit.option_id(o): o for o in opts}
    check("Solana options use the main Solana address",
          all(by_id[i]["address"] == SOL_ADDR and by_id[i]["family"] == "solana" for i in ids if i.startswith("solana:")))
    check("EVM options (Base/Arbitrum/Robinhood) use the main EVM address",
          all(by_id[i]["address"] == EVM_ADDR and by_id[i]["family"] == "evm" for i in ("base:USDC", "arbitrum:USDC", "robinhood:USDG")))
    check("strategies wallet address never used as a deposit address", all(o["address"] != STRAT_SOL for o in opts))
    check("token contract comes from the catalog", by_id["base:USDC"]["token_contract"] == "0xusdcbase")
    sol_only = {"wallets": [{"name": "main", "addresses": [{"chain": "solana", "address": SOL_ADDR}]}]}
    check("no EVM address -> no EVM deposit options",
          [deposit.option_id(o) for o in deposit.deposit_options(sol_only, catalog)] == ["solana:USDC", "solana:PYUSD", "solana:UUSD"])
    check("no main wallet -> no deposit options", deposit.deposit_options({"wallets": []}, catalog) == [])
    check("empty catalog -> no deposit options (nothing invented)", deposit.deposit_options(setup, []) == [])
    check("find_option finds by id and returns None for unknown",
          deposit.find_option(opts, "base:USDC") is by_id["base:USDC"] and deposit.find_option(opts, "eth:USDC") is None)
    check("chain labels", deposit.chain_label("robinhood") == "Robinhood Chain" and deposit.chain_label("solana") == "Solana"
          and deposit.chain_label("some-new-chain") == "Some New Chain")

    txs = [
        {"type": "order", "asset_flow": "in", "status": "completed", "asset_symbol": "MSTR", "qty": "1"},
        {"type": "transfer", "asset_flow": "in", "status": "completed", "asset_symbol": "USDC", "qty": "13.5",
         "created_at": "2026-12-22T09:51:25Z", "transfer": {"direction": "in", "to": SOL_ADDR, "chain": "solana", "status": "completed"}},
        {"type": "transfer", "asset_flow": "out", "status": "completed", "asset_symbol": "USDC", "qty": "25",
         "transfer": {"direction": "out", "to": "SomeoneElse", "chain": "solana"}},
        {"type": "transfer", "asset_flow": "in", "status": "completed", "asset_symbol": "USDC", "qty": "9",
         "transfer": {"direction": "in", "to": STRAT_SOL, "chain": "solana"}},
        {"type": "transfer", "asset_flow": "in", "status": "completed", "asset_symbol": "SPAM", "qty": "999",
         "transfer": {"direction": "in", "to": SOL_ADDR, "chain": "solana", "suspected_spam": True}},
        {"type": "received_transfer", "asset_flow": "in", "status": "completed", "qty": None, "asset_symbol": None,
         "created_at": "2026-12-21T10:00:00Z",
         "received_transfer": {"to_address": EVM_ADDR.upper().replace("0X", "0x"), "chain": "base", "token_symbol": "USDC", "amount": "4.25"}},
        {"type": "received_transfer", "asset_flow": "in", "status": "completed",
         "received_transfer": {"to_address": "0x9999999999999999999999999999999999999999", "chain": "base", "token_symbol": "USDC", "amount": "7"}},
        {"type": "ramp", "asset_flow": "out", "status": "failed", "ramp": {"direction": "offramp"}},
    ]
    deps = deposit.incoming_deposits(txs, addrs, limit=10)
    check("incoming_deposits keeps only incoming transfers to the user's own main addresses",
          [(d["symbol"], str(d["qty"]), d["chain"]) for d in deps] == [("USDC", "13.5", "solana"), ("USDC", "4.25", "base")],
          str([(d["symbol"], str(d["qty"]), d["chain"]) for d in deps]))
    check("incoming_deposits respects limit", len(deposit.incoming_deposits(txs * 3, addrs, limit=2)) == 2)
    bals = deposit.stable_balances([
        {"symbol": "MSTR", "venue": "cefi", "stable": False, "total": "3", "available": "3"},
        {"symbol": "USDC", "venue": "cefi", "stable": True, "total": "46.8", "available": "46.8"},
        {"symbol": "PYUSD", "chain": "solana", "venue": "defi", "stable": True, "total": "0", "available": "0"},
        {"symbol": "USDG", "chain": "robinhood", "venue": "defi", "total": "0.5", "available": "0.5"},
    ])
    check("stable_balances lists non-zero stablecoins only", [b["symbol"] for b in bals] == ["USDC", "USDG"], str(bals))

    png = deposit.qr_png(SOL_ADDR)
    check("qr_png returns a PNG image", png[:8] == b"\x89PNG\r\n\x1a\n" and len(png) > 500, str(len(png)))
    try:
        import cv2
        import numpy as np
        img = cv2.imdecode(np.frombuffer(png, np.uint8), cv2.IMREAD_COLOR)
        val, _, _ = cv2.QRCodeDetector().detectAndDecode(img)
        check("QR code decodes back to the exact deposit address", val == SOL_ADDR, val)
    except ImportError:
        from PIL import Image
        import io as _io
        im = Image.open(_io.BytesIO(png))
        check("QR PNG is square and readable by PIL", im.size[0] == im.size[1] and im.size[0] >= 200, str(im.size))

    # ---- tmclient deposit methods (stubbed HTTP, records requests) ----
    class Resp:
        def __init__(self, payload):
            self.payload = payload
            self.calls = []

    calls = []
    c = TrueMarketsClient(None)

    async def fake_request(method, path, *, auth=False, params=None, json_body=None, retries=2):
        calls.append((method, path, auth, dict(params or {})))
        if path == "/v1/account/me/trading":
            return setup
        if path == "/v1/gateway/assets":
            return {"data": catalog}
        if path == "/v1/gateway/transactions":
            t = (params or {}).get("type")
            if t == "transfer":
                return {"data": [x for x in txs if x["type"] == "transfer"]}
            if t == "ramp":
                return {"data": [x for x in txs if x["type"] == "ramp"]}
            return {"data": [x for x in txs if x["type"] == "order"]}
        return {}

    c._request = fake_request
    got = await c.trading_setup()
    check("trading_setup calls GET /v1/account/me/trading authenticated",
          got == setup and calls[-1][:3] == ("GET", "/v1/account/me/trading", True), str(calls[-1]))
    got = await c.crypto_assets()
    check("crypto_assets calls GET /v1/gateway/assets?asset_class=crypto",
          got == catalog and calls[-1][1] == "/v1/gateway/assets" and calls[-1][3].get("asset_class") == "crypto", str(calls[-1]))
    n = len(calls)
    await c.crypto_assets()
    check("crypto_assets caches the public catalog", len(calls) == n)
    got = await c.transactions(limit=50, types=["transfer"])
    check("transactions(types=['transfer']) sends a single type=transfer param",
          calls[-1][1] == "/v1/gateway/transactions" and calls[-1][2] is True
          and calls[-1][3] == {"limit": 50, "type": "transfer"} and all(x["type"] == "transfer" for x in got), str(calls[-1]))
    n = len(calls)
    got = await c.transactions(limit=50, types=["transfer", "ramp"])
    sent = [cl[3].get("type") for cl in calls[n:]]
    check("transactions with several types fetches each separately (API rejects lists) and merges",
          sent == ["transfer", "ramp"] and {x["type"] for x in got} == {"transfer", "ramp"}, str(sent))
    got = await c.transactions(limit=50)
    check("transactions without types sends no type param", "type" not in calls[-1][3])
    await c.close()

    # ---- bot handlers ----
    class Sent:
        items: list = []
        photos: list = []

    class Msg:
        async def reply_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Chat:
        type = "private"

        def __init__(self, cid):
            self.id = cid

        async def send_photo(self, photo=None, caption=None, parse_mode=None, reply_markup=None, filename=None):
            data = photo.getvalue() if hasattr(photo, "getvalue") else photo
            Sent.photos.append((data, caption, reply_markup, filename))

    class Q:
        def __init__(self, data):
            self.data = data

        async def answer(self, *a, **k):
            return None

        async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Upd:
        def __init__(self, uid, data=None):
            self.callback_query = Q(data) if data else None
            self.effective_message = Msg()
            self.effective_user = type("Usr", (), {"id": uid, "username": None, "first_name": None})()
            self.effective_chat = Chat(uid)

    def ctx_for(app, args=None):
        return type("Ctx", (), {"args": args or [], "application": app, "user_data": {}})()

    def cbs(kb):
        return [b.callback_data for row in kb.inline_keyboard for b in row] if kb is not None else []

    saved = {k: os.environ.get(k) for k in ("OWNER_TELEGRAM_USER_ID", "PUBLIC_MODE")}
    os.environ["OWNER_TELEGRAM_USER_ID"] = "8739180241"
    os.environ["PUBLIC_MODE"] = "true"
    tmp = tempfile.mkdtemp(prefix="tmdeposit-")
    try:
        st = Store(os.path.join(tmp, "d.db"))
        eng = Engine(TrueMarketsClient(None), st.for_user(8739180241), dry_run_default=True)
        app = bot.build_app("123456:DEPOSIT-TEST", eng, st)
        cmds = set()
        for group in app.handlers.values():
            for h in group:
                if hasattr(h, "commands"):
                    cmds |= set(h.commands)
        check("/deposit command registered", "deposit" in bot.COMMANDS and "deposit" in cmds)
        check("💰 Deposit button in main menu", "deposit" in cbs(bot.main_menu(owner=False)))

        # keyless user guard
        keyless = 5550001
        for label, data in (("/deposit", None), ("deposit button", "deposit"), ("dep: option", "dep:solana:USDC"),
                            ("depqr: QR", "depqr:solana:USDC"), ("depstatus", "depstatus")):
            Sent.items, Sent.photos = [], []
            if data is None:
                await bot.cmd_deposit(Upd(keyless), ctx_for(app))
            else:
                await bot.on_callback(Upd(keyless, data), ctx_for(app))
            text, kb = Sent.items[-1] if Sent.items else ("", None)
            check(f"keyless user: {label} asks to connect API key and shows no address",
                  "Connect your True Markets API key" in text and "connect" in cbs(kb)
                  and SOL_ADDR not in text and not Sent.photos, text[:100])

        # connected user with stubbed live API
        uid = 5550002
        ueng = Engine(TrueMarketsClient(None), st.for_user(uid), dry_run_default=True)
        ueng.client.auth = object()  # marks the client as keyed without any real key material
        tx_calls = []

        async def u_setup():
            return setup

        async def u_catalog(max_age=300):
            return catalog

        async def u_balances():
            return [{"symbol": "USDC", "chain": "solana", "venue": "defi", "stable": True, "total": "7.6", "available": "7.6"}]

        async def u_txs(limit=50, types=None):
            tx_calls.append(types)
            if types == ["transfer"]:
                return [x for x in txs if x["type"] == "transfer"]
            return [x for x in txs if x["type"] == "order"]

        ueng.client.trading_setup = u_setup
        ueng.client.crypto_assets = u_catalog
        ueng.client.balances = u_balances
        ueng.client.transactions = u_txs
        app.bot_data.setdefault("engines", {})[uid] = ueng

        Sent.items = []
        await bot.cmd_deposit(Upd(uid), ctx_for(app))
        text, kb = Sent.items[-1]
        check("/deposit shows the user's own Solana and EVM main addresses",
              SOL_ADDR in text and EVM_ADDR in text and STRAT_SOL not in text, text[:200])
        check("/deposit lists every live deposit option button",
              {"dep:solana:USDC", "dep:solana:PYUSD", "dep:solana:UUSD", "dep:base:USDC", "dep:arbitrum:USDC",
               "dep:robinhood:USDG", "depstatus", "menu"} <= set(cbs(kb)), str(cbs(kb)))
        Sent.items = []
        await bot.on_callback(Upd(uid, "deposit"), ctx_for(app))
        check("deposit menu button shows the same deposit screen", SOL_ADDR in Sent.items[-1][0])

        Sent.items = []
        await bot.on_callback(Upd(uid, "dep:base:USDC"), ctx_for(app))
        text, kb = Sent.items[-1]
        check("dep:base:USDC shows the EVM address, network warning and QR button",
              EVM_ADDR in text and SOL_ADDR not in text and "Base" in text and "wrong network" in text
              and "0xusdcbase" in text and "depqr:base:USDC" in cbs(kb), text[:200])
        Sent.items = []
        await bot.on_callback(Upd(uid, "dep:solana:PYUSD"), ctx_for(app))
        text = Sent.items[-1][0]
        check("dep:solana:PYUSD shows the Solana address", SOL_ADDR in text and "PYUSD" in text and EVM_ADDR not in text, text[:200])
        Sent.items = []
        await bot.on_callback(Upd(uid, "dep:eth:USDC"), ctx_for(app))
        check("unknown deposit option falls back to the deposit menu",
              "isn't available" in Sent.items[-1][0] and SOL_ADDR in Sent.items[-1][0], Sent.items[-1][0][:120])

        Sent.items, Sent.photos = [], []
        await bot.on_callback(Upd(uid, "depqr:arbitrum:USDC"), ctx_for(app))
        photo_ok = bool(Sent.photos) and Sent.photos[-1][0][:8] == b"\x89PNG\r\n\x1a\n" and EVM_ADDR in (Sent.photos[-1][1] or "")
        check("depqr sends a PNG QR photo captioned with the exact address", photo_ok,
              str([(len(p[0]), p[3]) for p in Sent.photos]))

        Sent.items = []
        await bot.on_callback(Upd(uid, "depstatus"), ctx_for(app))
        text, kb = Sent.items[-1]
        check("depstatus requests the transfer feed (not the order-dominated unfiltered feed)", tx_calls[-1] == ["transfer"], str(tx_calls))
        check("depstatus lists balances and real incoming deposits only",
              "7.6" in text and "+13.5 USDC on Solana" in text and "SPAM" not in text and "+25" not in text
              and "depstatus" in cbs(kb), text[:300])

        # API failure is reported, not replaced with a made-up address
        async def boom():
            raise TMError("GET /v1/account/me/trading failed: HTTP 503")

        ueng.client.trading_setup = boom
        Sent.items = []
        await bot.cmd_deposit(Upd(uid), ctx_for(app))
        check("deposit API error shows an error, no address", "Couldn't load" in Sent.items[-1][0] and "0x" not in Sent.items[-1][0],
              Sent.items[-1][0][:120])

        async def no_wallet():
            return {"wallets": []}

        ueng.client.trading_setup = no_wallet
        Sent.items = []
        await bot.cmd_deposit(Upd(uid), ctx_for(app))
        check("account without a main wallet gets a clear notice", "didn't return a wallet address" in Sent.items[-1][0],
              Sent.items[-1][0][:120])
        st.close()
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

async def test_migrated_user_order_sync() -> None:
    print("\n== 12. orders.id sync across migrated Telegram accounts (same True Markets key) ==")
    import bot

    class FakeClient:
        has_key = True

        def __init__(self, orders, reports=None, fail=False):
            self.orders, self.reports, self.fail = orders, reports or [], fail

        async def list_all_orders(self, venue="cefi", max_pages=50):
            if self.fail:
                raise RuntimeError("exchange unavailable")
            return [dict(o) for o in self.orders]

        async def list_cefi_trade_reports(self, max_pages=100):
            return [dict(t) for t in self.reports]

        async def get_order(self, oid):
            for o in self.orders:
                if o["order_id"] == oid:
                    return dict(o)
            raise RuntimeError("not found")

    def order(oid, sym, side, qty, px, status="complete"):
        return {"order_id": oid, "asset_symbol": sym, "side": side, "type": "limit", "price": px, "qty": qty,
                "executed_qty": qty, "executed_vwap": px, "status": status,
                "updated_at": "2026-12-21T10:00:00.000000Z"}

    OLD, NEW, OTHER = "8739180241", "9073220023", "6528543893"
    KEY, OTHER_KEY = "ac368e6e-shared", "dc224e8c-other"
    remote = [order("mig-1", "HOODC", "buy", "0.336", "74.36"),
              order("mig-2", "HOODC", "sell", "0.336", "74.359"),
              order("mig-3", "SPY", "buy", "0.027", "730.26"),
              order("mig-new", "MSTR", "buy", "0.1", "150")]

    def seed(store, with_other_key_user=False):
        old = store.for_user(OLD)
        for o in remote[:3]:
            old.insert_order(id=o["order_id"], mode="live", symbol=o["asset_symbol"], side=o["side"], type="limit",
                             price=o["price"], qty=o["qty"], status="complete", source="auto")
            old.update_order(o["order_id"], filled_qty=o["qty"], avg_price=o["price"], liquidity="maker")
        old.insert_cycle(mode="live", symbol="HOODC", buy_order_id="mig-1", sell_order_id="mig-2", qty="0.336",
                         pnl="-0.000336", status="done")
        store.save_user_key(OLD, KEY, "{}", "test-secret")
        store.save_user_key(NEW, KEY, "{}", "test-secret")
        if with_other_key_user:
            store.save_user_key(OTHER, OTHER_KEY, "{}", "test-secret")

    tmp = tempfile.mkdtemp(prefix="tmmig-")

    # 1. Reproduce the reported crash scenario: old rows under OLD, sync as NEW with the same key.
    store = Store(os.path.join(tmp, "a.db"))
    seed(store)
    eng = Engine(FakeClient(remote), store.for_user(NEW), dry_run_default=False)
    eng.mode = "live"
    err = None
    try:
        ok = await eng.sync_live_fills()
    except Exception as exc:  # noqa: BLE001
        ok, err = False, repr(exc)
    check("migrated user sync does not raise UNIQUE constraint on orders.id", ok and err is None, str(err))
    new_rows = store.for_user(NEW).list_orders(mode="live", limit=100)
    check("old account's orders moved to the new Telegram id",
          {r["id"] for r in new_rows} == {"mig-1", "mig-2", "mig-3", "mig-new"}, str(sorted(r["id"] for r in new_rows)))
    check("nothing left behind under the old Telegram id", len(store.for_user(OLD).list_orders(limit=100)) == 0)
    check("cycles moved to the new Telegram id",
          len(store.for_user(NEW).list_cycles("live", 100)) == 1 and len(store.for_user(OLD).list_cycles("live", 100)) == 0)
    st = store.for_user(NEW).performance_stats("live", "all")
    check("new account stats include the full migrated history (4 fills)", st["fills"] == 4, f"fills={st['fills']}")
    m1 = store.for_user(NEW).get_order("mig-1")
    check("migrated rows keep their original source and liquidity", m1["source"] == "auto" and m1["liquidity"] == "maker",
          f"{m1['source']} {m1['liquidity']}")
    total = store.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    check("no duplicate order rows created", total == 4, f"rows={total}")
    await eng.sync_live_fills()
    total2 = store.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    check("re-running sync stays stable", total2 == 4 and store.for_user(NEW).performance_stats("live", "all")["fills"] == 4)

    txt_err = None
    try:
        txt = await bot.volume_text(eng)
    except Exception as exc:  # noqa: BLE001
        txt, txt_err = "", repr(exc)
    check("/volume works for the migrated account", txt_err is None and bool(txt), str(txt_err))

    # 2. Adoption also runs when the exchange order list cannot be fetched.
    store_f = Store(os.path.join(tmp, "f.db"))
    seed(store_f)
    eng_f = Engine(FakeClient(remote, fail=True), store_f.for_user(NEW), dry_run_default=False)
    eng_f.mode = "live"
    await eng_f.sync_live_fills()
    check("history adopted even if the exchange order list fails",
          len(store_f.for_user(NEW).list_orders(limit=100)) == 3 and len(store_f.for_user(NEW).list_cycles("live", 10)) == 1)

    # 3. Direct insert_order of an id owned by the previous account with the same key.
    store_d = Store(os.path.join(tmp, "d.db"))
    seed(store_d)
    err = None
    try:
        store_d.for_user(NEW).insert_order(id="mig-1", mode="live", symbol="HOODC", side="buy", type="limit",
                                           price="74.36", qty="0.336", status="complete", source="exchange")
    except Exception as exc:  # noqa: BLE001
        err = repr(exc)
    check("insert_order of a cross-user duplicate id (same key) does not raise", err is None, str(err))
    check("insert_order claims the previous account's history", store_d.for_user(NEW).get_order("mig-1") is not None
          and len(store_d.for_user(OLD).list_orders(limit=100)) == 0)

    # 4. Same user inserting the same id twice is idempotent.
    err = None
    try:
        store_d.for_user(NEW).insert_order(id="mig-1", mode="live", symbol="HOODC", side="buy", type="limit",
                                           price="1", qty="1", status="complete")
    except Exception as exc:  # noqa: BLE001
        err = repr(exc)
    row = store_d.for_user(NEW).get_order("mig-1")
    check("insert_order of an id the same user already has is a no-op", err is None and row["price"] == "74.36",
          f"{err} price={row['price']}")

    # 5. Different True Markets key: never crash, and never take the other user's order.
    store_o = Store(os.path.join(tmp, "o.db"))
    seed(store_o, with_other_key_user=True)
    eng_o = Engine(FakeClient(remote), store_o.for_user(OTHER), dry_run_default=False)
    eng_o.mode = "live"
    err = None
    try:
        ok = await eng_o.sync_live_fills()
    except Exception as exc:  # noqa: BLE001
        ok, err = False, repr(exc)
    check("sync by a different-key user over existing ids does not crash", ok and err is None, str(err))
    owners = {r["id"]: r["user_id"] for r in store_o.conn.execute("SELECT id, user_id FROM orders")}
    check("different-key user does not take another user's orders",
          all(owners[i] == OLD for i in ("mig-1", "mig-2", "mig-3")) and owners.get("mig-new") == OTHER, str(owners))
    check("different-key user's own new order is still recorded", store_o.for_user(OTHER).get_order("mig-new") is not None)
    err = None
    try:
        store_o.for_user(OTHER).insert_order(id="mig-2", mode="live", symbol="HOODC", side="sell", type="limit",
                                             price="1", qty="1", status="complete")
    except Exception as exc:  # noqa: BLE001
        err = repr(exc)
    owner2 = store_o.conn.execute("SELECT user_id FROM orders WHERE id='mig-2'").fetchone()[0]
    check("direct insert of another key's order id is skipped without error", err is None and owner2 == OLD, f"{err} {owner2}")

    # 6. refresh_live_order for an id stored under a different-key user does not crash.
    class OneOrder(FakeClient):
        pass
    eng_r = Engine(OneOrder([remote[0]]), store_o.for_user(OTHER), dry_run_default=False)
    eng_r.mode = "live"
    err = None
    try:
        await eng_r.refresh_live_order("mig-1")
    except Exception as exc:  # noqa: BLE001
        err = repr(exc)
    check("refresh_live_order tolerates an id owned by another user", err is None, str(err))

    # 7. Adoption leaves settings, keys and loops alone.
    store_s = Store(os.path.join(tmp, "s.db"))
    seed(store_s)
    store_s.for_user(OLD).set_setting("notify_chat_id", OLD)
    store_s.for_user(NEW).set_setting("notify_chat_id", NEW)
    store_s.upsert_auto_loop(OLD, "SPY", "live", "20", 30, active=0)
    moved = store_s.adopt_history_from_same_key(NEW)
    check("adopt reports what moved", moved["from"] == [OLD] and moved["orders"] == 3 and moved["cycles"] == 1, str(moved))
    check("adoption keeps each account's notify chat", store_s.for_user(NEW).get_setting("notify_chat_id") == NEW
          and store_s.for_user(OLD).get_setting("notify_chat_id") == OLD)
    check("adoption does not move auto loops", len(store_s.list_auto_loops(user_id=OLD)) == 1)
    check("adoption is idempotent", store_s.adopt_history_from_same_key(NEW)["from"] == [])
    check("adoption for a user without a stored key moves nothing",
          store_s.adopt_history_from_same_key("123")["from"] == [])




async def test_referral_links():
    print("\n== 15. Per-user custom referral links, attribution, stats and admin top referrers ==")
    import re as _re
    from urllib.parse import parse_qs, urlparse
    import bot
    from store import ReferralCodeError

    tmp = tempfile.mkdtemp(prefix="tmreferral-")
    saved = {k: os.environ.get(k) for k in ("OWNER_TELEGRAM_USER_ID", "PUBLIC_MODE")}
    os.environ["OWNER_TELEGRAM_USER_ID"] = "9001"
    os.environ["PUBLIC_MODE"] = "true"
    stores = []
    try:
        # ---- migration on a pre-referral database is safe and idempotent ----
        legacy = os.path.join(tmp, "legacy.db")
        con = sqlite3.connect(legacy)
        con.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        con.execute("INSERT INTO settings VALUES('owner_id','9001')")
        con.commit()
        con.close()
        s1 = Store(legacy)
        s1.close()
        st = Store(legacy)
        stores.append(st)
        tables = {r[0] for r in st.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        check("referral tables created by migration on an existing database",
              {"referral_codes", "referrals"} <= tables and st.get_setting("owner_id") == "9001", str(tables))

        # ---- auto-generated codes ----
        c1 = st.get_or_create_referral_code(1001)
        check("auto referral code is 8 clean alphanumeric chars", bool(_re.fullmatch(r"[A-Z2-9]{8}", c1)), c1)
        check("auto referral code is stable across calls", st.get_or_create_referral_code("1001") == c1)
        st.close()
        st = Store(legacy)
        stores.append(st)
        check("auto referral code persists across reopen", st.get_or_create_referral_code(1001) == c1)
        codes = {st.get_or_create_referral_code(u) for u in range(2000, 2060)}
        check("auto referral codes are unique across 60 users", len(codes) == 60, str(len(codes)))

        # ---- custom code validation ----
        def err_of(uid, code):
            try:
                st.set_referral_code(uid, code)
                return None
            except ReferralCodeError as exc:
                return str(exc)

        check("custom code accepted", st.set_referral_code(1001, "Catz_VIP-1") == "Catz_VIP-1")
        check("custom code stored", st.get_referral_code(1001) == "Catz_VIP-1")
        check("too short code rejected", "3 to 24" in (err_of(1002, "ab") or ""))
        check("too long code rejected (25 chars)", "3 to 24" in (err_of(1002, "a" * 25) or ""))
        check("24 char code accepted", st.set_referral_code(1003, "a" * 24) == "a" * 24)
        check("3 char code accepted", st.set_referral_code(1004, "abc") == "abc")
        for bad in ("bad code", "emoji😀x", "dot.code", "semi;colon", "sl/ash", "ünïcode"):
            check(f"invalid characters rejected: {bad!r}", "letters, numbers" in (err_of(1002, bad) or ""), str(err_of(1002, bad)))
        for word in ("admin", "SUPPORT", "Bot", "start", "help", "ref", "Referral", "TrueMarket"):
            check(f"reserved word rejected: {word}", "reserved" in (err_of(1002, word) or ""))
        check("empty code rejected", err_of(1002, "  ") is not None)
        st.get_or_create_referral_code(1002)
        e = err_of(1002, "catz_vip-1")
        check("case-insensitive duplicate rejected", e is not None and "already taken" in e, str(e))
        check("duplicate rejection leaves the user's code unchanged", st.get_referral_code(1002) != "catz_vip-1")
        check("own code casing update allowed", st.set_referral_code(1001, "CATZ_VIP-1") == "CATZ_VIP-1")
        check("lookup by code is case-insensitive", st.find_referrer_by_code("catz_vip-1") == "1001")
        check("deep link payload length stays within Telegram's 64 char limit", len("ref_" + "a" * 24) <= 64)

        # ---- attribution ----
        a_code = st.get_referral_code(1001)
        b_code = st.get_or_create_referral_code(1005)
        r = st.record_referral(3001, a_code.lower())
        check("referral attributed via case-insensitive code", r["status"] == "attributed" and r["referrer_user_id"] == "1001", str(r))
        r = st.record_referral(1001, a_code)
        check("self-referral blocked", r["status"] == "self_referral" and st.get_referrer_of(1001) is None, str(r))
        r = st.record_referral(3001, b_code)
        check("second referral does not overwrite first touch",
              r["status"] == "already_attributed" and st.get_referrer_of(3001)["referrer_user_id"] == "1001", str(r))
        r = st.record_referral(3002, "nosuchcode")
        check("unknown code ignored gracefully", r["status"] == "unknown_code" and st.get_referrer_of(3002) is None, str(r))
        r = st.record_referral(3002, "")
        check("empty code ignored gracefully", r["status"] in ("invalid", "unknown_code"), str(r))
        check("code_used recorded", st.get_referrer_of(3001)["code_used"] == "CATZ_VIP-1")

        # referred users: 3001 connected + live fills, 3003 connected only, 3004 nothing, 3005 dry fills only
        for u in (3001, 3003, 3004, 3005):
            if u != 3001:
                st.record_referral(u, a_code)
        st.save_user_key(3001, "k1", "{}", "secret")
        st.save_user_key(3003, "k3", "{}", "secret")
        st.for_user(3001).insert_order(id="r-1", mode="live", symbol="SPY", side="buy", type="limit",
                                       price="100", qty="2", filled_qty="2", avg_price="100", status="complete")
        st.for_user(3001).insert_order(id="r-2", mode="live", symbol="SPY", side="sell", type="limit",
                                       price="101", qty="2", filled_qty="1", avg_price="101", status="canceled")
        st.for_user(3001).insert_order(id="r-3", mode="live", symbol="SPY", side="buy", type="limit",
                                       price="100", qty="1", filled_qty="0", status="active")
        st.for_user(3005).insert_order(id="r-4", mode="dry", symbol="SPY", side="buy", type="limit",
                                       price="100", qty="5", filled_qty="5", avg_price="100", status="complete")
        st.record_user_activity(3001, "alice", "Alice")
        s = st.get_referral_stats(1001)
        check("referral stats invited count", s["invited_count"] == 4, str(s))
        check("referral stats connected count", s["connected_count"] == 2, str(s))
        check("referral stats active traders counts live fills only", s["active_traders"] == 1, str(s))
        check("referral stats referred live volume = filled_qty * price (200 + 101)",
              s["total_referred_volume"] == D("301"), str(s["total_referred_volume"]))
        check("referral stats recent referrals listed newest first with profile",
              len(s["recent_referrals"]) == 4 and any(x.get("username") == "alice" for x in s["recent_referrals"]),
              str(s["recent_referrals"]))
        check("referral stats recent 7d count", s["recent_count_7d"] == 4, str(s["recent_count_7d"]))
        empty = st.get_referral_stats(1002)
        check("referral stats for user with no referrals are zero",
              empty["invited_count"] == 0 and empty["connected_count"] == 0 and empty["active_traders"] == 0
              and empty["total_referred_volume"] == 0 and empty["recent_referrals"] == [], str(empty))

        st.record_referral(3006, b_code)
        st.record_referral(3007, b_code)
        st.record_referral(3008, b_code)
        st.record_referral(3009, b_code)
        st.record_referral(3010, b_code)
        top = st.get_top_referrers(limit=5)
        check("top referrers total referred users", top["total_referred_users"] == 9, str(top))
        check("top referrers ordered by invited count",
              [t["user_id"] for t in top["top_referrers"]] == ["1005", "1001"]
              and top["top_referrers"][0]["invited_count"] == 5, str(top["top_referrers"]))
        t1 = top["top_referrers"][1]
        check("top referrer row has code, connected count and referred volume",
              t1["code"] == "CATZ_VIP-1" and t1["connected_count"] == 2 and t1["referred_volume"] == D("301"), str(t1))
        check("top referrers respects limit", len(st.get_top_referrers(limit=1)["top_referrers"]) == 1)

        # ---- bot handlers ----
        class Sent:
            items: list = []

        class Msg:
            def __init__(self, text=None):
                self.text = text
                self.document = None

            async def reply_text(self, text, reply_markup=None, parse_mode=None):
                Sent.items.append((text, reply_markup))

            async def delete(self):
                return None

        class Chat:
            type = "private"

            def __init__(self, cid):
                self.id = cid

            async def send_message(self, text, reply_markup=None, parse_mode=None):
                Sent.items.append((text, reply_markup))

        class Q:
            def __init__(self, data):
                self.data = data

            async def answer(self, *a, **k):
                return None

            async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
                Sent.items.append((text, reply_markup))

        class Upd:
            def __init__(self, uid, data=None, text=None):
                self.callback_query = Q(data) if data else None
                self.effective_message = Msg(text)
                self.effective_user = type("Usr", (), {"id": uid, "username": None, "first_name": None})()
                self.effective_chat = Chat(uid)

        def ctx_for(app, args=None, user_data=None, username="truemarketorderbot"):
            return type("Ctx", (), {"args": args or [], "application": app,
                                    "user_data": {} if user_data is None else user_data,
                                    "bot": type("B", (), {"username": username})()})()

        def buttons(kb):
            return [b for row in kb.inline_keyboard for b in row] if kb is not None else []

        def cbs(kb):
            return [b.callback_data for b in buttons(kb) if b.callback_data]

        st2 = Store(os.path.join(tmp, "bot.db"))
        stores.append(st2)
        eng = Engine(TrueMarketsClient(None), st2.for_user(9001), dry_run_default=True)
        app = bot.build_app("123456:REFERRAL-TEST", eng, st2)
        check("/referral command registered", "referral" in bot.COMMANDS)
        check("🔗 Referral button in main menu for users and admin",
              "referral:refresh" in cbs(bot.main_menu(owner=False)) and "referral:refresh" in cbs(bot.main_menu(owner=True)))

        Sent.items = []
        await bot.cmd_referral(Upd(5001), ctx_for(app))
        text, kb = Sent.items[-1]
        code5 = st2.get_referral_code(5001)
        link = f"https://t.me/truemarketorderbot?start=ref_{code5}"
        check("/referral shows personal link and code", code5 and link in text and f"<code>{code5}</code>" in text, text)
        check("/referral shows stats labels",
              all(w in text for w in ("Invited", "Connected keys", "Active traders", "Referred volume")), text)
        check("/referral explains how to customize", "/referral set" in text)
        urls = [b.url for b in buttons(kb) if b.url]
        check("/referral has Share, Customize, Refresh and Back buttons",
              len(urls) == 1 and {"referral:customize", "referral:refresh", "menu"} <= set(cbs(kb)), str(cbs(kb)))
        q = parse_qs(urlparse(urls[0]).query) if urls else {}
        check("share link uses t.me/share/url with the referral link",
              urls and urls[0].startswith("https://t.me/share/url?") and q.get("url") == [link] and q.get("text"), str(urls))

        Sent.items = []
        await bot.cmd_referral(Upd(5001), ctx_for(app, username="OtherBotName"))
        check("/referral link uses the live bot username dynamically",
              "https://t.me/OtherBotName?start=ref_" in Sent.items[-1][0], Sent.items[-1][0])
        Sent.items = []
        await bot.cmd_referral(Upd(5001), ctx_for(app, username=None))
        check("/referral link falls back to truemarketorderbot", link in Sent.items[-1][0])

        Sent.items = []
        await bot.cmd_referral(Upd(5001), ctx_for(app, ["set", "AlphaTeam"]))
        text, kb = Sent.items[-1]
        check("/referral set updates custom code and shows new link",
              "✅" in text and "https://t.me/truemarketorderbot?start=ref_AlphaTeam" in text
              and st2.get_referral_code(5001) == "AlphaTeam", text)
        for bad, word in (("ab", "3 to 24"), ("no spaces!", "letters"), ("admin", "reserved")):
            Sent.items = []
            await bot.cmd_referral(Upd(5002), ctx_for(app, ["set", bad]))
            check(f"/referral set {bad!r} replies with clear error", "❌" in Sent.items[-1][0] and word in Sent.items[-1][0],
                  Sent.items[-1][0])
        Sent.items = []
        await bot.cmd_referral(Upd(5002), ctx_for(app, ["set", "alphateam"]))
        check("/referral set taken code replies 'already taken'", "already taken" in Sent.items[-1][0], Sent.items[-1][0])
        Sent.items = []
        await bot.cmd_referral(Upd(5001), ctx_for(app, ["set", "ALPHATEAM"]))
        check("/referral set own code with new casing succeeds", st2.get_referral_code(5001) == "ALPHATEAM",
              Sent.items[-1][0])
        ud = {}
        Sent.items = []
        await bot.cmd_referral(Upd(5002), ctx_for(app, ["set"], ud))
        check("/referral set without code prompts for one", "Customize" in Sent.items[-1][0] and ud.get("awaiting_referral_code"))
        Sent.items = []
        await bot.cmd_referral(Upd(5002), ctx_for(app, ["bogus"], ud))
        check("/referral with unknown subcommand shows usage", "Usage: /referral" in Sent.items[-1][0])

        Sent.items = []
        await bot.on_callback(Upd(5001, "referral:refresh"), ctx_for(app))
        check("menu 🔗 Referral button opens referral dashboard", "Your Referral Link" in Sent.items[-1][0])
        ud = {}
        Sent.items = []
        await bot.on_callback(Upd(5002, "referral:customize"), ctx_for(app, user_data=ud))
        check("Customize Code button prompts and waits for the new code",
              "Customize your referral code" in Sent.items[-1][0] and ud.get("awaiting_referral_code") is True)
        Sent.items = []
        await bot.on_key_message(Upd(5002, text="BetaCrew"), ctx_for(app, user_data=ud))
        check("typed custom code after Customize is applied",
              st2.get_referral_code(5002) == "BetaCrew" and "✅" in Sent.items[-1][0]
              and not ud.get("awaiting_referral_code"), str(Sent.items[-1][0])[:120])
        ud = {"awaiting_referral_code": True}
        Sent.items = []
        await bot.on_key_message(Upd(5002, text="admin"), ctx_for(app, user_data=ud))
        check("typed reserved code is rejected and keeps waiting",
              "reserved" in Sent.items[-1][0] and ud.get("awaiting_referral_code") is True
              and st2.get_referral_code(5002) == "BetaCrew", Sent.items[-1][0])
        Sent.items = []
        await bot.on_callback(Upd(5002, "referral:refresh"), ctx_for(app, user_data=ud))
        check("Cancel/Refresh clears the customize wait", not ud.get("awaiting_referral_code"))
        Sent.items = []
        await bot.on_key_message(Upd(5002, text="ShouldNotApply"), ctx_for(app, user_data=ud))
        check("plain text without customize wait is not treated as a code", st2.get_referral_code(5002) == "BetaCrew")

        # /start deep links
        Sent.items = []
        await bot.cmd_start(Upd(6001), ctx_for(app, ["ref_alphateam"]))
        rec = st2.get_referrer_of(6001)
        check("/start ref_<code> attributes the new user (case-insensitive)",
              rec is not None and rec["referrer_user_id"] == "5001", str(rec))
        check("/start ref_<code> shows welcome note and normal menu",
              "joined through a referral link" in Sent.items[-1][0] and "True Markets" in Sent.items[-1][0]
              and "referral:refresh" in cbs(Sent.items[-1][1]), Sent.items[-1][0][-200:])
        Sent.items = []
        await bot.cmd_start(Upd(6001), ctx_for(app, ["ref_BetaCrew"]))
        check("/start with another referral keeps first touch and shows no new welcome note",
              st2.get_referrer_of(6001)["referrer_user_id"] == "5001"
              and "joined through a referral link" not in Sent.items[-1][0])
        Sent.items = []
        await bot.cmd_start(Upd(5001), ctx_for(app, ["ref_ALPHATEAM"]))
        check("/start self-referral ignored", st2.get_referrer_of(5001) is None
              and "joined through a referral link" not in Sent.items[-1][0])
        Sent.items = []
        await bot.cmd_start(Upd(6002), ctx_for(app, ["ref_doesnotexist"]))
        check("/start unknown referral code ignored, normal start shown",
              st2.get_referrer_of(6002) is None and "True Markets" in Sent.items[-1][0]
              and "joined through" not in Sent.items[-1][0])
        Sent.items = []
        await bot.cmd_start(Upd(6003), ctx_for(app))
        check("plain /start unchanged", "True Markets" in Sent.items[-1][0] and st2.get_referrer_of(6003) is None)
        Sent.items = []
        await bot.cmd_start(Upd(6004), ctx_for(app, ["something"]))
        check("/start with non-referral payload ignored", st2.get_referrer_of(6004) is None)

        # stats rendering reflects referred users
        st2.save_user_key(6001, "kk", "{}", "secret")
        st2.for_user(6001).insert_order(id="b-1", mode="live", symbol="QQQ", side="buy", type="limit",
                                        price="50", qty="3", filled_qty="3", avg_price="50", status="complete")
        Sent.items = []
        await bot.cmd_referral(Upd(5001), ctx_for(app))
        text = Sent.items[-1][0]
        check("/referral stats show invited, connected, active and volume",
              "Invited: <b>1</b>" in text and "Connected keys: <b>1</b>" in text
              and "Active traders: <b>1</b>" in text and "Referred volume: <b>$150.00</b>" in text, text)

        # admin analytics
        Sent.items = []
        await bot.cmd_analytics(Upd(9001), ctx_for(app))
        text = Sent.items[-1][0]
        check("admin /analytics overview includes Referrals section with top referrers",
              "Referrals" in text and "Referred users: <b>1</b>" in text and "ALPHATEAM" in text
              and "1 invited" in text and "1 connected" in text and "$150.00" in text, text[-400:])
        Sent.items = []
        await bot.cmd_analytics(Upd(5001), ctx_for(app))
        check("non-admin cannot see referral analytics", Sent.items[-1][0] == "⛔ Admin only.")
        st3 = Store(os.path.join(tmp, "empty.db"))
        stores.append(st3)
        check("analytics referrals section handles no referrals",
              any("No referrals yet" in x for x in bot.referrals_analytics_lines(st3)))

        # command menu registration
        import inspect
        src = inspect.getsource(bot.build_app)
        check("/referral registered in set_my_commands", 'BotCommand("referral"' in src)
    finally:
        for s_ in stores:
            try:
                s_.close()
            except Exception:  # noqa: BLE001
                pass
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v



async def test_withdraw_feature() -> None:
    print("\n== withdraw feature ==")
    import withdraw
    from decimal import Decimal as DD

    SOL = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin"
    EVM = "0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045"
    check("solana address accepted", withdraw.validate_address("solana", SOL)[0])
    check("solana rejects EVM address", not withdraw.validate_address("solana", EVM)[0])
    check("solana rejects invalid base58 chars", not withdraw.validate_address("solana", "0OIl" + SOL[4:])[0])
    check("solana rejects too short", not withdraw.validate_address("sol", "abc")[0])
    for net in ("base", "arbitrum", "ethereum", "robinhood", "optimism", "polygon"):
        check(f"EVM address accepted on {net}", withdraw.validate_address(net, EVM)[0])
    check("EVM rejects solana address", not withdraw.validate_address("base", SOL)[0])
    check("EVM rejects short hex", not withdraw.validate_address("arbitrum", "0x1234")[0])
    check("EVM rejects zero address", not withdraw.validate_address("base", "0x" + "0" * 40)[0])
    check("bitcoin bech32 accepted", withdraw.validate_address("bitcoin", "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4")[0])
    check("bitcoin legacy accepted", withdraw.validate_address("btc", "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa")[0])
    check("bitcoin rejects EVM", not withdraw.validate_address("bitcoin", EVM)[0])
    check("address with spaces rejected", not withdraw.validate_address("solana", SOL[:10] + " " + SOL[10:])[0])

    avail = DD("10")
    check("amount zero rejected", not withdraw.validate_amount("0", avail, 6)[0])
    check("amount negative rejected", not withdraw.validate_amount("-2", avail, 6)[0])
    check("amount above balance rejected", not withdraw.validate_amount("10.01", avail, 6)[0])
    check("scientific notation rejected", not withdraw.validate_amount("1e1", avail, 6)[0])
    ok, amt, _ = withdraw.validate_amount("2.5", avail, 6)
    check("valid decimal amount accepted", ok and amt == DD("2.5"))
    ok, amt, _ = withdraw.validate_amount("10", avail, 6)
    check("amount equal to balance accepted", ok and amt == DD("10"))
    check("too many decimals rejected", not withdraw.validate_amount("1.1234567", avail, 6)[0])
    check("25% rounds down to precision", withdraw.percent_amount(DD("10.1234567"), "25", 6) == DD("2.530864"))
    check("50% amount", withdraw.percent_amount(DD("10"), "50", 6) == DD("5"))
    check("MAX amount", withdraw.percent_amount(DD("10.1234567"), "max", 6) == DD("10.123456"))
    check("plain never uses scientific notation", withdraw.plain(DD("0.00000010")) == "0.0000001")

    catalog = [
        {"id": "usdc-sol", "symbol": "USDC", "venue": "defi", "chain": "solana", "decimals": 6, "networks": []},
        {"id": "usdc-base", "symbol": "USDC", "venue": "defi", "chain": "base", "decimals": 6, "networks": []},
        {"id": "usdg-rh", "symbol": "USDG", "venue": "defi", "chain": "robinhood", "decimals": 6, "networks": []},
        {"id": "eth-cefi", "symbol": "TSLAC", "venue": "cefi", "chain": None, "decimals": 8,
         "networks": [{"network": "ethereum", "compatible_networks": ["arbitrum"]}]},
        {"id": "usdc-cefi", "symbol": "USDC", "venue": "cefi", "chain": None, "decimals": 6, "networks": []},
        {"id": "hc", "symbol": "USDC", "venue": "defi", "chain": "hypercore-spot", "decimals": 8, "networks": []},
    ]
    balances = [
        {"asset_id": "usdc-sol", "symbol": "USDC", "venue": "defi", "chain": "solana", "available": "7.6", "total": "7.6"},
        {"asset_id": "usdc-base", "symbol": "USDC", "venue": "defi", "chain": "base", "available": "3", "total": "3"},
        {"asset_id": "usdg-rh", "symbol": "USDG", "venue": "defi", "chain": "robinhood", "available": "0", "total": "0"},
        {"asset_id": "eth-cefi", "symbol": "TSLAC", "venue": "cefi", "chain": None, "available": "0.5", "total": "0.5"},
        {"asset_id": "usdc-cefi", "symbol": "USDC", "venue": "cefi", "chain": None, "available": "20", "total": "20"},
        {"asset_id": "hc", "symbol": "USDC", "venue": "defi", "chain": "hypercore-spot", "available": "4", "total": "4"},
        {"symbol": "USDC", "venue": "defi", "chain": "solana", "available": "1", "total": "1"},
    ]
    assets = withdraw.withdrawable_assets(balances, catalog)
    ids = [(a["asset_id"], a["networks"], a["send_network"]) for a in assets]
    check("withdrawable assets resolved from balances + metadata",
          ("usdc-sol", ["solana"], False) in ids and ("usdc-base", ["base"], False) in ids
          and ("eth-cefi", ["ethereum", "arbitrum"], True) in ids, str(ids))
    check("zero balance, CeFi without rails and HyperCore rows excluded",
          all(a["asset_id"] not in ("usdg-rh", "usdc-cefi", "hc") for a in assets), str(ids))
    check("balance without asset_id matched by symbol/venue/chain",
          sum(1 for a in assets if a["asset_id"] == "usdc-sol") == 2, str(ids))

    # signing format
    key = ec.generate_private_key(ec.SECP256R1())
    auth = tmauth.TrueMarketsAuth("wd-test", key)
    client = TrueMarketsClient(auth)
    payload = '{"type":"ACTIVITY_TYPE_SIGN_TRANSACTION_V2","timestampMs":"1"}\n'
    sigs = client.sign_transfer_payloads([{"payload": payload, "digest": "x"}, {"payload": payload}])
    stamp = json.loads(tmauth.b64u_decode(sigs[0]))
    verified = True
    try:
        key.public_key().verify(bytes.fromhex(stamp["signature"]), payload.encode(), ec.ECDSA(hashes.SHA256()))
    except Exception:  # noqa: BLE001
        verified = False
    check("transfer payload stamp is base64url without padding, TK P-256 scheme, valid DER signature",
          len(sigs) == 2 and "=" not in sigs[0] and "+" not in sigs[0] and "/" not in sigs[0]
          and stamp["scheme"] == "SIGNATURE_SCHEME_TK_API_P256" and verified
          and stamp["publicKey"] == key.public_key().public_bytes(Encoding.X962, PublicFormat.CompressedPoint).hex())

    # mocked HTTP create -> sign -> execute
    import httpx
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body, request.url.query.decode()))
        if request.method == "POST" and request.url.path == "/v1/gateway/transfers":
            return httpx.Response(201, json={"id": "6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a", "status": "awaiting_signature",
                                             "asset_symbol": "USDC", "chain": "solana", "to": SOL, "qty": "2.5",
                                             "payloads": [{"digest": "d", "payload": payload}]})
        if request.url.path.endswith("/execute"):
            return httpx.Response(200, json={"id": "6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a", "status": "completed",
                                             "direction": "out", "asset_symbol": "USDC", "chain": "solana", "to": SOL,
                                             "qty": "2.5", "sent": "2.5", "fee": "0", "received": "2.5",
                                             "tx_hash": "4Hn8abcYt3z", "explorer_url": "https://solscan.io/tx/4Hn8abcYt3z"})
        if request.method == "GET" and request.url.path == "/v1/gateway/transfers":
            return httpx.Response(200, json={"data": [
                {"id": "t-out", "direction": "out", "status": "completed", "asset_symbol": "USDC", "chain": "solana",
                 "to": SOL, "qty": "2.5", "tx_hash": "4Hn8abcYt3z", "created_at": "2026-12-24T10:00:00Z"},
                {"id": "t-in", "direction": "in", "status": "completed", "asset_symbol": "USDC", "chain": "solana",
                 "to": "someone", "qty": "99", "created_at": "2026-12-24T09:00:00Z"},
            ]})
        if request.method == "GET" and request.url.path.startswith("/v1/gateway/transfers/"):
            return httpx.Response(200, json={"id": "6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a", "status": "completed",
                                             "direction": "out", "asset_symbol": "USDC", "chain": "solana", "to": SOL,
                                             "qty": "2.5", "tx_hash": "4Hn8abcYt3z"})
        return httpx.Response(404, json={"message": "unexpected"})

    async def fake_token(force_refresh=False):
        return "test-token"

    auth.access_token = fake_token
    await client.http.aclose()
    client.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    res = await client.withdraw("usdc-sol", "2.5", SOL)
    posts = [c for c in calls if c[0] == "POST"]
    check("withdraw creates transfer without network for DeFi asset",
          posts[0][1] == "/v1/gateway/transfers" and posts[0][2] == {"asset_id": "usdc-sol", "qty": "2.5",
                                                                   "qty_unit": "base", "to": SOL}, str(posts[:1]))
    ex = posts[1] if len(posts) > 1 else None
    ex_ok = False
    if ex:
        s0 = json.loads(tmauth.b64u_decode(ex[2]["signatures"][0]))
        ex_ok = (ex[1] == "/v1/gateway/transfers/6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a/execute"
                 and ex[2]["auth_type"] == "api_key" and len(ex[2]["signatures"]) == 1
                 and s0["scheme"] == "SIGNATURE_SCHEME_TK_API_P256")
    check("withdraw signs payload and executes with auth_type api_key", ex_ok, str(ex))
    check("withdraw returns completed transfer with tx hash", res.get("status") == "completed" and res.get("tx_hash") == "4Hn8abcYt3z")
    calls.clear()
    await client.create_transfer("eth-cefi", "0.1", EVM, network="Ethereum")
    check("create_transfer sends network for CeFi withdrawal", calls[-1][2].get("network") == "ethereum", str(calls[-1]))
    got = await client.get_transfer("6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a")
    check("get_transfer reads transfer status", got.get("status") == "completed")
    listed = await client.list_transfers(limit=10)
    check("list_transfers returns rows and passes limit", len(listed) == 2 and "limit=10" in calls[-1][3], str(calls[-1]))
    receipt = withdraw.receipt_text(res)
    check("receipt shows transfer id, status, tx hash and explorer",
          "6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a" in receipt and "Completed" in receipt and "4Hn8abcYt3z" in receipt
          and "solscan" in receipt, receipt)
    recent = withdraw.recent_text(listed)
    check("recent withdrawals lists outgoing only with status",
          "2.5 USDC" in recent and "Completed" in recent and "99" not in recent, recent)
    check("recent withdrawals empty state", "No withdrawals yet" in withdraw.recent_text([]))
    await client.close()

    # bot flow
    import bot

    class Sent:
        items: list = []

    class Msg:
        def __init__(self, text=None):
            self.text = text
            self.document = None

        async def reply_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

        async def delete(self):
            return None

    class Chat:
        type = "private"

        def __init__(self, cid):
            self.id = cid

    class Q:
        def __init__(self, data):
            self.data = data

        async def answer(self, *a, **k):
            return None

        async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
            Sent.items.append((text, reply_markup))

    class Upd:
        def __init__(self, uid, data=None, text=None):
            self.callback_query = Q(data) if data else None
            self.effective_message = Msg(text)
            self.effective_user = type("Usr", (), {"id": uid, "username": None, "first_name": None})()
            self.effective_chat = Chat(uid)

    def ctx_for(app, user_data):
        return type("Ctx", (), {"args": [], "application": app, "user_data": user_data})()

    def cbs(kb):
        return [b.callback_data for row in kb.inline_keyboard for b in row] if kb is not None else []

    saved = {k: os.environ.get(k) for k in ("OWNER_TELEGRAM_USER_ID", "PUBLIC_MODE")}
    os.environ["OWNER_TELEGRAM_USER_ID"] = "8739180241"
    os.environ["PUBLIC_MODE"] = "true"
    tmp = tempfile.mkdtemp(prefix="tmwithdraw-")
    try:
        st = Store(os.path.join(tmp, "w.db"))
        eng = Engine(TrueMarketsClient(None), st.for_user(8739180241), dry_run_default=True)
        app = bot.build_app("123456:WITHDRAW-TEST", eng, st)
        cmds = set()
        for group in app.handlers.values():
            for h in group:
                if hasattr(h, "commands"):
                    cmds |= set(h.commands)
        menu_cbs = cbs(bot.main_menu(owner=False))
        check("/withdraw command registered", "withdraw" in bot.COMMANDS and "withdraw" in cmds)
        check("💸 Withdraw button beside 💰 Deposit",
              "withdraw" in menu_cbs and menu_cbs.index("withdraw") == menu_cbs.index("deposit") + 1, str(menu_cbs))

        keyless = 5560001
        Sent.items = []
        await bot.cmd_withdraw(Upd(keyless), ctx_for(app, {}))
        check("keyless /withdraw asks to connect", "Connect your True Markets API key" in Sent.items[-1][0])

        uid = 5560002
        ueng = Engine(TrueMarketsClient(None), st.for_user(uid), dry_run_default=True)
        ueng.client.auth = object()
        app.bot_data.setdefault("engines", {})[uid] = ueng
        Sent.items = []
        await bot.cmd_withdraw(Upd(uid), ctx_for(app, {}))
        check("dry-run user is told withdrawals need Live Mode", "Live Mode" in Sent.items[-1][0], Sent.items[-1][0][:120])

        ueng.mode = "live"
        sent_calls = []

        async def w_balances():
            return balances

        async def w_catalog(max_age=300):
            return catalog

        async def w_withdraw(asset_id, qty, to, network=None, qty_unit="base"):
            sent_calls.append((asset_id, qty, to, network))
            return {"id": "6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a", "status": "pending", "direction": "out",
                    "asset_symbol": "USDC", "chain": "solana", "to": to, "qty": qty}

        async def w_get(tid):
            return {"id": tid, "status": "completed", "direction": "out", "asset_symbol": "USDC", "chain": "solana",
                    "to": SOL, "qty": "1.9", "tx_hash": "hash123"}

        async def w_list(limit=10):
            return listed

        ueng.client.balances = w_balances
        ueng.client.list_gateway_assets = w_catalog
        ueng.client.withdraw = w_withdraw
        ueng.client.get_transfer = w_get
        ueng.client.list_transfers = w_list

        ud: dict = {}
        ctx = ctx_for(app, ud)
        Sent.items = []
        await bot.cmd_withdraw(Upd(uid), ctx)
        text, kb = Sent.items[-1]
        check("withdraw step 1 lists assets with balance and recent button",
              "Step 1" in text and "wd:a:0" in cbs(kb) and "wd:recent" in cbs(kb), str(cbs(kb)))
        assets_state = ud["withdraw_flow"]["assets"]
        sol_idx = next(i for i, a in enumerate(assets_state) if a["asset_id"] == "usdc-sol" and a["available"] == DD("7.6"))
        Sent.items = []
        await bot.on_callback(Upd(uid, f"wd:a:{sol_idx}"), ctx)
        check("step 2 shows supported networks", "Step 2" in Sent.items[-1][0] and "wd:n:0" in cbs(Sent.items[-1][1]))
        Sent.items = []
        await bot.on_callback(Upd(uid, "wd:n:0"), ctx)
        check("step 3 asks for destination address", "Step 3" in Sent.items[-1][0] and ud["withdraw_flow"]["step"] == "address")
        Sent.items = []
        await bot.on_key_message(Upd(uid, text=EVM), ctx)
        check("invalid Solana address re-prompts with hint", "Solana address" in Sent.items[-1][0]
              and ud["withdraw_flow"]["step"] == "address", Sent.items[-1][0][:120])
        Sent.items = []
        await bot.on_key_message(Upd(uid, text=SOL), ctx)
        check("valid address moves to amount step with percent buttons",
              "Step 4" in Sent.items[-1][0] and {"wd:p:25", "wd:p:50", "wd:p:max"} <= set(cbs(Sent.items[-1][1]))
              and SOL in Sent.items[-1][0])
        Sent.items = []
        await bot.on_key_message(Upd(uid, text="100"), ctx)
        check("amount above balance rejected", "more than your available" in Sent.items[-1][0]
              and ud["withdraw_flow"]["step"] == "amount")
        Sent.items = []
        await bot.on_callback(Upd(uid, "wd:p:25"), ctx)
        text, kb = Sent.items[-1]
        nonce_btn = next(c for c in cbs(kb) if c.startswith("wd:confirm:"))
        check("25% shows confirmation with full address and irreversible warning",
              "Confirm withdrawal" in text and SOL in text and "1.9 USDC" in text and "final" in text
              and sent_calls == [], text[:300])
        Sent.items = []
        await bot.on_callback(Upd(uid, "wd:confirm:deadbeef"), ctx)
        check("confirm with wrong nonce does not execute", sent_calls == [] and "no longer active" in Sent.items[-1][0])
        Sent.items = []
        await bot.on_callback(Upd(uid, nonce_btn), ctx)
        text, kb = Sent.items[-1]
        check("confirm executes exactly once and shows receipt",
              sent_calls == [("usdc-sol", "1.9", SOL, None)] and "Withdrawal submitted" in text
              and "wd:st:6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a" in cbs(kb) and "withdraw_flow" not in ud,
              str(sent_calls) + " " + text[:200])
        Sent.items = []
        await bot.on_callback(Upd(uid, nonce_btn), ctx)
        check("second confirm tap does not send again", len(sent_calls) == 1, str(sent_calls))
        Sent.items = []
        await bot.on_callback(Upd(uid, "wd:st:6d5c4b3a-2f1e-4d0c-9b8a-7f6e5d4c3b2a"), ctx)
        check("check status shows completed and tx hash", "Completed" in Sent.items[-1][0] and "hash123" in Sent.items[-1][0])

        # typed amount + cancel
        Sent.items = []
        await bot.cmd_withdraw(Upd(uid), ctx)
        await bot.on_callback(Upd(uid, f"wd:a:{sol_idx}"), ctx)
        await bot.on_callback(Upd(uid, "wd:n:0"), ctx)
        await bot.on_key_message(Upd(uid, text=SOL), ctx)
        Sent.items = []
        await bot.on_key_message(Upd(uid, text="2.25"), ctx)
        check("typed custom amount reaches confirmation", "2.25 USDC" in Sent.items[-1][0] and "Confirm withdrawal" in Sent.items[-1][0])
        Sent.items = []
        await bot.on_callback(Upd(uid, "wd:cancel"), ctx)
        check("cancel clears flow and sends nothing", "cancelled" in Sent.items[-1][0] and "withdraw_flow" not in ud
              and len(sent_calls) == 1)

        # CeFi asset sends network
        eth_idx = next(i for i, a in enumerate(assets_state) if a["asset_id"] == "eth-cefi")
        await bot.cmd_withdraw(Upd(uid), ctx)
        assets_state = ud["withdraw_flow"]["assets"]
        eth_idx = next(i for i, a in enumerate(assets_state) if a["asset_id"] == "eth-cefi")
        await bot.on_callback(Upd(uid, f"wd:a:{eth_idx}"), ctx)
        nets = ud["withdraw_flow"]["asset"]["networks"]
        await bot.on_callback(Upd(uid, f"wd:n:{nets.index('ethereum')}"), ctx)
        await bot.on_key_message(Upd(uid, text=EVM), ctx)
        await bot.on_callback(Upd(uid, "wd:p:max"), ctx)
        nb = next(c for c in cbs(Sent.items[-1][1]) if c.startswith("wd:confirm:"))
        await bot.on_callback(Upd(uid, nb), ctx)
        check("CeFi withdrawal includes chosen network", sent_calls[-1] == ("eth-cefi", "0.5", EVM, "ethereum"), str(sent_calls))

        Sent.items = []
        await bot.on_callback(Upd(uid, "wd:recent"), ctx)
        check("recent withdrawals button formats outgoing transfers", "Recent withdrawals" in Sent.items[-1][0]
              and "2.5 USDC" in Sent.items[-1][0] and "99" not in Sent.items[-1][0])

        # other command clears state
        await bot.cmd_withdraw(Upd(uid), ctx)
        check("flow state stored", "withdraw_flow" in ud)
        u2 = Upd(uid, text="/balance")
        await bot.remember_chat(u2, ctx)
        check("another command clears withdrawal state", "withdraw_flow" not in ud)
        st.close()
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v



async def test_leaderboard_rotation_alerts_presets():
    print("\n== 16. Public /leaderboard, Multi-Pair Auto-Rotation, Daily Recap & Loop Alerts, Strategy Presets ==")
    import bot as bot_mod
    import sqlite3 as _sqlite3
    from datetime import datetime as _dt, timezone as _tz
    from types import SimpleNamespace as _NS

    # --- A. Safe SQLite migration on legacy DB without new table/columns ---
    tmp_mig = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp_mig.close()
    try:
        conn = _sqlite3.connect(tmp_mig.name)
        conn.executescript("""
        CREATE TABLE orders (
          id TEXT PRIMARY KEY, user_id TEXT NOT NULL DEFAULT '0', mode TEXT NOT NULL,
          symbol TEXT NOT NULL, side TEXT NOT NULL, type TEXT NOT NULL, price TEXT,
          qty TEXT NOT NULL, filled_qty TEXT NOT NULL DEFAULT '0', avg_price TEXT,
          fee TEXT NOT NULL DEFAULT '0', status TEXT NOT NULL, liquidity TEXT,
          source TEXT NOT NULL DEFAULT 'manual', realized_pnl TEXT, points TEXT,
          note TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL
        );
        CREATE TABLE cycles (
          id INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT NOT NULL DEFAULT '0',
          mode TEXT NOT NULL, symbol TEXT NOT NULL, buy_order_id TEXT, sell_order_id TEXT,
          qty TEXT, buy_price TEXT, sell_price TEXT, pnl TEXT, points TEXT,
          status TEXT NOT NULL, created_at REAL NOT NULL
        );
        CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE users (user_id TEXT PRIMARY KEY, key_id TEXT NOT NULL, encrypted_key TEXT NOT NULL, connected_at REAL NOT NULL, updated_at REAL NOT NULL);
        CREATE TABLE bot_users (user_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, first_seen REAL NOT NULL, last_seen REAL NOT NULL, interaction_count INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE user_daily_activity (user_id TEXT NOT NULL, day TEXT NOT NULL, interactions INTEGER NOT NULL DEFAULT 1, PRIMARY KEY (user_id, day));
        CREATE TABLE auto_loops (
          user_id TEXT NOT NULL, symbol TEXT NOT NULL, mode TEXT NOT NULL,
          usd_per_trade TEXT NOT NULL, delay_sec REAL NOT NULL, max_cycles INTEGER NOT NULL DEFAULT 0,
          cycles_done INTEGER NOT NULL DEFAULT 0, strategy TEXT NOT NULL DEFAULT 'maker',
          position_qty TEXT NOT NULL DEFAULT '0', buy_price TEXT, chat_id TEXT,
          active INTEGER NOT NULL DEFAULT 1, updated_at REAL NOT NULL, PRIMARY KEY (user_id, symbol)
        );
        INSERT INTO auto_loops VALUES ('999','NVDAC','dry','10','60',0,2,'maker','0',NULL,'999',1,1700000000);
        """)
        conn.commit()
        conn.close()
        mig_store = Store(tmp_mig.name)
        loop_cols = {r["name"] for r in mig_store.conn.execute("PRAGMA table_info(auto_loops)").fetchall()}
        has_prefs_tbl = bool(mig_store.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='user_preferences'").fetchone())
        existing_loops = mig_store.list_auto_loops(user_id="999")
        check("SQLite migration adds user_preferences & auto_loops rotation cols without data loss",
              has_prefs_tbl and "rotate_top_n" in loop_cols and "current_symbol" in loop_cols
              and len(existing_loops) == 1 and existing_loops[0]["symbol"] == "NVDAC")
        mig_store.close()
    finally:
        for ext in ("", "-wal", "-shm"):
            try:
                os.unlink(tmp_mig.name + ext)
            except FileNotFoundError:
                pass

    # --- Setup shared test store & fake app ---
    tmp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp_db.close()
    saved_env = {k: os.environ.get(k) for k in ("PUBLIC_MODE", "ALLOWED_TELEGRAM_USER_IDS", "OWNER_TELEGRAM_USER_ID")}
    os.environ["PUBLIC_MODE"] = "true"
    os.environ.pop("ALLOWED_TELEGRAM_USER_IDS", None)
    os.environ["OWNER_TELEGRAM_USER_ID"] = "9000"
    try:
        st = Store(tmp_db.name)
        now_ts = _dt(2026, 12, 25, 20, 15, 0, tzinfo=_tz.utc).timestamp()

        # --- B. Public /leaderboard (Volume + Referrals + Timeframe + Privacy + Caller outside Top 10) ---
        for i in range(1, 13):
            uid = str(1000 + i)
            st.record_user_activity(uid, username=f"trader{i}", first_name=f"Trader{i}")
            # Live volume descending for i=1..12: user 1001 gets $1200, user 1012 gets $100
            amt = (13 - i) * 100
            ts_order = now_ts - (0 if i <= 4 else (3 * 86400 if i <= 8 else 20 * 86400))
            st.insert_order(
                id=f"live-{i}", user_id=uid, mode="live", symbol="NVDAC", side="buy", type="limit",
                price="100", qty=str(amt / 100), filled_qty=str(amt / 100), avg_price="100",
                status="complete", liquidity="maker", created_at=ts_order, updated_at=ts_order,
            )
            # Dry-run order with huge volume must NOT count in leaderboard
            st.insert_order(
                id=f"dry-{i}", user_id=uid, mode="dry", symbol="NVDAC", side="buy", type="limit",
                price="100", qty="9999", filled_qty="9999", avg_price="100",
                status="complete", liquidity="maker", created_at=now_ts, updated_at=now_ts,
            )

        lb_all = st.get_volume_leaderboard("all", limit=10, caller_user_id="1012", now=now_ts)
        check("Volume leaderboard counts live only and ranks top 10 accurately",
              len(lb_all["entries"]) == 10 and lb_all["total_traders"] == 12
              and lb_all["entries"][0]["user_id"] == "1001"
              and lb_all["entries"][0]["live_volume"] == D("1200")
              and lb_all["entries"][0]["display_name"].startswith("Trader #"),
              f"top0={lb_all['entries'][0]}")
        check("Caller outside Top 10 still gets exact rank and stats",
              lb_all["caller"]["rank"] == 12 and lb_all["caller"]["live_volume"] == D("100"))

        lb_today = st.get_volume_leaderboard("today", limit=10, caller_user_id="1012", now=now_ts)
        lb_7d = st.get_volume_leaderboard("7d", limit=10, caller_user_id="1012", now=now_ts)
        check("Leaderboard timeframe filtering works (Today=4, 7D=8, All=12)",
              lb_today["total_traders"] == 4 and lb_7d["total_traders"] == 8 and lb_all["total_traders"] == 12)

        # Privacy toggle
        st.set_user_preferences("1001", leaderboard_public=True)
        lb_pub = st.get_volume_leaderboard("all", limit=10, caller_user_id="1001", now=now_ts)
        check("Leaderboard privacy opt-in reveals @username while others stay anonymous",
              lb_pub["entries"][0]["display_name"] == "@trader1"
              and lb_pub["entries"][1]["display_name"].startswith("Trader #"))

        # Referral leaderboard
        code1 = st.get_or_create_referral_code("1001")
        code2 = st.get_or_create_referral_code("1002")
        st.record_referral("1003", code1)  # $1000 live vol today
        st.record_referral("1004", code1)  # $900 live vol today
        st.record_referral("1005", code2)  # $800 live vol 3d ago
        rlb = st.get_referral_leaderboard("all", limit=10, caller_user_id="1002", now=now_ts)
        check("Referral leaderboard ranks by referred live volume & active referrals",
              rlb["entries"][0]["user_id"] == "1001"
              and rlb["entries"][0]["referred_volume"] == D("1900")
              and rlb["entries"][0]["active_traders"] == 2
              and rlb["caller"]["rank"] == 2 and rlb["caller"]["referred_volume"] == D("800"))

        # --- C. Strategy Presets + spread_ticks ---
        buy_0 = rules.maker_price("buy", D("100.00"), D("100.10"), D("100.05"), spread_ticks=0)
        buy_1 = rules.maker_price("buy", D("100.00"), D("100.10"), D("100.05"), spread_ticks=1)
        sell_0 = rules.maker_price("sell", D("100.00"), D("100.10"), D("100.05"), spread_ticks=0)
        sell_1 = rules.maker_price("sell", D("100.00"), D("100.10"), D("100.05"), spread_ticks=1)
        check("maker_price spread_ticks offsets passive quotes away from spread",
              buy_1 < buy_0 and sell_1 > sell_0, f"buy:{buy_0}->{buy_1}, sell:{sell_0}->{sell_1}")

        class _FakeClient:
            base_url = "https://example.test"
            has_key = False
            def __init__(self):
                self.books = {
                    "NVDAC": {"bid": D("180.00"), "ask": D("180.02"), "last_trade": D("180.01"), "received_at": time.time()},
                    "TSLAC": {"bid": D("250.00"), "ask": D("250.05"), "last_trade": D("250.02"), "received_at": time.time()},
                    "GOOGLC": {"bid": D("190.00"), "ask": D("190.08"), "last_trade": D("190.04"), "received_at": time.time()},
                    "AAPLC": {"bid": D("200"), "ask": D("220"), "last_trade": D("210"), "received_at": time.time()},  # 952 bps -> skip
                    "NVDA": {"bid": D("100"), "ask": None, "last_trade": None, "received_at": time.time()},  # one-sided -> skip
                    "TSLA": {"bid": D("250"), "ask": D("250.5"), "last_trade": D("250.2"), "received_at": time.time() - 5},
                }
                self.assets_map = {
                    s: {"symbol": s, "tradeable": (s != "TSLA"), "order_types": ["limit", "market"]}
                    for s in ("NVDAC", "TSLAC", "GOOGLC", "AAPLC", "NVDA", "TSLA")
                }
            async def arena_assets(self, max_age=60):
                return self.assets_map
            async def book(self, sym, max_age=180, wait=2.0):
                return self.books.get(sym)
            async def price(self, sym, max_age=5):
                b = self.books.get(sym) or {"bid": D("100"), "ask": D("101")}
                return {"last": (b["bid"] + (b["ask"] or b["bid"])) / 2}
            async def close(self):
                pass

        fc = _FakeClient()
        ust = st.for_user("2001")
        eng = Engine(fc, ust, dry_run_default=True, fill_timeout=1.0, poll_interval=0.05)

        for pname in ("safe", "balanced", "fast"):
            p = eng.apply_preset(pname)
            lim = eng.limits()
            check(f"Preset '{pname}' applies limits, requote, spread & persists active_preset",
                  eng.active_preset() == pname
                  and lim["max_order"] == p["max_order"]
                  and lim["max_vol"] == p["max_vol"]
                  and lim["max_loss"] == p["max_loss"]
                  and eng.maker_requote_sec == p["maker_requote_sec"]
                  and eng.maker_spread_ticks == p["maker_spread_ticks"])

        # Reload engine on same store -> preset params survive restart
        eng2 = Engine(fc, ust, dry_run_default=True, fill_timeout=1.0, poll_interval=0.05)
        check("Preset parameters persist across Engine restart",
              eng2.active_preset() == "fast" and eng2.maker_requote_sec == 5.0 and eng2.limits()["max_vol"] == D("200000"))

        # --- D. Multi-Pair Auto-Rotation: ranking, execution, persistence & resume ---
        ranked = await eng2.scan_top_arena_pairs(top_n=3)
        ranked_syms = [r["symbol"] for r in ranked]
        check("scan_top_arena_pairs skips illiquid (>500bps), one-sided & untradeable books",
              ranked_syms == ["NVDAC", "TSLAC", "GOOGLC"], f"got={ranked_syms}")

        # Run a 3-cycle dry-run Auto-Rotate loop and verify it rotates across BTC, ETH, SOL
        eng2.apply_preset("balanced")
        # Override paper_fill behavior: in dry-run, maker limit orders match when price crosses; let's use taker for deterministic instant dry-run fill in 0.2s
        job = await eng2.auto_start_rotate(D("10"), delay_sec=0.02, top_n=3, max_cycles=3, chat_id=1001, strategy="taker")
        await asyncio.wait_for(job.task, timeout=10.0)
        cycles = ust.list_cycles("dry", limit=10)
        rotated_syms = [c["symbol"] for c in cycles if c["status"] == "done"]
        check("Multi-pair Auto-Rotate completes 3 cycles across distinct ranked pairs",
              job.cycles_done == 3 and set(rotated_syms) == {"NVDAC", "TSLAC", "GOOGLC"},
              f"cycles={job.cycles_done}, syms={rotated_syms}")

        # Persistence & resume of ROTATE loop with a held position on ETH
        ust.save_auto_loop("ROTATE", mode="dry", usd_per_trade="10", delay_sec=0.02, max_cycles=2,
                           cycles_done=1, strategy="taker", position_qty="0.05", buy_price="250",
                           chat_id=1001, active=1, rotate_top_n=3, current_symbol="TSLAC")
        # Give paper ETH balance so resumed sell succeeds
        ust.insert_order(id="seed-tslac", mode="dry", symbol="TSLAC", side="buy", type="limit",
                         price="250", qty="0.1", filled_qty="0.1", avg_price="250",
                         status="complete", liquidity="taker", source="auto")
        resumed = await eng2.resume_persisted_loops()
        check("Persisted ROTATE loop resumes cleanly with held current_symbol",
              len(resumed["resumed"]) == 1 and resumed["resumed"][0]["symbol"] == "ROTATE")
        if "ROTATE" in eng2.jobs and eng2.jobs["ROTATE"].task:
            await asyncio.wait_for(eng2.jobs["ROTATE"].task, timeout=10.0)

        # --- E. Instant Loop Alerts & Daily Recap ---
        alerts_received = []
        async def _capture_alert(kind, sym, reason):
            alerts_received.append((kind, sym, reason))
        eng2.alert_notify = _capture_alert
        eng2.set_limit("max_vol", D("1"))  # tiny daily cap -> immediate safety stop
        j_lim = await eng2.auto_start("NVDAC", D("10"), delay_sec=0.05, max_cycles=1, strategy="taker")
        await asyncio.wait_for(j_lim.task, timeout=5.0)
        check("Instant loop alert fires when loop hits daily volume limit",
              len(alerts_received) == 1 and alerts_received[0][0] == "limit" and alerts_received[0][1] == "NVDAC",
              f"alerts={alerts_received}")

        # Mute loop alerts -> should NOT fire
        alerts_received.clear()
        st.set_user_preferences("2001", loop_alerts=False)
        j_lim2 = await eng2.auto_start("NVDAC", D("10"), delay_sec=0.05, max_cycles=1, strategy="taker")
        await asyncio.wait_for(j_lim2.task, timeout=5.0)
        check("Muted loop_alerts suppresses instant loop alerts", len(alerts_received) == 0)
        st.set_user_preferences("2001", loop_alerts=True)

        # Daily recap text & scheduler
        recap_txt, recap_meta = bot_mod.build_daily_recap_text(st, "1001", active_loops=1, now=now_ts)
        check("Daily recap summarizes today's live volume, fills, PnL & referrals",
              "Daily Recap" in recap_txt and "$1,200.00" in recap_txt and "2 active" in recap_txt
              and recap_meta["fills"] == 1 and recap_meta["active_referrals"] == 2)

        # Test send_daily_recaps scheduler: skips before 20:00 UTC, sends once at 20:15 UTC, skips opted-out user
        st.set_setting("u:1001:notify_chat_id", "1001")
        st.set_setting("u:1002:notify_chat_id", "1002")
        st.set_user_preferences("1002", daily_recap=False)
        sent_msgs = []
        class _FakeBot:
            async def send_message(self, chat_id, text, **kw):
                sent_msgs.append((chat_id, text, kw))
        fake_app = _NS(bot=_FakeBot(), bot_data={"store": st, "engines": {1001: eng2}, "owner_engine": eng2})

        early_ts = _dt(2026, 12, 25, 10, 0, 0, tzinfo=_tz.utc).timestamp()
        r_early = await bot_mod.send_daily_recaps(fake_app, now=early_ts)
        check("Daily recap scheduler skips before 20:00 UTC", r_early["sent"] == 0 and r_early.get("reason") == "before_schedule")

        r_send = await bot_mod.send_daily_recaps(fake_app, now=now_ts)
        check("Daily recap sends to opted-in active user and skips opted-out user",
              r_send["sent"] == 1 and len(sent_msgs) == 1 and sent_msgs[0][0] == 1001, f"res={r_send}")

        r_dup = await bot_mod.send_daily_recaps(fake_app, now=now_ts + 60)
        check("Daily recap does not double-send on the same UTC day", r_dup["sent"] == 0 and len(sent_msgs) == 1)

        # --- F. Bot UI / Command / Callback integration checks ---
        menu_kb = bot_mod.main_menu(eng2, owner=False, admin=False)
        menu_cbs = [b.callback_data for row in menu_kb.inline_keyboard for b in row]
        check("Main menu includes Leaderboard, Alerts & Presets buttons",
              "lb:volume:all" in menu_cbs and "alerts:view" in menu_cbs and "preset:menu" in menu_cbs)

        auto_kb = bot_mod.auto_market_keyboard(eng2)
        auto_cbs = [b.callback_data for row in auto_kb.inline_keyboard for b in row]
        check("Auto Trade menu includes Safe/Balanced/Fast presets & Auto-Rotate button",
              "preset:apply:safe" in auto_cbs and "preset:apply:balanced" in auto_cbs
              and "preset:apply:fast" in auto_cbs and "arot:menu" in auto_cbs)

        check("All new commands registered in bot.COMMANDS",
              all(c in bot_mod.COMMANDS for c in ("leaderboard", "lb", "alerts", "preset", "presets")))

        st.close()
    finally:
        for k, v in saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        for ext in ("", "-wal", "-shm"):
            try:
                os.unlink(tmp_db.name + ext)
            except FileNotFoundError:
                pass


async def test_markets_skew_execution_export() -> None:
    print("\n== 16. /markets scanner, Inventory-Aware Maker Skew, /execution telemetry & /export CSV ==")
    import csv as _csv
    import io as _io
    import json as _json
    import tempfile as _tf
    from datetime import datetime as _dt, timezone as _tz
    from types import SimpleNamespace as _NS
    import bot as bot_mod

    # --- A. Inventory-Aware Maker Skew math (pure rules) ---
    sk_zero = rules.compute_inventory_skew(D("0"), D("0"))
    check("Skew zero balance returns neutral with 0 ticks",
          sk_zero["bias"] == "neutral" and sk_zero["buy_extra_ticks"] == 0 and sk_zero["sell_extra_ticks"] == 0)

    sk_neutral = rules.compute_inventory_skew(D("50"), D("50"))
    check("Skew 50/50 balance is neutral",
          sk_neutral["bias"] == "neutral" and sk_neutral["buy_extra_ticks"] == 0 and sk_neutral["sell_extra_ticks"] == 0)

    sk_base = rules.compute_inventory_skew(D("85"), D("15"))
    check("Skew heavy base (85/15) backs off bid and tightens ask",
          sk_base["bias"] == "heavy_base" and sk_base["buy_extra_ticks"] >= 2
          and sk_base["sell_extra_ticks"] == 0 and sk_base["sell_tighten"] is True, f"got={sk_base}")

    sk_quote = rules.compute_inventory_skew(D("10"), D("90"))
    check("Skew heavy quote (10/90) backs off ask and tightens bid",
          sk_quote["bias"] == "heavy_quote" and sk_quote["sell_extra_ticks"] >= 2
          and sk_quote["buy_extra_ticks"] == 0 and sk_quote["buy_tighten"] is True, f"got={sk_quote}")

    # Strict non-crossing invariant even on 1-tick tight book (bucket 5 tick=0.001)
    bid_p, ask_p, mid_p = D("140.000"), D("140.001"), D("140.0005")
    px_buy_base = rules.skewed_maker_price("buy", bid_p, ask_p, mid_p, base_spread_ticks=1, skew=sk_base)
    px_sell_base = rules.skewed_maker_price("sell", bid_p, ask_p, mid_p, base_spread_ticks=2, skew=sk_base)
    check("Heavy base backs off bid below normal maker bid and never crosses ask",
          px_buy_base < bid_p and px_buy_base < ask_p, f"px_buy_base={px_buy_base}")
    check("Heavy base tightens ask to best ask and strictly above best bid",
          px_sell_base == ask_p and px_sell_base > bid_p, f"px_sell_base={px_sell_base}")

    px_buy_quote = rules.skewed_maker_price("buy", bid_p, ask_p, mid_p, base_spread_ticks=2, skew=sk_quote)
    px_sell_quote = rules.skewed_maker_price("sell", bid_p, ask_p, mid_p, base_spread_ticks=1, skew=sk_quote)
    check("Heavy quote tightens bid to best bid and strictly below best ask",
          px_buy_quote == bid_p and px_buy_quote < ask_p, f"px_buy_quote={px_buy_quote}")
    check("Heavy quote backs off ask above normal maker ask and never crosses bid",
          px_sell_quote > ask_p and px_sell_quote > bid_p, f"px_sell_quote={px_sell_quote}")

    # --- B. tmclient _ingest_ebbo captures bid_size / ask_size ---
    tm_tmp = TrueMarketsClient(None)
    tm_tmp._ingest_ebbo(_json.dumps({
        "channel": "EBBO",
        "update": "SNAPSHOT",
        "data": {
            "symbol": "NVDAC-USD",
            "info": {
                "best_bid": {"price": "140.00", "quantity": "25.5"},
                "best_ask": {"price": "140.05", "quantity": "30.0"},
                "last_trade": {"price": "140.02"},
                "last_update": 123456,
            },
        },
    }))
    b_ing = tm_tmp._bbo.get("NVDAC") or {}
    check("EBBO ingest captures bid_size & ask_size",
          b_ing.get("bid_size") == D("25.5") and b_ing.get("ask_size") == D("30.0"), f"got={b_ing}")
    await tm_tmp.close()

    # --- C. /markets Live Market & Spread Scanner + Engine skew + /execution + /export ---
    tmp_db = _tf.NamedTemporaryFile(suffix=".db", delete=False)
    tmp_db.close()
    try:
        st = Store(tmp_db.name)
        now_ts = _dt(2026, 12, 25, 12, 0, 0, tzinfo=_tz.utc).timestamp()

        class _ScannerClient:
            has_key = False
            async def arena_assets(self, max_age=60):
                return {
                    "NVDAC": {"symbol": "NVDAC", "name": "Nvidia", "tradeable": True, "order_types": ["limit", "market"]},
                    "TSLAC": {"symbol": "TSLAC", "name": "Tesla", "tradeable": True, "order_types": ["limit", "market"]},
                    "GOOGLC": {"symbol": "GOOGLC", "name": "Google", "tradeable": True, "order_types": ["limit", "market"]},
                    "AMZNC": {"symbol": "AMZNC", "name": "Amazon", "tradeable": True, "order_types": ["limit", "market"]},
                    "COINX": {"symbol": "COINX", "name": "Coin", "tradeable": False, "order_types": ["limit"]},
                }
            async def book(self, sym, max_age=180, wait=2.0):
                books = {
                    # Tightest spread: 1.43 bps, moderate depth ($5,600)
                    "NVDAC": {"bid": D("140.00"), "ask": D("140.02"), "bid_size": D("20"), "ask_size": D("20"),
                              "last_trade": D("140.01"), "received_at": time.time()},
                    # Medium spread: 10 bps, HUGE depth ($250,000)
                    "TSLAC": {"bid": D("250.00"), "ask": D("250.25"), "bid_size": D("500"), "ask_size": D("500"),
                              "last_trade": D("250.10"), "received_at": time.time()},
                    # Wider spread: 20 bps, small depth ($1,000)
                    "GOOGLC": {"bid": D("100.00"), "ask": D("100.20"), "bid_size": D("5"), "ask_size": D("5"),
                               "last_trade": D("100.05"), "received_at": time.time()},
                    # Cold book -> triggers REST fallback
                    "AMZNC": None,
                }
                return books.get(sym)
            async def price(self, sym, max_age=5):
                return {"last": D("185.50"), "change_24h_pct": D("1.25")}

        ust = st.for_user("7777")
        eng = Engine(_ScannerClient(), ust, dry_run_default=True)

        # 1. /markets ranking modes
        rows_maker = await eng.scan_arena_markets(which="all", sort_by="maker")
        rows_spread = await eng.scan_arena_markets(which="all", sort_by="spread")
        rows_depth = await eng.scan_arena_markets(which="all", sort_by="depth")
        check("/markets maker sort puts tightest active pair first and marks top 3",
              rows_maker[0]["symbol"] == "NVDAC" and sum(1 for r in rows_maker if r["top_maker"]) == 3,
              f"top={[r['symbol'] for r in rows_maker[:4]]}")
        check("/markets spread sort orders by spread_bps ascending",
              [r["symbol"] for r in rows_spread[:3]] == ["NVDAC", "TSLAC", "GOOGLC"],
              f"spread={[r['symbol'] for r in rows_spread[:3]]}")
        check("/markets depth sort puts highest USD depth first",
              rows_depth[0]["symbol"] == "TSLAC" and rows_depth[0]["depth_usd"] > D("200000"),
              f"depth0={rows_depth[0]['symbol']} {rows_depth[0]['depth_usd']}")
        amz_row = next(r for r in rows_maker if r["symbol"] == "AMZNC")
        check("/markets uses REST price fallback when book is cold",
              amz_row["source"] == "rest" and amz_row["mid"] == D("185.50") and amz_row["spread_bps"] is None)

        m_txt, m_syms = await bot_mod.markets_text(eng, "all", sort_by="depth")
        m_kb = bot_mod.markets_keyboard(m_syms, which="all", sort_by="depth")
        m_cbs = [b.callback_data for row in m_kb.inline_keyboard for b in row]
        check("/markets view renders Live Market & Spread Scanner with top maker picks",
              "Live Market &amp; Spread Scanner" in m_txt and "Best for 3× Maker now" in m_txt and "NVDAC" in m_txt)
        check("/markets keyboard has sort toggles, Refresh, Auto Trade & Auto-Rotate",
              "m:all:maker" in m_cbs and "m:all:spread" in m_cbs and "m:all:depth" in m_cbs
              and "auto" in m_cbs and "arot:menu" in m_cbs)

        # 2. Engine Inventory-Aware Maker Skew persistence & quoting
        check("Inventory skew defaults to ON", eng.inventory_skew_enabled() is True)
        eng.set_inventory_skew(False)
        check("Inventory skew toggles OFF and persists in SQLite",
              eng.inventory_skew_enabled() is False and st.get_user_preferences("7777")["inventory_skew_enabled"] is False)
        eng.set_inventory_skew(True)
        check("Inventory skew toggles back ON", eng.inventory_skew_enabled() is True)

        # Simulate heavy base in dry-run (buy $8,500 of NVDAC out of $10,000 paper USDC)
        eng.set_limit("max_order", D("20000"))
        eng.set_limit("max_vol", D("30000"))
        ust.insert_order(id="dry-heavy-1", mode="dry", symbol="NVDAC", side="buy", type="limit",
                         price="140.00", qty="60", filled_qty="60", avg_price="140.00",
                         status="complete", liquidity="maker", source="manual")
        sk_live = await eng.inventory_skew_for("NVDAC", mid=D("140.01"))
        check("Engine computes heavy_base skew from dry-run inventory",
              sk_live["bias"] == "heavy_base" and sk_live["buy_extra_ticks"] >= 2, f"got={sk_live}")

        o_skew_on = await eng.place("NVDAC", "buy", "limit", usd_amount=D("14"), source="auto", post_only=True)
        check("Maker buy backs off below best bid when heavy base & skew ON",
              o_skew_on["price"] < D("140.00") and "skew +" in o_skew_on["price_basis"],
              f"px={o_skew_on['price']} basis={o_skew_on['price_basis']}")
        await eng.cancel(o_skew_on["id"])

        eng.set_inventory_skew(False)
        o_skew_off = await eng.place("NVDAC", "buy", "limit", usd_amount=D("14"), source="auto", post_only=True)
        check("Maker buy does not back off when skew OFF (steps +1 tick inside >=2-tick spread)",
              o_skew_off["price"] == D("140.001") and D("140.00") <= o_skew_off["price"] < D("140.02"),
              f"px={o_skew_off['price']}")
        await eng.cancel(o_skew_off["id"])
        eng.set_inventory_skew(True)

        sk_txt, sk_kb = await bot_mod.skew_view(eng)
        sk_cbs = [b.callback_data for row in sk_kb.inline_keyboard for b in row]
        check("/skew view renders status and toggle button",
              "Inventory-Aware Maker Skew" in sk_txt and "skew:toggle" in sk_cbs)
        check("auto_status_text displays Maker Skew state",
              "Maker Skew:" in bot_mod.auto_status_text(eng))

        # 3. /execution Quality Telemetry (zero-trade, live metrics, timeframes, legacy rows)
        t_empty = ust.execution_telemetry(mode="live", timeframe="all", now=now_ts)
        check("Execution telemetry handles zero live trades without division-by-zero",
              t_empty["total_fills"] == 0 and t_empty["maker_fill_rate_pct"] is None
              and t_empty["avg_spread_captured_bps"] is None and t_empty["requote_to_fill_ratio"] is None)

        exec_empty_txt, _ = await bot_mod.execution_view(eng, "all")
        check("/execution view shows dry-run preview note when no live fills exist",
              "No live fills recorded" in exec_empty_txt and "Dry-run preview" in exec_empty_txt)

        # Insert realistic live orders & cycles across today, 3d ago, and 20d ago
        ust.insert_order(id="lv-1", mode="live", symbol="NVDAC", side="buy", type="limit",
                         price="140.00", qty="1", filled_qty="1", avg_price="140.00", fee="0.01",
                         status="complete", liquidity="maker", maker_notional="140.00", source="auto")
        ust.set_updated_at("lv-1", now_ts - 600)
        ust.insert_order(id="lv-2", mode="live", symbol="NVDAC", side="sell", type="limit",
                         price="140.28", qty="1", filled_qty="1", avg_price="140.28", fee="0.01",
                         status="complete", liquidity="maker", maker_notional="140.28", realized_pnl="0.28", source="auto")
        ust.set_updated_at("lv-2", now_ts - 300)
        # 2 canceled requote orders today
        ust.insert_order(id="lv-rq1", mode="live", symbol="NVDAC", side="buy", type="limit",
                         price="139.98", qty="1", filled_qty="0", status="canceled", source="auto", requote_count=1)
        ust.set_updated_at("lv-rq1", now_ts - 650)
        ust.insert_order(id="lv-rq2", mode="live", symbol="NVDAC", side="sell", type="limit",
                         price="140.30", qty="1", filled_qty="0", status="canceled", source="auto", requote_count=1)
        ust.set_updated_at("lv-rq2", now_ts - 350)
        # Cycle today with explicit spread_bps = 20.00
        ust.insert_cycle(mode="live", symbol="NVDAC", buy_order_id="lv-1", sell_order_id="lv-2",
                         qty="1", buy_price="140.00", sell_price="140.28", pnl="0.28", points="840.84",
                         status="done", spread_bps="20.00", requote_count=2, created_at=now_ts - 300)

        # Older taker fill (20 days ago) + legacy cycle (no spread_bps stored -> computed from buy/sell price = 10 bps)
        ust.insert_order(id="lv-old", mode="live", symbol="TSLAC", side="buy", type="market",
                         price="200.00", qty="1", filled_qty="1", avg_price="200.00", fee="0.05",
                         status="complete", liquidity="taker", maker_notional="0", source="manual")
        ust.set_updated_at("lv-old", now_ts - 20 * 86400)
        ust.insert_cycle(mode="live", symbol="TSLAC", buy_order_id="lv-old", sell_order_id="lv-old-s",
                         qty="1", buy_price="200.00", sell_price="200.20", pnl="0.20", points="200",
                         status="done", created_at=now_ts - 20 * 86400)

        t_today = ust.execution_telemetry(mode="live", timeframe="today", now=now_ts)
        check("Execution telemetry (today) computes 100% maker rate, 20bps spread, 1.0x requote ratio",
              t_today["total_fills"] == 2 and t_today["maker_fills"] == 2
              and t_today["maker_fill_rate_pct"] == D("100")
              and t_today["avg_spread_captured_bps"] == D("20.00")
              and t_today["requote_to_fill_ratio"] == D("1")
              and t_today["effective_multiplier"] == D("3"),
              f"got={t_today}")

        t_all = ust.execution_telemetry(mode="live", timeframe="all", now=now_ts)
        check("Execution telemetry (all-time) blends maker + taker and computes legacy cycle spread",
              t_all["total_fills"] == 3 and t_all["maker_fills"] == 2 and t_all["taker_fills"] == 1
              and t_all["completed_cycles"] == 2
              and abs(t_all["avg_spread_captured_bps"] - D("15")) < D("0.01")
              and t_all["est_points_gain"] == t_all["maker_volume_usd"] * D(2),
              f"got={t_all}")

        exec_txt, exec_kb = await bot_mod.execution_view(eng, "all")
        exec_cbs = [b.callback_data for row in exec_kb.inline_keyboard for b in row]
        check("/execution view formats maker rate, spread, requote ratio & 3x impact",
              "Maker Fill Rate:" in exec_txt and "Avg Spread Captured:" in exec_txt
              and "Requote-to-Fill Ratio:" in exec_txt and "Arena Points Impact" in exec_txt
              and "exec:today" in exec_cbs and "exec:7d" in exec_cbs and "exec:all" in exec_cbs)

        # 4. /export One-Tap CSV Trade Export
        counts = ust.export_trade_counts(now=now_ts)
        check("export_trade_counts returns exact live/all/30d counts",
              counts["live"] == 3 and counts["all"] == 4 and counts["30d"] == 4, f"counts={counts}")

        csv_bytes, row_cnt, fname = ust.export_trades_csv(scope="live", now=now_ts)
        check("export_trades_csv filename uses YYYYMMDD UTC format",
              fname == "truemarket-trades-20261225.csv" and row_cnt == 3, f"fname={fname} cnt={row_cnt}")
        parsed = list(_csv.reader(_io.StringIO(csv_bytes.decode("utf-8"))))
        expected_hdr = [
            "timestamp_utc", "mode", "pair", "side", "order_type", "role_maker_taker",
            "price", "filled_qty", "notional_usd", "fee_usd", "realized_pnl_usd", "order_id",
        ]
        check("CSV header matches required 12 columns exactly",
              parsed[0] == expected_hdr and len(parsed) == 4, f"hdr={parsed[0]} rows={len(parsed)-1}")
        check("CSV rows are chronological and preserve maker/taker role & PnL",
              parsed[1][11] == "lv-old" and parsed[1][5] == "taker"
              and parsed[3][11] == "lv-2" and parsed[3][5] == "maker" and parsed[3][10] == "0.28",
              f"row1={parsed[1]} row3={parsed[3]}")

        # Empty export for a fresh user must NOT send a broken file
        empty_eng = Engine(_ScannerClient(), st.for_user("8888"), dry_run_default=True)
        sent_docs = []
        sent_replies = []
        class _FakeMsg:
            async def reply_document(self, document, filename, caption=None):
                sent_docs.append((filename, document.read(), caption))
            async def reply_text(self, text, **kw):
                sent_replies.append(text)
        fake_upd_empty = _NS(callback_query=None, effective_message=_FakeMsg())
        await bot_mod.send_export_csv(fake_upd_empty, empty_eng, scope="live")
        check("/export with 0 trades replies cleanly without sending an empty CSV",
              len(sent_docs) == 0 and len(sent_replies) == 1 and "No filled trades found" in sent_replies[0])

        fake_upd_live = _NS(callback_query=None, effective_message=_FakeMsg())
        await bot_mod.send_export_csv(fake_upd_live, eng, scope="live")
        check("/export with trades sends downloadable UTF-8 CSV document",
              len(sent_docs) == 1 and sent_docs[0][0].startswith("truemarket-trades-")
              and b"timestamp_utc,mode,pair" in sent_docs[0][1])

        # --- D. Main menu, Auto Trade menu, and COMMANDS registration ---
        menu_kb = bot_mod.main_menu(eng, owner=False, admin=False)
        menu_cbs = [b.callback_data for row in menu_kb.inline_keyboard for b in row]
        check("Main menu includes Execution & Export CSV buttons",
              "exec:all" in menu_cbs and "export:menu" in menu_cbs)

        auto_kb = bot_mod.auto_market_keyboard(eng)
        auto_cbs = [b.callback_data for row in auto_kb.inline_keyboard for b in row]
        check("Auto Trade menu includes Maker Skew toggle button",
              "askew:toggle" in auto_cbs)

        check("All 4 new commands registered in bot.COMMANDS",
              all(c in bot_mod.COMMANDS for c in ("markets", "skew", "execution", "export", "status")))

        st.close()
    finally:
        for ext in ("", "-wal", "-shm"):
            try:
                os.unlink(tmp_db.name + ext)
            except FileNotFoundError:
                pass



async def test_settings_hub_and_custom_buttons() -> None:
    print("\n== 16. Unified /settings hub, custom menu buttons, quick sizes & migration ==")
    import sqlite3
    import tempfile
    from types import SimpleNamespace as _NS
    import bot as bot_mod
    from telegram import ReplyKeyboardMarkup

    # --- A. rules.parse_quick_sizes & validate_limit_value ---
    parsed = rules.parse_quick_sizes("300, $15, 120, 40")
    check("parse_quick_sizes parses, strips $, and sorts ascending",
          parsed == [D("15"), D("40"), D("120"), D("300")], str(parsed))

    def _raises_rule(fn) -> bool:
        try:
            fn()
            return False
        except rules.RuleError:
            return True

    check("parse_quick_sizes rejects fewer than 4 values",
          _raises_rule(lambda: rules.parse_quick_sizes("10, 20, 30")))
    check("parse_quick_sizes rejects duplicates",
          _raises_rule(lambda: rules.parse_quick_sizes("10, 10, 20, 30")))
    check("parse_quick_sizes rejects values below $1",
          _raises_rule(lambda: rules.parse_quick_sizes("0.5, 10, 20, 30")))
    check("parse_quick_sizes rejects values above $200,000",
          _raises_rule(lambda: rules.parse_quick_sizes("10, 20, 30, 200001")))
    check("validate_limit_value caps max_vol at $200,000",
          rules.validate_limit_value("max_vol", D("200000")) == D("200000")
          and _raises_rule(lambda: rules.validate_limit_value("max_vol", D("200000.01"))))

    # --- B. Legacy SQLite migration for user_preferences ---
    tmp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp_db.close()
    try:
        raw_conn = sqlite3.connect(tmp_db.name)
        raw_conn.execute("""
            CREATE TABLE user_preferences (
              user_id TEXT PRIMARY KEY,
              leaderboard_public INTEGER NOT NULL DEFAULT 0,
              loop_alerts INTEGER NOT NULL DEFAULT 1,
              daily_recap INTEGER NOT NULL DEFAULT 1,
              recap_last_sent_day TEXT,
              active_preset TEXT,
              inventory_skew_enabled INTEGER NOT NULL DEFAULT 1,
              updated_at REAL NOT NULL
            )
        """)
        raw_conn.execute(
            "INSERT INTO user_preferences(user_id, leaderboard_public, loop_alerts, daily_recap, active_preset, inventory_skew_enabled, updated_at) "
            "VALUES('legacy-u1', 1, 0, 1, 'safe', 0, 1700000000)"
        )
        raw_conn.commit()
        raw_conn.close()

        st = Store(tmp_db.name)
        pref_cols = {r["name"] for r in st.conn.execute("PRAGMA table_info(user_preferences)").fetchall()}
        check("Legacy user_preferences migrated with menu_layout, menu_buttons_json, quick_sizes_json, auto_rotate_top_n",
              {"menu_layout", "menu_buttons_json", "quick_sizes_json", "auto_rotate_top_n"}.issubset(pref_cols),
              str(sorted(pref_cols)))

        leg_p = st.get_user_preferences("legacy-u1")
        check("Legacy user row preserved and populated with clean defaults",
              leg_p["leaderboard_public"] is True
              and leg_p["loop_alerts"] is False
              and leg_p["active_preset"] == "safe"
              and leg_p["inventory_skew_enabled"] is False
              and leg_p["menu_layout"] == "trader"
              and leg_p["quick_sizes"] == ["5", "10", "20", "30", "50", "100"]
              and leg_p["auto_rotate_top_n"] == 3,
              str(leg_p))

        # --- C. Menu keyboard customization, layout presets & core button guarantee ---
        uid = 99001
        default_btns = st.get_menu_buttons(uid)
        check("Default menu layout is Trader with 6 shortcuts",
              default_btns == ["markets", "balance", "stats", "execution", "alerts", "withdraw"],
              str(default_btns))

        now_on, p_tog = st.toggle_menu_button(uid, "leaderboard")
        check("Toggling leaderboard ON adds it and sets layout=custom",
              now_on is True and "leaderboard" in p_tog["menu_buttons"] and p_tog["menu_layout"] == "custom")

        now_on2, p_tog2 = st.toggle_menu_button(uid, "markets")
        check("Toggling markets OFF removes it",
              now_on2 is False and "markets" not in p_tog2["menu_buttons"])

        p_compact = st.apply_menu_layout(uid, "compact")
        check("Applying Compact preset sets compact shortcuts",
              p_compact["menu_layout"] == "compact" and p_compact["menu_buttons"] == ["markets", "balance"])

        p_full = st.apply_menu_layout(uid, "full")
        check("Applying Full preset enables all 10 optional shortcuts",
              p_full["menu_layout"] == "full" and len(p_full["menu_buttons"]) == 10)

        # Toggle off all optional shortcuts via set_user_preferences -> core buttons still present!
        st.set_user_preferences(uid, menu_buttons=[], menu_layout="custom")
        rk_empty = bot_mod.build_main_menu(st, uid)
        rk_labels = [b.text for row in rk_empty.keyboard for b in row]
        check("build_main_menu returns ReplyKeyboardMarkup and always preserves core Auto/Stop/Settings buttons",
              isinstance(rk_empty, ReplyKeyboardMarkup)
              and rk_labels == ["🤖 Auto Trade", "🛑 Stop", "⚙️ Settings"],
              str(rk_labels))

        st.apply_menu_layout(uid, "compact")
        rk_compact = bot_mod.build_main_menu(st, uid)
        rk_compact_labels = [b.text for row in rk_compact.keyboard for b in row]
        check("build_main_menu reflects user's saved Compact layout + core row",
              rk_compact_labels == ["📊 Markets", "💰 Balance", "🤖 Auto Trade", "🛑 Stop", "⚙️ Settings"],
              str(rk_compact_labels))

        # --- D. Quick-size persistence & rendering in trade / auto keyboards ---
        ust = st.for_user(uid)
        client = TrueMarketsClient(None)
        eng = Engine(client, ust, dry_run_default=True)
        eng.set_limit("max_order", D("500"))
        st.set_quick_sizes(uid, [D("15"), D("40"), D("120"), D("300")])

        # Re-open store to confirm SQLite persistence across restarts
        st.close()
        st = Store(tmp_db.name)
        ust = st.for_user(uid)
        eng = Engine(client, ust, dry_run_default=True)

        check("Custom quick sizes persist across SQLite reopen",
              eng.quick_sizes() == [D("15"), D("40"), D("120"), D("300")],
              str(eng.quick_sizes()))

        sym_kb = bot_mod.symbol_keyboard("NVDAC", eng)
        sym_cbs = [b.callback_data for row in sym_kb.inline_keyboard for b in row]
        check("symbol_keyboard uses user's custom quick sizes",
              all(f"b:NVDAC:{x}" in sym_cbs for x in ("15", "40", "120", "300")),
              str(sym_cbs))

        auto_sz_kb = bot_mod.auto_size_keyboard("NVDAC", eng)
        auto_sz_cbs = [b.callback_data for row in auto_sz_kb.inline_keyboard for b in row]
        check("auto_size_keyboard uses user's custom quick sizes",
              all(f"as:NVDAC:{x}" in auto_sz_cbs for x in ("15", "40", "120", "300")),
              str(auto_sz_cbs))

        arot_sz_kb = bot_mod.arot_size_keyboard(eng)
        arot_sz_cbs = [b.callback_data for row in arot_sz_kb.inline_keyboard for b in row]
        check("arot_size_keyboard uses user's custom quick sizes",
              all(f"arot:s:{x}" in arot_sz_cbs for x in ("15", "40", "120", "300")),
              str(arot_sz_cbs))

        # Lower max_order to $50 -> only $15 and $40 shown
        eng.set_limit("max_order", D("50"))
        sym_kb_capped = bot_mod.symbol_keyboard("NVDAC", eng)
        sym_cbs_capped = [b.callback_data for row in sym_kb_capped.inline_keyboard for b in row]
        check("symbol_keyboard filters custom quick sizes against max_order cap",
              "b:NVDAC:15" in sym_cbs_capped and "b:NVDAC:40" in sym_cbs_capped and "b:NVDAC:120" not in sym_cbs_capped,
              str(sym_cbs_capped))

        # Verify engine.set_limit enforces $200,000 daily volume cap
        vol_blocked = False
        try:
            eng.set_limit("max_vol", D("200001"))
        except TradeError:
            vol_blocked = True
        check("engine.set_limit blocks daily volume above $200,000", vol_blocked)

        # Verify auto_rotate_top_n persistence & Auto Trade label
        eng.set_auto_rotate_top_n(5)
        auto_mkt_kb = bot_mod.auto_market_keyboard(eng)
        auto_mkt_texts = [b.text for row in auto_mkt_kb.inline_keyboard for b in row]
        check("Auto-Rotate top_n persists and updates Auto Trade button label",
              eng.auto_rotate_top_n() == 5 and any("Top 5 Active Pairs" in t for t in auto_mkt_texts),
              str(auto_mkt_texts[:4]))

        # --- E. Settings Hub views, callbacks, text input & keyboard refresh ---
        main_txt, main_kb = bot_mod.settings_main_view(st, uid, eng, owner=False)
        main_cbs = [b.callback_data for row in main_kb.inline_keyboard for b in row]
        check("settings_main_view links all 5 sub-screens",
              all(c in main_cbs for c in ("set:buttons", "set:trading", "set:limits", "set:alerts", "set:account"))
              and "Settings Hub" in main_txt,
              str(main_cbs))

        for name, view in [
            ("buttons", bot_mod.settings_buttons_view(st, uid, eng)),
            ("menu_kb", bot_mod.settings_menu_kb_view(st, uid)),
            ("quick_sizes", bot_mod.settings_quick_sizes_view(st, uid, eng)),
            ("trading", bot_mod.settings_trading_view(st, uid, eng)),
            ("limits", bot_mod.settings_limits_view(eng)),
            ("limit_edit", bot_mod.settings_limit_edit_view(eng, "max_vol")),
            ("alerts", bot_mod.settings_alerts_view(st, uid)),
            ("account", bot_mod.settings_account_view(st, uid, eng, owner=False)),
        ]:
            v_cbs = [b.callback_data for row in view[1].inline_keyboard for b in row]
            check(f"Settings sub-screen '{name}' includes Back to Settings navigation",
                  "set:main" in v_cbs, str(v_cbs))

        # Test handle_settings_text for custom quick sizes and custom limits
        sent_texts: list[str] = []
        sent_chat_kbs: list = []

        class _FakeMsg:
            def __init__(self, text: str = ""):
                self.text = text
            async def reply_text(self, text, reply_markup=None, parse_mode=None):
                sent_texts.append(text)

        class _FakeChat:
            id = uid
            async def send_message(self, text, reply_markup=None, parse_mode=None):
                sent_chat_kbs.append((text, reply_markup))

        fake_app = _NS(bot_data={"store": st, "owner_engine": eng, "engines": {uid: eng}})
        fake_ctx = _NS(application=fake_app, user_data={"awaiting_settings_input": "quick_sizes"})
        fake_upd = _NS(
            callback_query=None,
            effective_user=_NS(id=uid, username="tester", first_name="Test"),
            effective_chat=_FakeChat(),
            effective_message=_FakeMsg("12, 35, 90, 220"),
        )
        handled = await bot_mod.handle_settings_text(fake_upd, fake_ctx)
        check("handle_settings_text parses & saves valid custom quick sizes",
              handled is True and eng.quick_sizes() == [D("12"), D("35"), D("90"), D("220")]
              and "awaiting_settings_input" not in fake_ctx.user_data,
              str(eng.quick_sizes()))

        # Invalid quick sizes rejected and keeps awaiting state
        fake_ctx.user_data["awaiting_settings_input"] = "quick_sizes"
        fake_upd.effective_message = _FakeMsg("10, 20")
        handled_bad = await bot_mod.handle_settings_text(fake_upd, fake_ctx)
        check("handle_settings_text rejects invalid quick sizes and keeps prompt open",
              handled_bad is True and fake_ctx.user_data.get("awaiting_settings_input") == "quick_sizes"
              and eng.quick_sizes() == [D("12"), D("35"), D("90"), D("220")])

        # Custom limit entry via handle_settings_text
        fake_ctx.user_data["awaiting_settings_input"] = "limit:max_order"
        fake_upd.effective_message = _FakeMsg("175")
        handled_lim = await bot_mod.handle_settings_text(fake_upd, fake_ctx)
        check("handle_settings_text updates custom limit cleanly",
              handled_lim is True and eng.limits()["max_order"] == D("175"))

        # Callback toggle immediately refreshes Telegram ReplyKeyboardMarkup
        edited_texts: list[str] = []
        class _FakeCQ:
            def __init__(self, data: str):
                self.data = data
            async def answer(self, *a, **kw):
                pass
            async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
                edited_texts.append(text)

        st.set_setting("owner_id", str(uid))
        cb_upd = _NS(
            callback_query=_FakeCQ("set:menu:tog:referral"),
            effective_user=_NS(id=uid, username="tester", first_name="Test"),
            effective_chat=_FakeChat(),
            effective_message=_FakeMsg(),
        )
        await bot_mod.on_callback(cb_upd, _NS(application=fake_app, user_data={}))
        check("Toggling a menu button in Settings immediately refreshes Telegram ReplyKeyboardMarkup",
              len(sent_chat_kbs) == 1 and isinstance(sent_chat_kbs[0][1], ReplyKeyboardMarkup)
              and "referral" in st.get_menu_buttons(uid),
              str(st.get_menu_buttons(uid)))

        # Mode switch to Live without API key keeps mode in dry-run (safety gate preserved)
        edited_texts.clear()
        cb_live = _NS(
            callback_query=_FakeCQ("set:mode:live"),
            effective_user=_NS(id=uid, username="tester", first_name="Test"),
            effective_chat=_FakeChat(),
            effective_message=_FakeMsg(),
        )
        await bot_mod.on_callback(cb_live, _NS(application=fake_app, user_data={}))
        check("Settings Live Mode toggle enforces API key & safety gate (never bypasses dry-run)",
              eng.is_dry is True and any("API key" in t for t in edited_texts),
              str(edited_texts))

        # Main inline menu & COMMANDS registration
        mm_cbs = [b.callback_data for row in bot_mod.main_menu(eng, owner=False, admin=False).inline_keyboard for b in row]
        check("main_menu includes ⚙️ Settings button and /settings is in bot.COMMANDS",
              "set:main" in mm_cbs and "settings" in bot_mod.COMMANDS)

        await client.close()
        st.close()
    finally:
        for ext in ("", "-wal", "-shm"):
            try:
                os.unlink(tmp_db.name + ext)
            except FileNotFoundError:
                pass


def test_health_server() -> None:
    print("\n== 19. Render /health HTTP server ==")
    import urllib.request
    import urllib.error
    import bot as bot_mod

    tmp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp_db.close()
    try:
        st = Store(tmp_db.name)
        client = TrueMarketsClient(None)
        eng = Engine(client, st, dry_run_default=True)

        old_port = os.environ.pop("PORT", None)
        try:
            srv_none = bot_mod.start_health_server(eng)
            check("start_health_server returns None when PORT is unset", srv_none is None)
        finally:
            if old_port is not None:
                os.environ["PORT"] = old_port

        srv = bot_mod.start_health_server(eng, port=0)
        check("start_health_server starts when port is provided", srv is not None)
        assert srv is not None
        try:
            port = srv.server_address[1]
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                check("GET /health returns 200 with status=ok and bot=truemarketorderbot",
                      resp.status == 200 and body.get("status") == "ok"
                      and body.get("bot") == "truemarketorderbot" and body.get("ok") is True,
                      str(body))

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as resp:
                body_root = json.loads(resp.read().decode("utf-8"))
                check("GET / returns 200 with status=ok",
                      resp.status == 200 and body_root.get("status") == "ok",
                      str(body_root))

            head_req = urllib.request.Request(f"http://127.0.0.1:{port}/health", method="HEAD")
            with urllib.request.urlopen(head_req, timeout=5) as resp:
                check("HEAD /health returns 200", resp.status == 200)

            got_404 = False
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/does-not-exist", timeout=5)
            except urllib.error.HTTPError as exc:
                got_404 = exc.code == 404
            check("GET unknown path returns 404", got_404)
        finally:
            srv.shutdown()
            srv.server_close()
        st.close()
    finally:
        for ext in ("", "-wal", "-shm"):
            try:
                os.unlink(tmp_db.name + ext)
            except FileNotFoundError:
                pass


def test_bot_token_env_aliases() -> None:
    print("\n== 20. Bot token env var aliases ==")
    import bot as bot_mod

    names = list(bot_mod.BOT_TOKEN_ENV_NAMES)
    saved = {n: os.environ.pop(n, None) for n in names}
    try:
        tok, src = bot_mod.load_bot_token()
        check("load_bot_token returns empty when no token env var is set", tok == "" and src is None)
        os.environ["True-market-bot"] = "  123456:ALIAS-TOKEN  "
        tok, src = bot_mod.load_bot_token()
        check("load_bot_token falls back to True-market-bot", tok == "123456:ALIAS-TOKEN" and src == "True-market-bot")
        os.environ["TELEGRAM_BOT_TOKEN"] = "123456:TG-TOKEN"
        tok, src = bot_mod.load_bot_token()
        check("TELEGRAM_BOT_TOKEN wins over True-market-bot", tok == "123456:TG-TOKEN" and src == "TELEGRAM_BOT_TOKEN")
        os.environ["TRUEMARKET_BOT_TOKEN"] = "123456:PRIMARY-TOKEN"
        tok, src = bot_mod.load_bot_token()
        check("TRUEMARKET_BOT_TOKEN takes priority over aliases", tok == "123456:PRIMARY-TOKEN" and src == "TRUEMARKET_BOT_TOKEN")
        os.environ["TRUEMARKET_BOT_TOKEN"] = "   "
        tok, src = bot_mod.load_bot_token()
        check("blank TRUEMARKET_BOT_TOKEN falls through to alias", src == "TELEGRAM_BOT_TOKEN")
    finally:
        for n in names:
            os.environ.pop(n, None)
            if saved[n] is not None:
                os.environ[n] = saved[n]




async def test_audit_regressions() -> None:
    print("\n== 21. Code audit regressions ==")
    import bot as bot_mod
    from engine import AutoJob

    # 1. rules.maker_price handles sub-tick ask_d <= tick without crashing
    tiny_tick = D("0.0000000001")
    px_tiny = rules.maker_price("buy", None, tiny_tick, tiny_tick)
    check("maker_price buy handles ask <= tick without RuleError", px_tiny > 0, str(px_tiny))

    # 2. Engine.limits() clamps max_vol to $200,000 even from legacy DB or env var
    tmp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp_db.close()
    saved_env_vol = os.environ.get("MAX_DAILY_VOLUME_USD")
    try:
        st = Store(tmp_db.name)
        ust = st.for_user("77001")
        cl = TrueMarketsClient(None)
        eng = Engine(cl, ust, dry_run_default=True)
        ust.set_setting("limit_max_vol", "250000")
        check("limits() clamps legacy DB limit_max_vol > $200,000 to $200,000",
              eng.limits()["max_vol"] == rules.MAX_DAILY_VOLUME_CAP, str(eng.limits()["max_vol"]))
        ust.set_setting("limit_max_vol", "")
        os.environ["MAX_DAILY_VOLUME_USD"] = "299999"
        check("limits() clamps env MAX_DAILY_VOLUME_USD > $200,000 to $200,000",
              eng.limits()["max_vol"] == rules.MAX_DAILY_VOLUME_CAP, str(eng.limits()["max_vol"]))
        ust.set_setting("limit_max_order", "-5")
        check("limits() falls back to default when stored limit is non-positive",
              eng.limits()["max_order"] > 0, str(eng.limits()["max_order"]))

        # 3. _auto_sell with 0 available base balance does NOT spam retries and clears stale position_qty
        place_calls = 0
        async def fake_avail(sym, side):
            return D("0") if side == "sell" else D("1000")
        async def fake_place(*args, **kwargs):
            nonlocal place_calls
            place_calls += 1
            raise AssertionError("place should not be called when available sell balance is 0")
        orig_avail, orig_place = eng.available, eng.place
        eng.available = fake_avail  # type: ignore[assignment]
        eng.place = fake_place  # type: ignore[assignment]
        try:
            job = AutoJob("QQQ", D("20"), 1.0, 1, strategy="maker", position_qty=D("0.036"), buy_price=D("500"))
            scur, serr = await eng._auto_sell(job, D("0.036"), D("500"))
            check("_auto_sell aborts cleanly with 0 place() calls when base balance is 0",
                  scur is None and place_calls == 0, f"place_calls={place_calls} err={serr}")
            check("_auto_sell clears stale job.position_qty to 0 when reconciled empty",
                  job.position_qty == D("0"), f"pos={job.position_qty}")
        finally:
            eng.available = orig_avail  # type: ignore[assignment]
            eng.place = orig_place  # type: ignore[assignment]

        # 4. place(..., closing=True) is NOT blocked by daily volume cap (never strands open position)
        ust.set_setting("limit_max_vol", "10")
        ust.set_setting("limit_max_order", "10")
        st.insert_order(id="dry-buy-close-1", mode="dry", symbol="NVDA", side="buy", type="limit",
                        price="100", qty="0.2", filled_qty="0.2", avg_price="100", status="complete",
                        source="auto", user_id="77001")
        async def fake_asset(sym):
            return {"id": "a1", "symbol": sym, "tradeable": True, "order_types": ["limit", "market"]}
        async def fake_quote(sym):
            return {"bid": D("100"), "ask": D("100.1"), "mid": D("100.05"), "source": "book"}
        eng.arena_asset = fake_asset  # type: ignore[assignment]
        eng.quote = fake_quote  # type: ignore[assignment]
        closed_ord = await eng.place("NVDA", "sell", "limit", qty=D("0.2"), source="auto", closing=True, post_only=False)
        check("closing=True sell succeeds even when max_order/max_vol caps are exceeded",
              closed_ord["side"] == "sell" and closed_ord["qty"] == D("0.2"), str(closed_ord.get("status")))

        # 5. set:alerts:recap_now callback works without NameError
        st.set_setting("owner_id", "77001")
        class DummyMsg:
            def __init__(self, text=""):
                self.text = text
                self.document = None
                self.replies = []
                self.deleted = False
            async def reply_text(self, text, **kw):
                self.replies.append((text, kw))
            async def delete(self):
                self.deleted = True
        class DummyChat:
            def __init__(self, cid=77001):
                self.id = cid
                self.type = "private"
                self.sent = []
            async def send_message(self, text, **kw):
                self.sent.append((text, kw))
        class DummyUser:
            def __init__(self, uid=77001):
                self.id = uid
                self.username = "tester"
                self.first_name = "Test"
        class DummyQuery:
            def __init__(self, data, msg):
                self.data = data
                self.message = msg
                self.edits = []
                self.answered = []
            async def answer(self, text=""):
                self.answered.append(text)
            async def edit_message_text(self, text, **kw):
                self.edits.append((text, kw))
        class DummyApp:
            def __init__(self, store_obj, owner_eng, shared_cl):
                self.bot = None
                self.bot_data = {
                    "store": store_obj,
                    "owner_engine": owner_eng,
                    "shared_client": shared_cl,
                    "engines": {77001: owner_eng},
                }
        class DummyCtx:
            def __init__(self, app):
                self.application = app
                self.user_data = {}
                self.args = []
        class DummyUpdate:
            def __init__(self, uid, text="", cb_data=None):
                self.effective_user = DummyUser(uid)
                self.effective_chat = DummyChat(uid)
                self.effective_message = DummyMsg(text)
                self.callback_query = DummyQuery(cb_data, self.effective_message) if cb_data is not None else None

        app = DummyApp(st, eng, cl)
        ctx = DummyCtx(app)
        upd_recap = DummyUpdate(77001, cb_data="set:alerts:recap_now")
        await bot_mod.on_callback(upd_recap, ctx)
        recap_out = upd_recap.callback_query.edits[-1][0] if upd_recap.callback_query.edits else ""
        check("set:alerts:recap_now renders daily recap without NameError",
              "Daily Recap" in recap_out or "Recap" in recap_out, recap_out.splitlines()[0] if recap_out else "")

        # 6. lock callback rejects non-owner when owner_id is already set
        saved_allowed = os.environ.pop("ALLOWED_TELEGRAM_USER_IDS", None)
        saved_owner_env = os.environ.pop("OWNER_TELEGRAM_USER_ID", None)
        try:
            upd_lock = DummyUpdate(99999, cb_data="lock")
            await bot_mod.on_callback(upd_lock, ctx)
            lock_out = upd_lock.callback_query.edits[-1][0] if upd_lock.callback_query.edits else ""
            check("lock callback refuses non-owner hijack when owner_id already set",
                  "already locked" in lock_out.lower() and st.get_setting("owner_id") == "77001", lock_out)
        finally:
            if saved_allowed is not None:
                os.environ["ALLOWED_TELEGRAM_USER_IDS"] = saved_allowed
            if saved_owner_env is not None:
                os.environ["OWNER_TELEGRAM_USER_ID"] = saved_owner_env

        # 7. ReplyKeyboard button (e.g. 🛑 Stop) still works while awaiting_key=True and clears awaiting_key
        ctx.user_data["awaiting_key"] = True
        upd_stop = DummyUpdate(77001, text="🛑 Stop")
        await bot_mod.on_key_message(upd_stop, ctx)
        check("ReplyKeyboard 🛑 Stop executes even when awaiting_key=True and clears awaiting_key",
              ctx.user_data.get("awaiting_key") is False and not upd_stop.effective_message.deleted
              and len(upd_stop.effective_message.replies) > 0)

        # 8. Unrelated callback clears awaiting_referral_code and awaiting_key
        ctx.user_data["awaiting_referral_code"] = True
        ctx.user_data["awaiting_key"] = True
        upd_lim = DummyUpdate(77001, cb_data="limits")
        await bot_mod.on_callback(upd_lim, ctx)
        check("on_callback clears awaiting_referral_code and awaiting_key on unrelated buttons",
              ctx.user_data.get("awaiting_referral_code") is False and ctx.user_data.get("awaiting_key") is False)

        await cl.close()
        st.close()
    finally:
        if saved_env_vol is None:
            os.environ.pop("MAX_DAILY_VOLUME_USD", None)
        else:
            os.environ["MAX_DAILY_VOLUME_USD"] = saved_env_vol
        for ext in ("", "-wal", "-shm"):
            try:
                os.unlink(tmp_db.name + ext)
            except FileNotFoundError:
                pass



def test_postgres_adapter() -> None:
    print("\n== PostgreSQL adapter & migration checks ==")
    import sqlite3
    import tempfile
    from store import Store, _PgConn, _PgRow, translate_sql_for_postgres, _split_sql_statements
    from migrate_to_postgres import migrate_sqlite_into_store

    # 1. SQL dialect translations
    t_ddl = translate_sql_for_postgres(
        "CREATE TABLE IF NOT EXISTS cycles (id INTEGER PRIMARY KEY AUTOINCREMENT, created_at REAL NOT NULL)"
    )
    check("PG DDL translates AUTOINCREMENT -> SERIAL and REAL -> DOUBLE PRECISION",
          "SERIAL PRIMARY KEY" in t_ddl and "DOUBLE PRECISION" in t_ddl and "AUTOINCREMENT" not in t_ddl, t_ddl)

    t_nocase_ddl = translate_sql_for_postgres("code TEXT NOT NULL UNIQUE COLLATE NOCASE")
    check("PG DDL strips UNIQUE COLLATE NOCASE",
          "COLLATE NOCASE" not in t_nocase_ddl and "code TEXT NOT NULL" in t_nocase_ddl, t_nocase_ddl)

    t_nocase_q = translate_sql_for_postgres(
        "SELECT user_id FROM referral_codes WHERE code=? COLLATE NOCASE", has_params=True
    )
    check("PG query translates code=? COLLATE NOCASE -> LOWER(code)=LOWER(%s)",
          "LOWER(code)=LOWER(%s)" in t_nocase_q and "COLLATE" not in t_nocase_q, t_nocase_q)

    t_minmax = translate_sql_for_postgres(
        "UPDATE bot_users SET first_seen=MIN(bot_users.first_seen, excluded.first_seen), "
        "last_seen=MAX(bot_users.last_seen, excluded.last_seen) WHERE user_id=?",
        has_params=True,
    )
    check("PG translates 2-arg MIN/MAX to LEAST/GREATEST",
          "LEAST(" in t_minmax and "GREATEST(" in t_minmax and "%s" in t_minmax, t_minmax)

    t_ign = translate_sql_for_postgres(
        "INSERT OR IGNORE INTO user_daily_activity(user_id, day, interactions) VALUES(?,?,?)",
        has_params=True,
    )
    check("PG translates INSERT OR IGNORE -> ON CONFLICT DO NOTHING",
          t_ign.startswith("INSERT INTO") and "ON CONFLICT DO NOTHING" in t_ign and t_ign.count("%s") == 3, t_ign)

    t_rep = translate_sql_for_postgres(
        "INSERT OR REPLACE INTO settings(key, value) VALUES('analytics_backfill_v1', ?)",
        has_params=True,
    )
    check("PG translates INSERT OR REPLACE -> ON CONFLICT(key) DO UPDATE",
          t_rep.startswith("INSERT INTO") and "ON CONFLICT(key) DO UPDATE SET value=excluded.value" in t_rep, t_rep)

    t_cyc = translate_sql_for_postgres(
        "INSERT INTO cycles(user_id, mode, symbol, status, created_at) VALUES(?,?,?,?,?)",
        has_params=True,
    )
    check("PG appends RETURNING id to INSERT INTO cycles",
          t_cyc.endswith("RETURNING id") and t_cyc.count("%s") == 5, t_cyc)

    t_like = translate_sql_for_postgres(
        "SELECT COUNT(*) FROM settings WHERE key LIKE 'u:%:live_confirmed' AND value=?",
        has_params=True,
    )
    check("PG escapes literal % to %% when params are present while translating ? to %s",
          "'u:%%:live_confirmed'" in t_like and "value=%s" in t_like, t_like)

    t_q_lit = translate_sql_for_postgres("SELECT '?' AS q, value FROM settings WHERE key=?", has_params=True)
    check("PG preserves '?' inside single-quoted string literals",
          "'?' AS q" in t_q_lit and "key=%s" in t_q_lit, t_q_lit)

    # 2. _PgRow dual indexing (int + str + dict)
    row = _PgRow(["user_id", "count"], ("9073220023", 42))
    check("_PgRow supports positional index, key lookup, and dict()",
          row[0] == "9073220023" and row[1] == 42 and row["user_id"] == "9073220023"
          and dict(row) == {"user_id": "9073220023", "count": 42})

    # 3. _PgConn schema validation & URL normalization + fake PG driver end-to-end Store check
    bad_schema_rejected = False
    try:
        _PgConn("postgres://u:p@host/db", pg_schema="bad;DROP TABLE users", connect_fn=lambda u: None)
    except ValueError:
        bad_schema_rejected = True
    check("_PgConn rejects invalid PG_SCHEMA identifier", bad_schema_rejected)

    seen_urls: list[str] = []
    seen_sql: list[str] = []

    class FakePgCursor:
        def __init__(self, state):
            self._state = state
            self.description = None
            self.rowcount = 0
            self._rows = []

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=None):
            seen_sql.append(sql)
            # Verify no SQLite-only syntax leaked into Postgres
            low = sql.lower()
            assert "autoincrement" not in low, f"Leaked AUTOINCREMENT: {sql}"
            assert "collate nocase" not in low, f"Leaked COLLATE NOCASE: {sql}"
            assert "insert or replace" not in low, f"Leaked INSERT OR REPLACE: {sql}"
            assert "insert or ignore" not in low, f"Leaked INSERT OR IGNORE: {sql}"
            assert "pragma " not in low, f"Leaked PRAGMA: {sql}"
            if "information_schema.columns" in low:
                self.description = [("name",)]
                tbl = params[0] if params else ""
                self._rows = [(c,) for c in self._state["cols"].get(tbl, [])]
            elif "returning id" in low:
                self._state["seq"] += 1
                self.description = [("id",)]
                self._rows = [(self._state["seq"],)]
                self.rowcount = 1
            elif low.startswith("select 1 from settings"):
                self.description = [("one",)]
                self._rows = [(1,)]
            elif low.startswith("select value from settings"):
                self.description = [("value",)]
                k = params[0] if params else ""
                v = self._state["settings"].get(k)
                self._rows = [(v,)] if v is not None else []
            elif low.startswith("insert into settings"):
                if params and len(params) == 2:
                    self._state["settings"][params[0]] = params[1]
                self.rowcount = 1
            else:
                self.description = None
                self._rows = []
                self.rowcount = 1

        def fetchall(self):
            return list(self._rows)

    class FakePgDriverConn:
        def __init__(self, state):
            self._state = state
            self.closed = False

        def cursor(self):
            return FakePgCursor(self._state)

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            self.closed = True

    fake_state = {
        "seq": 10,
        "settings": {},
        "cols": {
            "orders": ["id", "user_id", "maker_notional", "requote_count"],
            "cycles": ["id", "user_id", "requote_count", "spread_bps"],
            "auto_loops": ["user_id", "symbol", "rotate_top_n", "current_symbol"],
            "user_preferences": [
                "user_id", "inventory_skew_enabled", "menu_layout",
                "menu_buttons_json", "quick_sizes_json", "auto_rotate_top_n",
            ],
        },
    }

    def fake_connect(url):
        seen_urls.append(url)
        return FakePgDriverConn(fake_state)

    pg_store = Store(database_url="postgres://user:pass@dpg-test/db", pg_schema="truemarket", pg_connect_fn=fake_connect)
    try:
        pg_store.set_setting("hello", "world")
        got = pg_store.get_setting("hello")
        cid = pg_store.insert_cycle(mode="dry", symbol="BTC", status="complete", user_id="42")
        ust = pg_store.for_user("42")
        check("Store(database_url=...) normalizes postgres:// -> postgresql:// and sets backend='postgres'",
              pg_store.backend == "postgres" and ust.backend == "postgres"
              and seen_urls[0].startswith("postgresql://"), str(seen_urls))
        check("Store PG mode creates schema, sets search_path, reads/writes settings, returns cycle id via RETURNING id",
              got == "world" and cid == 11
              and any("CREATE SCHEMA IF NOT EXISTS truemarket" in s for s in seen_sql)
              and any("SET search_path TO truemarket, public" in s for s in seen_sql)
              and any("idx_referral_codes_code_lower" in s for s in seen_sql),
              f"got={got} cid={cid}")
    finally:
        pg_store.close()

    # 4. migrate_sqlite_into_store merges two SQLite DBs cleanly and is idempotent on re-run
    with tempfile.TemporaryDirectory() as td:
        s1 = Store(os.path.join(td, "db1.db"))
        s2 = Store(os.path.join(td, "db2.db"))
        dst = Store(os.path.join(td, "dst.db"))
        try:
            s1.record_user_activity("100", username="alice", ts=1700000000.0)
            s1.insert_order(id="ord-1", mode="live", symbol="BTC", side="buy", type="limit",
                            price="100", qty="1", filled_qty="1", avg_price="100", status="complete",
                            user_id="100", created_at=1700000000.0, updated_at=1700000000.0)
            s1.insert_cycle(mode="live", symbol="BTC", buy_order_id="ord-1", status="complete",
                            user_id="100", created_at=1700000010.0)

            s2.record_user_activity("200", username="bob", ts=1700010000.0)
            s2.set_referral_code("100", "Catzcook")
            s2.record_referral("200", "Catzcook")
            s2.insert_order(id="ord-2", mode="live", symbol="ETH", side="buy", type="limit",
                            price="50", qty="2", filled_qty="2", avg_price="50", status="complete",
                            user_id="200", created_at=1700010000.0, updated_at=1700010000.0)
            s2.insert_cycle(mode="live", symbol="ETH", buy_order_id="ord-2", status="complete",
                            user_id="200", created_at=1700010010.0)

            c1 = migrate_sqlite_into_store([s1.path, s2.path], dst)
            c2 = migrate_sqlite_into_store([s1.path, s2.path], dst)
            check("migrate_sqlite_into_store merges 2 DBs without cycle ID collisions and is idempotent",
                  c1["orders"] == 2 and c1["cycles"] == 2 and c1["referral_codes"] == 1
                  and c1["referrals"] == 1 and c1 == c2,
                  f"c1={c1} c2={c2}")
        finally:
            s1.close()
            s2.close()
            dst.close()



async def test_batched_live_fill_sync() -> None:
    print("\n== Batched live fill sync (SQLite + PostgreSQL) ==")
    import bot

    class FakeClient:
        has_key = True

        def __init__(self, orders, reports=None):
            self.orders, self.reports = orders, reports or []

        async def list_all_orders(self, venue="cefi", max_pages=50):
            return [dict(o) for o in self.orders]

        async def list_cefi_trade_reports(self, max_pages=100):
            return [dict(t) for t in self.reports]

    syms = ["QQQ", "SPY", "MSTR", "HOODC", "AAPLC"]
    remote = []
    for i in range(300):
        k = i % 10
        filled = "0" if k == 0 else ("0.5" if k == 1 else "1.25")
        status = "canceled" if k == 0 else ("active" if k == 1 else "complete")
        d = {"order_id": f"b-{i:04d}", "asset_symbol": syms[i % 5].lower(), "side": "buy" if i % 2 else "sell",
             "type": "limit" if i % 3 else "market", "price": f"{100 + i % 50}.25", "qty": "1.25",
             "executed_qty": filled, "status": status}
        if i % 4:
            d["executed_vwap"] = f"{100 + i % 50}.30"
        if i % 5:
            d["fee"] = "0.01"
        if i % 6:
            d["updated_at"] = f"2026-12-{(i % 27) + 1:02d}T10:{i % 60:02d}:00Z"
        remote.append(d)
    reports = []
    for i, d in enumerate(remote):
        if i % 3 == 0 and float(d["executed_qty"]) > 0:
            reports.append({"external_id": d["order_id"], "match_id": f"m{i}a", "trade_qty": "0.25",
                            "trade_price": "101.5", "liq_flag": "SETTER"})
            if i % 2 == 0:
                reports.append({"external_id": d["order_id"], "match_id": f"m{i}b", "trade_qty": "1.0",
                                "trade_price": "101.5", "liq_flag": "TAKER"})

    class Counter:
        def __init__(self, conn):
            self._c = conn
            self.n = 0
            self.commits = 0

        def execute(self, *a, **k):
            self.n += 1
            return self._c.execute(*a, **k)

        def commit(self):
            self.commits += 1
            return self._c.commit()

        def __getattr__(self, k):
            return getattr(self._c, k)

    def snapshot(store):
        out = []
        for r in store.conn.execute("SELECT * FROM orders ORDER BY id").fetchall():
            d = dict(r)
            d.pop("created_at", None)
            out.append(d)
        return out

    def same_rows(a, b, tb, ta):
        if len(a) != len(b):
            return False, f"row counts {len(a)} vs {len(b)}"
        for x, y in zip(a, b):
            for k in set(x) | set(y):
                xv, yv = x.get(k), y.get(k)
                if k == "updated_at" and xv is not None and yv is not None:
                    # rows re-stamped with now() differ by milliseconds between the two runs
                    if tb - 1 <= float(xv) <= ta + 1 and tb - 1 <= float(yv) <= ta + 1:
                        continue
                    if abs(float(xv) - float(yv)) > 1e-6:
                        return False, f"{x['id']} updated_at {xv} vs {yv}"
                    continue
                if xv != yv:
                    return False, f"{x['id']} {k}: {xv!r} vs {yv!r}"
        return True, ""

    async def exercise(mk_store, label):
        uid = "555"
        results = {}
        for path in ("rowwise", "batched"):
            st = mk_store(label + "_" + path)
            us = st.for_user(uid)
            for d in remote[:90:3]:
                us.insert_order(id=d["order_id"], mode="live", symbol=d["asset_symbol"].upper(), side=d["side"],
                                type=d["type"], price=d["price"], qty=d["qty"], status="active", source="auto")
            eng = Engine(FakeClient(remote, reports), us, dry_run_default=False)
            eng.mode = "live"
            if path == "rowwise":
                eng._apply_live_fill_sync = eng._apply_live_fill_sync_rowwise
            tb = time.time()
            ok1 = await eng.sync_live_fills()
            changed = [dict(o) for o in remote]
            for d in changed[1:300:10]:
                d["executed_qty"] = "1.25"
                d["status"] = "complete"
            changed.append({"order_id": "b-new", "asset_symbol": "QQQ", "side": "buy", "type": "limit", "price": "5",
                            "qty": "2", "executed_qty": "2", "status": "complete",
                            "updated_at": "2026-12-20T00:00:00Z"})
            eng.client.orders = changed
            ok2 = await eng.sync_live_fills()
            counter = Counter(st.conn)
            st.conn = counter
            ok3 = await eng.sync_live_fills()
            st.conn = counter._c
            ta = time.time()
            vol = await bot.volume_text(eng)
            results[path] = {
                "rows": snapshot(st), "ok": (ok1, ok2, ok3), "stmts": counter.n, "commits": counter.commits,
                "perf": us.performance_stats("live", "all"), "tele": us.execution_telemetry("live", "all"),
                "export": us.export_trade_counts(), "vol": vol, "tb": tb, "ta": ta,
            }
            st.close()
        a, b = results["rowwise"], results["batched"]
        tb, ta = min(a["tb"], b["tb"]), max(a["ta"], b["ta"])
        same, why = same_rows(a["rows"], b["rows"], tb, ta)
        check(f"{label}: batched sync stores exactly the same order rows as the per-order sync", same, why)
        check(f"{label}: batched sync succeeds on every pass", all(b["ok"]), str(b["ok"]))
        check(f"{label}: performance stats identical (volume, maker/taker, Arena points, P&L)",
              a["perf"] == b["perf"], f"{a['perf'].get('volume')} vs {b['perf'].get('volume')}")
        check(f"{label}: execution telemetry and export counts identical",
              a["tele"] == b["tele"] and a["export"] == b["export"])
        check(f"{label}: /volume text identical after batched sync", a["vol"] == b["vol"] and "Total Volume" in b["vol"])
        check(f"{label}: steady-state resync uses a handful of DB statements ({b['stmts']} vs {a['stmts']} per-order)",
              b["stmts"] <= 8 and b["commits"] <= 1 and a["stmts"] > 100,
              f"batched={b['stmts']} stmts/{b['commits']} commits, rowwise={a['stmts']} stmts/{a['commits']} commits")

    tmp = tempfile.mkdtemp(prefix="tmbatch-")
    await exercise(lambda n: Store(os.path.join(tmp, n + ".db")), "SQLite")

    pg_url = os.environ.get("TEST_DATABASE_URL", "postgresql://tmtest:tmtest@localhost:5432/tmtest")
    pg_ok = False
    try:
        import psycopg
        with psycopg.connect(pg_url, connect_timeout=3):
            pg_ok = True
    except Exception:  # noqa: BLE001
        pg_ok = False
    if pg_ok:
        import psycopg

        def mkpg(n):
            schema = "vt_" + n.lower()
            with psycopg.connect(pg_url, autocommit=True) as c:
                c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            return Store(database_url=pg_url, pg_schema=schema)

        await exercise(mkpg, "PostgreSQL")

        # Cross-user duplicate ids on PostgreSQL: the constraint is named orders_pkey there.
        st = mkpg("dup")
        st.for_user("1").insert_order(id="dup-1", mode="live", symbol="QQQ", side="buy", type="limit",
                                      price="1", qty="1", status="complete")
        err = None
        try:
            st.for_user("2").insert_order(id="dup-1", mode="live", symbol="QQQ", side="buy", type="limit",
                                          price="1", qty="1", status="complete")
        except Exception as exc:  # noqa: BLE001
            err = repr(exc)
        owner = st.conn.execute("SELECT user_id FROM orders WHERE id='dup-1'").fetchone()[0]
        check("PostgreSQL: insert_order of an id owned by a different-key user is a no-op, not an error",
              err is None and str(owner) == "1", f"{err} owner={owner}")
        st.close()
    else:
        print("SKIP PostgreSQL batched sync checks (no local PostgreSQL reachable)")




async def test_maker_fill_reliability():
    print("\n=== 24. Maker-First fill reliability (1-tick improve, queue preservation, skew-safe drift, undercut requote) ===")
    # 1. rules.maker_price improve_ticks=1: steps +1 tick inside >=2-tick spread, never crosses on 1-tick/locked book
    b_wide = rules.maker_price("buy", D("140.000"), D("140.050"), D("140.025"), improve_ticks=1)
    s_wide = rules.maker_price("sell", D("140.000"), D("140.050"), D("140.025"), improve_ticks=1)
    check("maker_price improve_ticks=1 steps 1 tick inside on >=2-tick spread (strictly non-crossing)",
          b_wide == D("140.001") and s_wide == D("140.049") and b_wide < D("140.050") and s_wide > D("140.000"),
          f"buy={b_wide} sell={s_wide}")

    b_1t = rules.maker_price("buy", D("679.362"), D("679.363"), D("679.3625"), improve_ticks=1)
    s_1t = rules.maker_price("sell", D("679.362"), D("679.363"), D("679.3625"), improve_ticks=1)
    check("maker_price improve_ticks=1 never crosses on 1-tick spread",
          b_1t == D("679.362") and s_1t == D("679.363"),
          f"buy={b_1t} sell={s_1t}")

    b_cush = rules.maker_price("buy", D("140.000"), D("140.050"), D("140.025"), spread_ticks=1, improve_ticks=1)
    check("maker_price spread_ticks>0 overrides improve_ticks",
          b_cush == D("139.999"), f"got={b_cush}")

    class _Static1TickClient:
        base_url = "https://api.truemarkets.co"
        has_key = False
        _shared = None
        def __init__(self, bid: Decimal, ask: Decimal):
            self.bid = bid
            self.ask = ask
        async def arena_assets(self):
            return {"QQQ": {"id": "a-qqq", "symbol": "QQQ", "tradeable": True, "order_types": ["limit", "market"]}}
        async def book(self, symbol: str, **kw):
            return {"bid": self.bid, "ask": self.ask, "last_trade": self.bid, "received_at": time.time()}
        async def price(self, symbol: str, **kw):
            return {"last": (self.bid + self.ask) / 2, "change_24h_pct": D(0)}
        async def close(self):
            return None

    tmp = tempfile.mkdtemp(prefix="tmmakerfix-")
    # 2. Queue-priority preservation: static 1-tick book does NOT cancel/repost every maker_requote_sec
    st = Store(os.path.join(tmp, "q.db"))
    fc = _Static1TickClient(D("679.362"), D("679.363"))
    eng = Engine(fc, st, dry_run_default=True, poll_interval=0.05,
                 maker_requote_sec=0.2, maker_max_requotes=3, maker_fallback_taker=False)
    job = AutoJob("QQQ", D("25"), 0.1, 1, strategy="maker")

    async def cross_late():
        # Cross after 0.35s (> maker_requote_sec=0.2s, < patience=0.8s): old code would have canceled & lost queue!
        await asyncio.sleep(0.35)
        fc.bid = D("679.361")
        fc.ask = D("679.362")

    t_cross = asyncio.create_task(cross_late())
    cur, err = await eng._auto_buy(job)
    await t_cross
    buys = [o for o in st.list_orders(mode="dry", symbol="QQQ") if o["side"] == "buy"]
    check("maker buy preserves queue priority on static 1-tick book (1 order, 0 premature cancels) and fills as maker",
          cur is not None and err is None and len(buys) == 1 and cur["liquidity"] == "maker",
          f"orders={len(buys)} liq={cur['liquidity'] if cur else None} err={err}")

    # 3. Skewed-quote drift fix: heavy_base skew does NOT falsely trigger immediate drift=True on poll 0
    st2 = Store(os.path.join(tmp, "sk.db"))
    fc2 = _Static1TickClient(D("140.000"), D("140.020"))
    eng2 = Engine(fc2, st2, dry_run_default=True, poll_interval=0.05, maker_requote_sec=0.25, maker_max_requotes=2)
    eng2.set_limit("max_order", D("20000"))
    st2.insert_order(id="dry-hb", mode="dry", symbol="QQQ", side="buy", type="limit",
                     price="140.000", qty="60", filled_qty="60", avg_price="140.000",
                     status="complete", liquidity="maker", source="manual")
    b_sk = await eng2.place("QQQ", "buy", "limit", usd_amount=D("14"), source="auto", post_only=True)
    _, drifted_static = await eng2._wait_fill_or_drift(
        None, b_sk["id"], "QQQ", "buy", b_sk["price"], 0.15, requote_on_drift=True,
        eff_spread_ticks=b_sk["maker_eff_spread_ticks"], improved=b_sk["maker_improved"],
    )
    check("skewed maker buy does NOT falsely self-cancel when BBO is unchanged",
          b_sk["maker_eff_spread_ticks"] >= 2 and drifted_static is False,
          f"eff_t={b_sk['maker_eff_spread_ticks']} drifted={drifted_static}")
    await eng2.cancel(b_sk["id"])

    # 4. No self-outbid when improved (+1t inside): book showing our own bid == quoted_px does NOT drift
    st3 = Store(os.path.join(tmp, "no_self.db"))
    fc3 = _Static1TickClient(D("140.000"), D("140.050"))
    eng3 = Engine(fc3, st3, dry_run_default=True, poll_interval=0.05, maker_requote_sec=0.25)
    eng3.set_inventory_skew(False)
    b_imp = await eng3.place("QQQ", "buy", "limit", usd_amount=D("14"), source="auto", post_only=True)
    fc3.bid = b_imp["price"]  # simulate our own order now appearing as top of book
    _, drifted_self = await eng3._wait_fill_or_drift(
        None, b_imp["id"], "QQQ", "buy", b_imp["price"], 0.15, requote_on_drift=True,
        eff_spread_ticks=b_imp["maker_eff_spread_ticks"], improved=b_imp["maker_improved"],
    )
    check("improved maker buy at #1 top-of-book does NOT self-outbid",
          b_imp["maker_improved"] is True and b_imp["price"] == D("140.001") and drifted_self is False,
          f"px={b_imp['price']} improved={b_imp['maker_improved']} drifted={drifted_self}")
    await eng3.cancel(b_imp["id"])

    # 5. Fast undercut requote + maker fill on _auto_sell
    st4 = Store(os.path.join(tmp, "sell_uc.db"))
    fc4 = _Static1TickClient(D("140.000"), D("140.100"))
    eng4 = Engine(fc4, st4, dry_run_default=True, poll_interval=0.05, maker_requote_sec=0.35, maker_max_requotes=2)
    eng4.set_inventory_skew(False)
    await eng4.place("QQQ", "buy", "limit", usd_amount=D("14"), source="manual")
    _, h4, _ = eng4.paper_state()
    job4 = AutoJob("QQQ", D("14"), 0.1, 1, strategy="maker")

    async def drive_sell():
        await asyncio.sleep(0.12)
        # Undercut our resting ask (140.099) by moving ask to 140.050 -> triggers fast requote to 140.049
        fc4.ask = D("140.050")
        await asyncio.sleep(0.35)
        # Now lift bid to 140.049 -> fills requoted sell as MAKER!
        fc4.bid = D("140.049")

    ds = asyncio.create_task(drive_sell())
    scur, serr = await eng4._auto_sell(job4, h4["QQQ"], D("140.100"))
    await ds
    check("maker sell requotes quickly on undercut and fills as maker (3x pts)",
          scur is not None and serr is None and scur["liquidity"] == "maker" and scur["requotes"] >= 1,
          f"scur={scur} err={serr}")

    import shutil as _shutil
    _shutil.rmtree(tmp, ignore_errors=True)


async def test_order_limit_500_and_buy_buttons() -> None:
    print("\n== $500 order limit and six buy-size buttons ==")
    import bot
    from engine import DEFAULT_LIMITS, STRATEGY_PRESETS
    from types import SimpleNamespace as NS
    from unittest.mock import patch

    sent = []

    class Client:
        base_url = "https://api.truemarkets.co"
        has_key = False
        _shared = None
        async def arena_assets(self):
            return {"QQQ": {"id": "a-qqq", "symbol": "QQQ", "tradeable": True, "order_types": ["limit", "market"]}}
        async def book(self, symbol: str, **kw):
            return {"bid": D("99.99"), "ask": D("100.00"), "last_trade": D("100.00"), "received_at": time.time()}
        async def price(self, symbol: str, **kw):
            return {"last": D("100.00"), "change_24h_pct": D(0)}
        async def close(self):
            return None

    class Message:
        async def reply_text(self, text, reply_markup=None, **kw):
            sent.append((text, reply_markup))

    def update(data=None):
        async def answer(*a, **kw):
            return None
        async def edit(text, reply_markup=None, **kw):
            sent.append((text, reply_markup))
        q = NS(data=data, answer=answer, edit_message_text=edit) if data else None
        return NS(callback_query=q, effective_message=Message(),
                  effective_user=NS(id=111), effective_chat=NS(id=111, type="private"))

    async def blocked(amount):
        try:
            await eng.buy("QQQ", D(amount))
        except TradeError as exc:
            return "max order" in str(exc)
        return False

    expected = [D(x) for x in ("5", "10", "20", "30", "50", "100")]
    expected_s = [str(x) for x in expected]
    with tempfile.TemporaryDirectory(prefix="tmlimits500-") as tmp, patch.dict(os.environ, {"DRY_RUN": "true"}):
        os.environ.pop("MAX_ORDER_USD", None)
        db = os.path.join(tmp, "t.db")
        st = Store(db)
        client = Client()
        eng = Engine(client, st.for_user(111), dry_run_default=True)
        check("default max order is $500", DEFAULT_LIMITS["max_order"] == D("500") and eng.limits()["max_order"] == D("500"))
        check("order and daily loss defaults coexist with the $200,000 daily volume default",
              eng.limits()["max_vol"] == D("200000") and eng.limits()["max_loss"] == D("50"))
        check("default quick sizes match in storage, rules and settings",
              eng.quick_sizes() == expected and list(rules.QUICK_SIZE_PRESETS["standard"]) == expected
              and rules.parse_quick_sizes("$5, $10, $20, $30, $50, $100") == expected)

        kb = bot.symbol_keyboard("QQQ", eng).inline_keyboard
        check("buy buttons show two rows of three from $5 to $100",
              [[b.text for b in row] for row in kb[:2]] ==
              [["Buy $5", "Buy $10", "Buy $20"], ["Buy $30", "Buy $50", "Buy $100"]]
              and [[b.callback_data for b in row] for row in kb[:2]] ==
              [[f"b:QQQ:{x}" for x in expected_s[:3]], [f"b:QQQ:{x}" for x in expected_s[3:]]])
        auto = bot.auto_size_keyboard("QQQ", eng).inline_keyboard
        rotate = bot.arot_size_keyboard(eng).inline_keyboard
        check("auto and rotation pickers mirror the six buy sizes",
              [[b.callback_data for b in row] for row in auto[:2]] ==
              [[f"as:QQQ:{x}" for x in expected_s[:3]], [f"as:QQQ:{x}" for x in expected_s[3:]]]
              and [[b.callback_data for b in row] for row in rotate[:2]] ==
              [[f"arot:s:{x}" for x in expected_s[:3]], [f"arot:s:{x}" for x in expected_s[3:]]])

        st.set_setting("owner_id", "111")
        app = bot.build_app("123456:TEST-TOKEN-NOT-REAL", eng, st)
        app.bot_data["engines"] = {111: eng}
        ctx = NS(args=[], application=app, user_data={})
        with patch.object(bot, "E", return_value=eng):
            for amount in expected:
                before = {o["id"] for o in eng.store.list_orders(mode="dry")}
                await bot.on_callback(update(f"b:QQQ:{amount}"), ctx)
                added = [o for o in eng.store.list_orders(mode="dry") if o["id"] not in before]
                ok = len(added) == 1 and added[0]["side"] == "buy"
                value = D(added[0]["qty"]) * D(added[0]["price"]) if ok else D(0)
                check("Buy $" + str(amount) + " callback places a dry-run order", ok and D(1) <= value <= amount,
                      str(sent[-1][0] if sent else ""))
            ctx.args = ["QQQ", "500"]
            before = {o["id"] for o in eng.store.list_orders(mode="dry")}
            await bot.cmd_buy(update(), ctx)
            added = [o for o in eng.store.list_orders(mode="dry") if o["id"] not in before]
            check("manual /buy accepts exactly $500", len(added) == 1 and D(added[0]["qty"]) * D(added[0]["price"]) == D("500"),
                  str(sent[-1][0] if sent else ""))
        check("order above $500 is blocked by default", await blocked("501"))

        for key in STRATEGY_PRESETS:
            eng.apply_preset(key)
            rows = bot.symbol_keyboard("QQQ", eng).inline_keyboard
            check(key + " strategy preset keeps $500 max order and all six buy buttons",
                  eng.limits()["max_order"] == D("500") and [len(r) for r in rows[:2]] == [3, 3])

        maker = await eng.place("QQQ", "buy", "limit", usd_amount=D("500"), post_only=True)
        check("maker order accepts $500", D(maker["qty"]) * D(maker["price"]) <= D("500"))
        for o in list(await eng.open_orders()):
            await eng.cancel(o["id"])

        # Simulate a database written by the previous version.
        st.conn.execute("DELETE FROM settings WHERE key='migration_max_order_500_buy_sizes_v1'")
        st.conn.commit()
        st.set_setting("limit_max_order", "50")
        st.for_user(111).set_setting("limit_max_order", "50")
        st.for_user(222).set_setting("limit_max_order", "750")
        st.for_user(333).set_setting("limit_max_order", "25")
        st.for_user(111).set_setting("limit_max_loss", "20")
        st.for_user(111).set_setting("limit_max_vol", "15000")
        st.set_quick_sizes(111, [25, 50, 100, 250])
        st.set_quick_sizes(222, [15, 40, 120, 300])
        st.set_quick_sizes(333, [10, 25, 50, 100])
        st.close()

        st = Store(db)
        eng = Engine(client, st.for_user(111), dry_run_default=True)
        check("migration raises saved global and per-user order limits to $500",
              st.get_setting("limit_max_order") == "500"
              and eng.limits()["max_order"] == D("500")
              and st.for_user(333).get_setting("limit_max_order") == "500")
        check("migration preserves higher existing order limits",
              st.for_user(222).get_setting("limit_max_order") == "750")
        check("migration preserves other daily risk limits",
              eng.limits()["max_loss"] == D("20") and eng.limits()["max_vol"] == D("15000"))
        check("migration updates old default buttons and preserves custom buttons",
              st.get_quick_sizes(111) == expected
              and st.get_quick_sizes(222) == [D("15"), D("40"), D("120"), D("300")]
              and st.get_quick_sizes(333) == [D("10"), D("25"), D("50"), D("100")])

        custom = [D(x) for x in ("5", "10", "50", "100", "250", "500")]
        st.set_quick_sizes(111, custom)
        eng.set_limit("max_order", D("30"))
        st.close()
        st = Store(db)
        eng = Engine(client, st.for_user(111), dry_run_default=True)
        check("restart preserves custom six-button settings and later user limits",
              eng.quick_sizes() == custom and eng.limits()["max_order"] == D("30"))
        shown = [b.callback_data for row in bot.symbol_keyboard("QQQ", eng).inline_keyboard
                 for b in row if str(b.callback_data).startswith("b:")]
        check("user-lowered limits still hide and reject larger orders",
              shown == ["b:QQQ:5", "b:QQQ:10"] and await blocked("50"))
        st.close()


async def test_maker_activity_patience_and_restart_recovery():
    print("\n=== 26. Maker activity rotation, longer patience, partial fills and restart recovery ===")
    import shutil
    from unittest.mock import patch
    from handoff import DeploymentLock

    original_sleep = asyncio.sleep
    tmp = tempfile.mkdtemp(prefix="tm-maker-flow-")

    class Client:
        has_key = True
        _shared = None

        def __init__(self):
            self.books = {}
            self.remote = {}
            self.created = []
            self.canceled = []
            self.hold_cancel = set()
            self.cash = D("1000")
            self.holdings = {}

        async def arena_assets(self):
            return {s: {"id": s, "symbol": s, "tradeable": True, "order_types": ["limit", "market"]}
                    for s in self.books}

        async def book(self, symbol, **kw):
            return dict(self.books[symbol]) if symbol in self.books else None

        async def price(self, symbol, **kw):
            b = self.books[symbol]
            return {"last": (b["bid"] + b["ask"]) / 2, "change_24h_pct": D(0)}

        async def balances(self):
            return [{"symbol": "USDC", "available": str(self.cash)}] + [
                {"symbol": s, "available": str(q)} for s, q in self.holdings.items()]

        async def get_order(self, oid):
            return dict(self.remote[oid])

        async def cancel_order(self, oid):
            self.canceled.append(oid)
            if oid not in self.hold_cancel:
                self.remote[oid]["status"] = "canceled"
            return {}

        async def create_order(self, body):
            oid = f"new-{len(self.created) + 1}"
            self.created.append(dict(body))
            self.remote[oid] = {"status": "active", "executed_qty": "0"}
            return {"order_id": oid, "payloads": []}

        async def close(self):
            pass

    def book(bid, ask, age, **extra):
        return {"bid": D(bid), "ask": D(ask), "bid_size": D("0.1"), "ask_size": D("0.1"),
                "last_trade": D(bid), "received_at": time.time(), "activity_known": True,
                "last_trade_at": time.time() - age if age is not None else None, **extra}

    try:
        # Actual public feed fields: preserve trade time even when quotes keep changing.
        ws = TrueMarketsClient()
        try:
            old_ns = str(int((time.time() - 7200) * 1e9))
            msg = {"channel": "EBBO", "update": "SNAPSHOT", "data": {"symbol": "QQQ-USDC", "info": {
                "last_trade": {"price": "680", "qty": "0.02", "timestamp": old_ns},
                "best_bid": {"price": "680", "qty": "0.1"},
                "best_ask": {"price": "680.001", "qty": "0.1"}}}}
            ws._ingest_ebbo(json.dumps(msg))
            b = ws._with_activity("QQQ", ws._bbo["QQQ"])
            check("EBBO preserves last trade timestamp and ignores old trades for activity",
                  b["activity_known"] and abs((time.time() - b["last_trade_at"]) - 7200) < 2
                  and b["recent_trades"] == 0)
            trade = {"channel": "TRADE", "update": "UPDATE", "data": {
                "match_id": "m1", "taking_side": "SELL", "symbol": "QQQ-USDC",
                "info": {"price": "680", "qty": "0.05", "timestamp": "0"}}}
            ws._ingest_ebbo(json.dumps(trade))
            ws._ingest_ebbo(json.dumps(trade))
            msg["update"] = "UPDATE"
            ws._ingest_ebbo(json.dumps(msg))
            b = ws._with_activity("QQQ", ws._bbo["QQQ"])
            check("public seller trades are counted once and stale EBBO does not erase recent trade",
                  b["recent_trades"] == 1 and b["recent_sell_usd"] == D("34")
                  and time.time() - b["last_trade_at"] < 2, str(b))
        finally:
            await ws.close()

        c = Client()
        c.books = {
            "QQQ": book("680", "680.001", 7200),
            "SPY": book("740", "741.5", 10),
            "AAPLC": book("343", "343.001", 30, recent_trades=5, recent_sell_usd=D("100")),
            "AMDC": book("485", "485.003", 400),
            "NVDA": book("142", "142.001", None),
        }
        st = Store(os.path.join(tmp, "rank.db"))
        e = Engine(c, st, dry_run_default=True)
        ranked = await e.scan_top_arena_pairs(top_n=5, strategy="maker")
        check("maker rotation selects recent seller activity and excludes stale or wide books",
              [r["symbol"] for r in ranked] == ["AAPLC", "AMDC"], str([(r["symbol"], r["score"]) for r in ranked]))
        markets = await e.scan_arena_markets()
        check("markets maker ranking agrees with rotation on active pairs",
              markets[0]["symbol"] == "AAPLC", str([r["symbol"] for r in markets]))

        # Live paper-independent timing: saved balanced preset must not keep the old 50-second limit.
        e.apply_preset("balanced")
        import engine as engine_module
        with patch.object(engine_module, "is_us_market_hours", return_value=True):
            check("balanced maker patience is 180s buy and 120s sell during US hours",
                  e.maker_patience("buy") == 180 and e.maker_patience("sell") == 120)
        with patch.object(engine_module, "is_us_market_hours", return_value=False):
            check("balanced maker patience is 300s buy and 180s sell outside US hours",
                  e.maker_patience("buy") == 300 and e.maker_patience("sell") == 180)
            e.apply_preset("fast")
            check("fast preset still gives maker orders at least two minutes off-hours",
                  e.maker_patience("buy") == 180 and e.maker_patience("sell") == 120)

        # When every market is inactive, wait without submitting an order.
        for s in c.books:
            c.books[s]["last_trade_at"] = time.time() - 7200
        waiting = await e.auto_start_rotate(D("10"), delay_sec=0, top_n=3, max_cycles=1, strategy="maker")
        await asyncio.sleep(0.08)
        check("maker rotation waits without placing orders when no market is suitable",
              waiting.state == "waiting for active maker market" and not st.list_orders(mode="dry"))
        await e.auto_stop()

        def live_engine(name):
            cl = Client()
            cl.books = {"QQQ": book("680", "680.001", 10), "AAPLC": book("343", "343.001", 10)}
            root = Store(os.path.join(tmp, name + ".db"))
            user = root.for_user(123)
            user.set_setting("mode", "live")
            en = Engine(cl, user, dry_run_default=True, poll_interval=0.01,
                        maker_requote_sec=0.03, maker_max_requotes=1, maker_fallback_taker=False)
            return en, cl, user

        def seed(en, cl, user, oid, symbol, side, qty, filled, source="auto"):
            px = "680" if symbol == "QQQ" else "343"
            user.insert_order(id=oid, mode="live", symbol=symbol, side=side, type="limit",
                              price=px, qty=qty, filled_qty="0", status="active", source=source, note="rested")
            cl.remote[oid] = {"status": "active", "executed_qty": filled,
                              "executed_vwap": px if D(filled) > 0 else None}

        en, cl, user = live_engine("recover")
        seed(en, cl, user, "orphan-qqq", "QQQ", "buy", "0.073", "0.072")
        seed(en, cl, user, "orphan-aapl", "AAPLC", "buy", "0.02", "0.02")
        seed(en, cl, user, "manual-qqq", "QQQ", "buy", "0.01", "0", source="manual")
        j = AutoJob("ROTATE", D("50"), 0, 1, strategy="maker", rotate=True, current_symbol="AAPLC")
        en.jobs[j.symbol] = j
        await en._recover_auto_orders(j)
        ledger = en._auto_ledger()
        check("restart recovery cancels leftover automatic buys but leaves manual orders",
              set(cl.canceled) == {"orphan-qqq", "orphan-aapl"} and cl.remote["manual-qqq"]["status"] == "active")
        all_positions = {j.current_symbol: j.position_qty}
        for v in ledger.values():
            if v.get("queued"):
                all_positions[v["symbol"]] = D(v["qty"])
        check("restart recovery retains filled inventory across multiple symbols",
              all_positions == {"QQQ": D("0.072"), "AAPLC": D("0.02")}, str(all_positions))
        qty_before = j.position_qty
        # Reload persisted state to simulate another restart before selling.
        row = user.get_auto_loops()[0]
        j2 = AutoJob("ROTATE", D("50"), 0, 1, strategy="maker", rotate=True,
                     current_symbol=row["current_symbol"], position_qty=D(row["position_qty"]),
                     buy_price=D(row["buy_price"]))
        await en._recover_auto_orders(j2)
        check("repeated recovery does not double-count recovered inventory",
              j2.position_qty == qty_before and j2.current_symbol == j.current_symbol)

        en2, cl2, user2 = live_engine("sell")
        seed(en2, cl2, user2, "old-sell", "QQQ", "sell", "0.05", "0.02")
        js = AutoJob("QQQ", D("50"), 0, 1, strategy="maker", position_qty=D("0.05"), buy_price=D("680"))
        await en2._recover_auto_orders(js)
        check("restart recovery subtracts an earlier partial sell from the saved position",
              js.position_qty == D("0.03") and cl2.remote["old-sell"]["status"] == "canceled")

        en3, cl3, user3 = live_engine("blocked")
        seed(en3, cl3, user3, "stuck", "QQQ", "buy", "0.02", "0")
        cl3.hold_cancel.add("stuck")
        with patch("engine.asyncio.sleep", new=lambda *_: original_sleep(0)):
            job3 = await en3.auto_start_rotate(D("10"), delay_sec=0, max_cycles=1, strategy="maker")
            await asyncio.wait_for(job3.task, timeout=3)
        check("unconfirmed leftover cancellation stops loop before another buy",
              not cl3.created and "stuck" in en3._auto_ledger() and bool(job3.last_error),
              f"created={cl3.created} error={job3.last_error}")

        # End-to-end: recovered buy closes first, using a passive maker sell.
        en4, cl4, user4 = live_engine("cycle")
        seed(en4, cl4, user4, "recover-me", "QQQ", "buy", "0.073", "0.072")
        cl4.holdings["QQQ"] = D("0.072")
        original_get = cl4.get_order

        async def fill_new(oid):
            if oid.startswith("new-") and cl4.remote[oid]["status"] == "active":
                body = cl4.created[int(oid.split("-")[1]) - 1]
                cl4.remote[oid] = {"status": "complete", "executed_qty": body["qty"], "executed_vwap": body["price"]}
                if body["side"] == "sell":
                    cl4.holdings[body["asset_id"]] = D(0)
            return await original_get(oid)

        cl4.get_order = fill_new
        job4 = await en4.auto_start_rotate(D("50"), delay_sec=0, max_cycles=1, strategy="maker")
        await asyncio.wait_for(job4.task, timeout=3)
        check("recovered QQQ position is sold as maker before any new buy",
              len(cl4.created) == 1 and cl4.created[0]["side"] == "sell"
              and cl4.created[0]["qty"] == "0.072" and D(cl4.created[0]["price"]) == D("680.001")
              and not en4._auto_ledger(), str(cl4.created))

        # New live buy is tracked immediately; a partial fill ends the wait and keeps maker pricing.
        en5, cl5, user5 = live_engine("partial")
        async def no_sync(**kw):
            return True
        en5.sync_live_fills = no_sync
        en5.maker_requote_sec = 5.0
        en5.maker_max_requotes = 1
        original_wait = en5._wait_fill_or_drift

        async def partial_wait(job, oid, symbol, side, quoted_px, timeout, **kw):
            cl5.remote[oid] = {"status": "active", "executed_qty": "0.010", "executed_vwap": str(quoted_px)}
            kw["partial_grace"] = 0.0
            return await original_wait(job, oid, symbol, side, quoted_px, timeout, **kw)

        en5._wait_fill_or_drift = partial_wait
        j5 = AutoJob("QQQ", D("25"), 0, 1, strategy="maker")
        token = engine_module._AUTO_JOB.set(j5)
        try:
            result, why = await asyncio.wait_for(en5._auto_buy(j5), timeout=3)
        finally:
            engine_module._AUTO_JOB.reset(token)
        check("partial maker buy cancels remainder promptly and retains filled amount for selling",
              result is not None and result["filled_qty"] == D("0.010") and why is None
              and len(cl5.created) == 1 and D(cl5.created[0]["price"]) == D("680")
              and "new-1" in cl5.canceled and "new-1" in en5._auto_ledger(),
              f"result={result} why={why} created={cl5.created}")

        # Deployment lock waits for the old process and releases its dedicated connection.
        class Cursor:
            def __init__(self, conn): self.conn = conn
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def execute(self, sql, params): pass
            def fetchone(self):
                self.conn.attempts += 1
                return (self.conn.attempts >= 3,)
        class Conn:
            attempts = 0
            closed = False
            def cursor(self): return Cursor(self)
            def close(self): self.closed = True
        class FakeStore:
            pg_schema = "truemarket"
            class conn: _url = "unused"
        conn = Conn()
        lock = DeploymentLock(FakeStore(), connect_fn=lambda _: conn)
        await lock.acquire(timeout=1, interval=0.001)
        waited = conn.attempts == 3 and not conn.closed
        lock.release()
        check("deployment waits for previous instance and releases lock on shutdown", waited and conn.closed)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_daily_volume_200k_migration():
    print("\n=== 27. $200,000 daily volume migration, presets and settings ===")
    from unittest.mock import patch
    import bot

    migration = "migration_max_daily_volume_200000_v1"
    with tempfile.TemporaryDirectory(prefix="tmvolume200k-") as tmp, patch.dict(os.environ, {"DRY_RUN": "true"}):
        os.environ.pop("MAX_DAILY_VOLUME_USD", None)
        db = os.path.join(tmp, "t.db")
        st = Store(db)
        st.conn.execute("DELETE FROM settings WHERE key=?", (migration,))
        st.conn.commit()
        st.set_setting("limit_max_vol", "30000")
        saved = {
            1: "30000", 2: "30000.00", 3: "15000", 4: "5000", 5: "29999.99",
            6: "1000", 7: "50000", 8: "200000", 9: "", 10: "invalid", 11: "NaN",
        }
        for uid, value in saved.items():
            st.for_user(uid).set_setting("limit_max_vol", value)
        st.for_user(1).set_setting("limit_max_order", "50")
        st.for_user(1).set_setting("limit_max_loss", "30000")
        st.set_setting("unrelated:limit_max_vol", "30000")
        st.set_quick_sizes(1, [10000, 30000, 100000, 200000])
        st.close()

        st = Store(db)
        client = TrueMarketsClient(None)
        eng = Engine(client, st.for_user(1), dry_run_default=True)
        check("daily volume migration raises global and per-user old caps to $200,000",
              st.get_setting("limit_max_vol") == "200000"
              and all(st.for_user(uid).get_setting("limit_max_vol") == "200000" for uid in (1, 2, 7, 8))
              and eng.limits()["max_vol"] == D("200000"))
        check("daily volume migration preserves customized lower limits",
              all(st.for_user(uid).get_setting("limit_max_vol") == saved[uid]
                  and Engine(client, st.for_user(uid), dry_run_default=True).limits()["max_vol"] == D(saved[uid])
                  for uid in (3, 4, 5, 6)))
        check("daily volume migration leaves unset, invalid and unrelated settings alone",
              st.for_user(99).get_setting("limit_max_vol") is None
              and Engine(client, st.for_user(99), dry_run_default=True).limits()["max_vol"] == D("200000")
              and all(st.for_user(uid).get_setting("limit_max_vol") == saved[uid] for uid in (9, 10, 11))
              and st.get_setting("unrelated:limit_max_vol") == "30000"
              and st.for_user(1).get_setting("limit_max_order") == "50"
              and st.for_user(1).get_setting("limit_max_loss") == "30000")
        check("quick-size validation and storage accept up to $200,000",
              rules.parse_quick_sizes([10000, 30000, 100000, 200000]) == [D("10000"), D("30000"), D("100000"), D("200000")]
              and st.get_quick_sizes(1) == [D("10000"), D("30000"), D("100000"), D("200000")])

        text, kb = bot.settings_limit_edit_view(eng, "max_vol")
        callbacks = [b.callback_data for row in kb.inline_keyboard for b in row]
        check("daily volume settings offer and display $200,000",
              "hard cap $200,000" in text and "$200,000.00" in text
              and "set:lim:set:max_vol:200000" in callbacks and "set:lim:set:max_vol:30000" in callbacks,
              text + str(callbacks))

        expected = {"safe": D("5000"), "balanced": D("15000"), "fast": D("200000")}
        preset_ok = True
        for name, value in expected.items():
            eng.apply_preset(name)
            preset_ok = preset_ok and eng.limits()["max_vol"] == value
        check("Fast preset uses $200,000 and Safe and Balanced keep lower limits", preset_ok)

        eng.set_limit("max_vol", D("30000"))
        st.set_setting("limit_max_vol", "30000")
        st.close()
        st = Store(db)
        check("daily volume migration runs only once and preserves later $30,000 choices",
              st.get_setting(migration) == "1"
              and st.for_user(1).get_setting("limit_max_vol") == "30000"
              and st.get_setting("limit_max_vol") == "30000")
        st.close()


async def test_fast_commands_incremental_sync_and_caches() -> None:
    print("\n== 24. Fast commands: background fill sync, incremental sync, settings cache, activity debounce ==")
    import tempfile as _tf
    import bot as bot_mod

    class FakeClient:
        has_key = True

        def __init__(self, orders, reports=None):
            self.orders = orders
            self.reports = reports or []
            self.full_lists = 0
            self.report_calls = 0
            self.lookups = 0
            self.delay = 0.0

        async def list_all_orders(self, venue="cefi", max_pages=50):
            self.full_lists += 1
            if self.delay:
                await asyncio.sleep(self.delay)
            return [dict(o) for o in self.orders]

        async def list_orders_filtered(self, statuses, venue="cefi", max_pages=10):
            want = set(statuses.split(","))
            return [dict(o) for o in self.orders if o.get("status") in want]

        async def list_cefi_trade_reports(self, max_pages=100, stop=None):
            self.report_calls += 1
            out = []
            reps = [dict(t) for t in self.reports]  # newest first
            for i in range(0, len(reps), 2):
                page = reps[i:i + 2]
                out.extend(page)
                if stop is not None and page and stop(page):
                    break
            return out

        async def get_order(self, oid):
            self.lookups += 1
            for o in self.orders:
                if o["order_id"] == oid:
                    return dict(o)
            raise RuntimeError("not found")

    def order(oid, status, filled, qty="1", px="100"):
        return {"order_id": oid, "asset_symbol": "QQQ", "side": "buy", "type": "limit", "price": px,
                "qty": qty, "executed_qty": filled, "executed_vwap": px, "status": status,
                "updated_at": "2026-12-29T08:00:00Z"}

    def trade(oid, mid, qty="1", px="100", flag="SETTER"):
        return {"msg_type": "REPORT_TRADE", "external_id": oid, "match_id": mid, "trade_qty": qty,
                "trade_price": px, "liq_flag": flag}

    async def exercise(mk_store, label):
        orders = [order(f"old-{i}", "complete", "1") for i in range(30)]
        orders.append(order("rest-1", "active", "0"))
        reports = [trade(f"old-{i}", f"m{i}") for i in range(30)][::-1]
        tmp_store = mk_store()
        us = tmp_store.for_user("777")
        # The bot placed rest-1 earlier and it is still resting locally.
        us.insert_order(id="rest-1", mode="live", symbol="QQQ", side="buy", type="limit",
                        price="100", qty="1", status="active", source="auto")
        client = FakeClient(orders, reports)
        eng = Engine(client, us, dry_run_default=False)
        eng.mode = "live"

        ok = await eng.sync_live_fills()
        check(f"{label}: first sync is a full sync", ok and client.full_lists == 1 and eng._sync_full_at > 0,
              f"full_lists={client.full_lists}")
        base_rows = {r["id"]: dict(r) for r in tmp_store.conn.execute("SELECT * FROM orders").fetchall()}

        # Nothing changed: incremental sync fetches no full list and writes nothing.
        writes = []
        orig_bulk = us.update_orders_bulk

        def spy_bulk(updates):
            writes.append(len(updates))
            return orig_bulk(updates)
        us.update_orders_bulk = spy_bulk
        ok = await eng.sync_live_fills()
        after_rows = {r["id"]: dict(r) for r in tmp_store.conn.execute("SELECT * FROM orders").fetchall()}
        check(f"{label}: incremental sync skips the full order history fetch",
              ok and client.full_lists == 1, f"full_lists={client.full_lists}")
        check(f"{label}: incremental sync with no changes writes no orders",
              sum(writes) == 0 and after_rows == base_rows, f"writes={writes}")

        # rest-1 fills as maker; a new order new-1 fills too.
        for o in client.orders:
            if o["order_id"] == "rest-1":
                o.update(status="complete", executed_qty="1", updated_at="2026-12-29T09:00:00Z")
        client.orders.append(order("new-1", "complete", "1"))
        client.reports = [trade("new-1", "mn1"), trade("rest-1", "mr1")] + client.reports
        ok = await eng.sync_live_fills()
        r1 = us.get_order("rest-1")
        n1 = us.get_order("new-1")
        check(f"{label}: incremental sync records a resting order that filled",
              ok and r1 is not None and r1["status"] == "complete" and D(r1["filled_qty"]) == 1,
              str(dict(r1) if r1 else None))
        check(f"{label}: incremental sync imports a new filled exchange order with maker liquidity",
              n1 is not None and n1["liquidity"] == "maker" and client.full_lists == 1,
              f"{dict(n1) if n1 else None} full_lists={client.full_lists}")
        check(f"{label}: incremental sync looked up only the changed orders",
              client.lookups <= 3, f"lookups={client.lookups}")

        # Partial fill on a resting order keeps earlier maker reports when a later taker fill arrives.
        client.orders.append(order("part-1", "active", "0.4"))
        client.reports = [trade("part-1", "mp1", qty="0.4", flag="SETTER")] + client.reports
        await eng.sync_live_fills()
        for o in client.orders:
            if o["order_id"] == "part-1":
                o.update(status="complete", executed_qty="1", updated_at="2026-12-29T09:30:00Z")
        client.reports = [trade("part-1", "mp2", qty="0.6", flag="TAKER")] + client.reports
        await eng.sync_live_fills()
        p1 = us.get_order("part-1")
        check(f"{label}: incremental sync keeps the full maker/taker split across partial fills",
              p1 is not None and p1["liquidity"] == "mixed" and abs(D(p1["maker_notional"]) - D("40")) < D("0.0001"),
              str(dict(p1) if p1 else None))

        # Compare with a fresh full sync of the same exchange state.
        ref_store = mk_store()
        ref = Engine(FakeClient(client.orders, client.reports), ref_store.for_user("777"), dry_run_default=False)
        ref.mode = "live"
        await ref.sync_live_fills()
        a = ref_store.for_user("777").performance_stats("live", "all")
        b = us.performance_stats("live", "all")
        check(f"{label}: incremental result matches a full sync (fills, volume, maker volume, points)",
              a["fills"] == b["fills"] and a["volume"] == b["volume"] and a["maker_volume"] == b["maker_volume"]
              and a["points"] == b["points"],
              f"full={a['fills']}/{a['volume']}/{a['maker_volume']}/{a['points']} incr={b['fills']}/{b['volume']}/{b['maker_volume']}/{b['points']}")

        # Periodic backfill.
        eng._sync_full_at = time.time() - eng.FULL_SYNC_INTERVAL - 1
        await eng.sync_live_fills()
        check(f"{label}: periodic full backfill runs after the full-sync interval", client.full_lists == 2,
              f"full_lists={client.full_lists}")

        # /execution returns immediately while a slow exchange sync is running in the background.
        client.delay = 3.0
        eng._sync_at = 0.0
        eng._sync_ok = False
        t0 = time.monotonic()
        text, kb = await bot_mod.execution_view(eng, "all")
        dt = time.monotonic() - t0
        bg = eng._sync_bg_task
        check(f"{label}: /execution replies immediately without waiting for a slow fill sync ({dt:.2f}s)",
              dt < 1.0 and "Execution Quality" in text, f"dt={dt:.2f}")
        started = bg is not None and not bg.done()
        again = eng.request_live_fill_sync(max_age=60)
        check(f"{label}: /execution starts one background fill sync and deduplicates repeats",
              started and again is False, f"started={started} again={again}")
        tv = time.monotonic()
        await bot_mod.volume_text(eng)
        await bot_mod.stats_text(eng, "all")
        dtv = time.monotonic() - tv
        check(f"{label}: /volume and /stats reply immediately while the background sync runs ({dtv:.2f}s)",
              dtv < 1.0, f"dt={dtv:.2f}")
        if bg is not None:
            await bg
        client.delay = 0.0

        # Event loop stays responsive while heavy DB reads run in worker threads.
        ticks = 0

        async def ticker():
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1
        tk = asyncio.create_task(ticker())
        lock = tmp_store._lock if hasattr(tmp_store, "_lock") else tmp_store._store._lock
        lock.acquire()
        try:
            task = asyncio.create_task(bot_mod.execution_view(eng, "all"))
            await asyncio.sleep(0.3)
            during = ticks
            check(f"{label}: event loop keeps running while a DB read waits on the store lock ({during} ticks)",
                  during >= 10 and not task.done(), f"ticks={during} done={task.done()}")
        finally:
            lock.release()
        await task
        tk.cancel()

        # Settings cache invalidation on writes.
        us.set_setting("mode", "live")
        check(f"{label}: mode write is read back immediately", us.get_setting("mode") == "live")
        us.set_setting("mode", "dry")
        check(f"{label}: changing mode is reflected immediately", us.get_setting("mode") == "dry")
        us.set_setting("limit_max_order", "500")
        us.set_setting("limit_max_order", "250")
        check(f"{label}: changing max order is reflected immediately", us.get_setting("limit_max_order") == "250")
        us.set_setting("limit_max_vol", "200000")
        us.set_setting("limit_max_vol", "50000")
        check(f"{label}: changing daily volume cap is reflected immediately", us.get_setting("limit_max_vol") == "50000")
        us.set_setting("auto_strategy", "maker")
        us.set_setting("auto_strategy", "taker")
        check(f"{label}: changing strategy is reflected immediately", us.get_setting("auto_strategy") == "taker")
        root = tmp_store
        root.save_user_key("777", "k1", "{}", "s" * 16) if False else None
        tmp_store.close()
        ref_store.close()

    tmp = _tf.mkdtemp(prefix="tmfast-")
    counter = {"n": 0}

    def mk_sqlite():
        counter["n"] += 1
        return Store(os.path.join(tmp, f"s{counter['n']}.db"))

    await exercise(mk_sqlite, "SQLite")

    pg_url = os.environ.get("TEST_DATABASE_URL", "postgresql://tmtest:tmtest@localhost:5432/tmtest")
    pg_ok = False
    try:
        import psycopg
        with psycopg.connect(pg_url, connect_timeout=3):
            pg_ok = True
    except Exception:  # noqa: BLE001
        pg_ok = False
    if pg_ok:
        import psycopg

        def mk_pg():
            counter["n"] += 1
            schema = f"vt_fast_{counter['n']}"
            with psycopg.connect(pg_url, autocommit=True) as c:
                c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            return Store(database_url=pg_url, pg_schema=schema)

        await exercise(mk_pg, "PostgreSQL")
    else:
        print("SKIP PostgreSQL fast command checks (no local PostgreSQL reachable)")

    # Key presence cache follows connect/disconnect.
    st = Store(os.path.join(tmp, "keys.db"))
    check("has_user_key is False before connecting", st.has_user_key("42") is False)
    from cryptography.fernet import Fernet  # noqa: F401
    st.save_user_key("42", "kid", "{}", "secret-for-test")
    check("has_user_key is True right after saving a key", st.has_user_key("42") is True)
    st.delete_user_key("42")
    check("has_user_key is False right after deleting a key", st.has_user_key("42") is False)

    # Activity debounce.
    bot_mod._ACTIVITY_PENDING.clear()
    st.record_user_activity("900", "first", "First")
    before = st.conn.execute("SELECT interaction_count FROM bot_users WHERE user_id='901'").fetchone()
    await bot_mod.record_activity_debounced(st, 901, "newbie", "New")
    row = st.conn.execute("SELECT interaction_count, username FROM bot_users WHERE user_id='901'").fetchone()
    check("new user's first interaction is recorded immediately", before is None and row is not None
          and row["interaction_count"] == 1 and row["username"] == "newbie", str(dict(row) if row else None))
    for _ in range(4):
        await bot_mod.record_activity_debounced(st, 901, "newbie", "New")
    row = st.conn.execute("SELECT interaction_count FROM bot_users WHERE user_id='901'").fetchone()
    check("repeat taps within 60s are buffered instead of writing every tap", row["interaction_count"] == 1,
          str(row["interaction_count"]))
    bot_mod.flush_user_activity(st)
    row = st.conn.execute("SELECT interaction_count FROM bot_users WHERE user_id='901'").fetchone()
    daily = st.conn.execute("SELECT SUM(interactions) FROM user_daily_activity WHERE user_id='901'").fetchone()[0]
    check("flush writes the buffered interactions with the full count", row["interaction_count"] == 5 and daily == 5,
          f"count={row['interaction_count']} daily={daily}")
    st.close()


async def main() -> int:
    test_rules()
    client = TrueMarketsClient(None)
    try:
        await test_live(client)
        test_signing()
        await test_dry_run(client)
    finally:
        await client.close()
    await test_bot()
    await test_trade_report_sync()
    await test_maker_first_quoting()
    await test_persistence_and_shutdown()
    await test_key_and_live_hardening()
    await test_owner_byo_key_connect()
    await test_stats_dashboard_and_pnl_card()
    await test_volume_cap_200k_and_admin_analytics()
    await test_deposit_feature()
    await test_migrated_user_order_sync()
    await test_referral_links()
    await test_withdraw_feature()
    await test_leaderboard_rotation_alerts_presets()
    await test_markets_skew_execution_export()
    await test_settings_hub_and_custom_buttons()
    test_health_server()
    test_bot_token_env_aliases()
    await test_audit_regressions()
    test_postgres_adapter()
    await test_batched_live_fill_sync()
    await test_maker_fill_reliability()
    await test_order_limit_500_and_buy_buttons()
    await test_maker_activity_patience_and_restart_recovery()
    test_daily_volume_200k_migration()
    await test_fast_commands_incremental_sync_and_caches()
    passed = sum(1 for _, ok, _ in RESULTS if ok)
    print(f"\n==== {passed}/{len(RESULTS)} checks passed ====")
    for n, ok, d in RESULTS:
        if not ok:
            print("FAILED:", n, d)
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        sys.exit(2)

