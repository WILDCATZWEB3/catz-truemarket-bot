"""Shareable 1200x675 dark-mode P&L card (PNG) for True Markets trading stats.

Only aggregate trading performance is drawn, never private account identifiers.
"""
from __future__ import annotations

import io
import os
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageFont

W, H = 1200, 675

BG_TOP = (11, 15, 25)
BG_BOTTOM = (17, 24, 39)
PANEL = (23, 31, 48)
PANEL_EDGE = (40, 52, 76)
TEXT = (236, 241, 248)
MUTED = (148, 163, 184)
DIM = (100, 116, 139)
GREEN = (52, 211, 153)
GREEN_GLOW = (16, 185, 129)
RED = (251, 113, 133)
RED_GLOW = (225, 29, 72)
GOLD = (250, 204, 21)
CYAN = (34, 211, 238)

FONT_DIRS = [
    Path(__file__).resolve().parent / "fonts",
    Path("/usr/share/fonts/truetype/dejavu"),
    Path("/usr/share/fonts/dejavu"),
    Path("/usr/share/fonts/truetype/liberation"),
    Path("/usr/share/fonts/TTF"),
]
FONT_FILES = {
    "bold": ["DejaVuSans-Bold.ttf", "LiberationSans-Bold.ttf"],
    "regular": ["DejaVuSans.ttf", "LiberationSans-Regular.ttf"],
}


def _font(kind: str, size: int):
    for d in FONT_DIRS:
        for name in FONT_FILES[kind]:
            p = d / name
            if p.exists():
                try:
                    return ImageFont.truetype(str(p), size)
                except OSError:
                    continue
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def _d(v) -> Decimal:
    try:
        return Decimal(str(v if v is not None else 0))
    except Exception:  # noqa: BLE001
        return Decimal(0)


def fmt_usd_signed(v) -> str:
    x = _d(v).quantize(Decimal("0.01"))
    sign = "+" if x > 0 else ("-" if x < 0 else "")
    return f"{sign}${abs(x):,.2f}"


def fmt_usd(v) -> str:
    return f"${_d(v):,.2f}"


def fmt_per_1k(v) -> str:
    x = _d(v).quantize(Decimal("0.01"))
    sign = "+" if x > 0 else ("-" if x < 0 else "")
    return f"{sign}${abs(x):,.2f} / $1k"


def fmt_points(v) -> str:
    return f"{_d(v):,.0f}"


def _text_w(draw, text: str, font) -> int:
    l, _, r, _ = draw.textbbox((0, 0), text, font=font)
    return r - l


def _fit_font(draw, text: str, kind: str, size: int, max_w: int, min_size: int = 18):
    while size > min_size:
        f = _font(kind, size)
        if _text_w(draw, text, f) <= max_w:
            return f
        size -= 2
    return _font(kind, min_size)


def _pill(draw, x: int, y: int, text: str, font, fg, bg, outline=None, pad_x: int = 16, h: int = 38) -> int:
    w = _text_w(draw, text, font) + pad_x * 2
    draw.rounded_rectangle([x, y, x + w, y + h], radius=h // 2, fill=bg, outline=outline, width=2 if outline else 1)
    l, t, r, b = draw.textbbox((0, 0), text, font=font)
    draw.text((x + pad_x - l, y + (h - (b - t)) / 2 - t), text, font=font, fill=fg)
    return w


def _background(positive: bool) -> Image.Image:
    img = Image.new("RGB", (W, H), BG_TOP)
    px = img.load()
    for y in range(H):
        t = y / (H - 1)
        col = tuple(int(BG_TOP[i] + (BG_BOTTOM[i] - BG_TOP[i]) * t) for i in range(3))
        for x in range(W):
            px[x, y] = col
    glow = Image.new("RGB", (W, H), (0, 0, 0))
    gd = ImageDraw.Draw(glow)
    accent = GREEN_GLOW if positive else RED_GLOW
    gd.ellipse([-260, -300, 520, 380], fill=tuple(int(c * 0.42) for c in accent))
    gd.ellipse([820, 380, 1460, 960], fill=(70, 54, 4))
    gd.ellipse([700, -260, 1300, 200], fill=(8, 60, 80))
    glow = glow.filter(ImageFilter.GaussianBlur(120))
    return ImageChops.add(img, glow)


def render_pnl_card(stats: dict, timeframe_label: str, mode_label: str,
                    bot_handle: str = "@Truemarketautobot", now: datetime | None = None) -> bytes:
    """Render the P&L card and return PNG bytes (1200x675)."""
    pnl = _d(stats.get("realized_pnl"))
    positive = pnl >= 0
    accent = GREEN if positive else RED
    img = _background(positive)
    draw = ImageDraw.Draw(img)

    draw.rounded_rectangle([18, 18, W - 18, H - 18], radius=30, outline=(48, 60, 86), width=2)

    # ---- Header ----
    f_brand = _font("bold", 34)
    draw.text((60, 48), "TRUE MARKETS", font=f_brand, fill=TEXT)
    bw = _text_w(draw, "TRUE MARKETS", f_brand)
    draw.text((60 + bw + 16, 48), "x", font=f_brand, fill=DIM)
    xw = _text_w(draw, "x", f_brand)
    draw.text((60 + bw + 16 + xw + 16, 48), "CATZ BOT", font=f_brand, fill=CYAN)

    f_pill = _font("bold", 20)
    tf = (timeframe_label or "ALL-TIME").upper()
    mode = (mode_label or "").upper()
    pills = [(tf, TEXT, (30, 41, 59), (71, 85, 105))]
    if mode:
        live = mode.startswith("LIVE")
        pills.append((mode, (254, 226, 226) if live else (219, 234, 254),
                      (127, 29, 29) if live else (30, 58, 95), None))
    widths = [_text_w(draw, p[0], f_pill) + 32 for p in pills]
    x = W - 60 - sum(widths) - 12 * (len(pills) - 1)
    for (label, fg, bg, ol), w in zip(pills, widths):
        _pill(draw, x, 48, label, f_pill, fg, bg, ol)
        x += w + 12

    draw.line([(60, 112), (W - 60, 112)], fill=(40, 52, 76), width=2)

    # ---- Hero ----
    f_label = _font("bold", 20)
    draw.text((60, 140), "REALIZED P&L", font=f_label, fill=MUTED)
    pnl_text = fmt_usd_signed(pnl)
    f_hero = _fit_font(draw, pnl_text, "bold", 104, 600, 48)
    draw.text((58, 168), pnl_text, font=f_hero, fill=accent)
    bps = _d(stats.get("pnl_bps"))
    bps_sign = "+" if bps > 0 else ("-" if bps < 0 else "")
    sub = f"{bps_sign}{abs(bps):,.1f} bps of volume   ·   {fmt_per_1k(stats.get('pnl_per_1k'))} traded"
    if not stats.get("fills"):
        sub = "No completed fills in this period"
    draw.text((62, 292), sub, font=_font("regular", 22), fill=MUTED)

    # ---- Arena points block ----
    ax0, ay0, ax1, ay1 = 720, 132, W - 60, 330
    draw.rounded_rectangle([ax0, ay0, ax1, ay1], radius=24, fill=PANEL, outline=PANEL_EDGE, width=2)
    draw.text((ax0 + 30, ay0 + 22), "ARENA POINTS", font=f_label, fill=GOLD)
    pts_text = fmt_points(stats.get("points"))
    f_pts = _fit_font(draw, pts_text, "bold", 76, ax1 - ax0 - 130, 36)
    draw.text((ax0 + 28, ay0 + 52), pts_text, font=f_pts, fill=TEXT)
    pw = _text_w(draw, pts_text, f_pts)
    draw.text((ax0 + 28 + pw + 12, ay0 + 52 + (f_pts.size - 30)), "pts", font=_font("bold", 28), fill=MUTED)
    mk = f"3x maker {fmt_points(stats.get('maker_points'))}"
    tk = f"1x taker {fmt_points(stats.get('taker_points'))}"
    f_split = _font("bold", 22)
    draw.text((ax0 + 30, ay1 - 48), mk, font=f_split, fill=GOLD)
    mw = _text_w(draw, mk, f_split)
    draw.text((ax0 + 30 + mw + 22, ay1 - 48), tk, font=_font("regular", 22), fill=MUTED)

    # ---- Stat cards ----
    cards = [
        ("VOLUME", fmt_usd(stats.get("volume")), TEXT),
        ("MAKER RATIO", f"{_d(stats.get('maker_ratio')):,.1f}%", CYAN),
        ("NET / $1K VOL", fmt_usd_signed(stats.get("pnl_per_1k")), accent),
        ("FILLS", f"{int(stats.get('fills') or 0):,}", TEXT),
    ]
    gap = 18
    cw = (W - 120 - gap * 3) // 4
    cy0, cy1 = 356, 470
    for i, (label, value, col) in enumerate(cards):
        x0 = 60 + i * (cw + gap)
        draw.rounded_rectangle([x0, cy0, x0 + cw, cy1], radius=20, fill=PANEL, outline=PANEL_EDGE, width=2)
        draw.text((x0 + 22, cy0 + 18), label, font=_font("bold", 18), fill=MUTED)
        fv = _fit_font(draw, value, "bold", 40, cw - 44, 22)
        draw.text((x0 + 20, cy0 + 50), value, font=fv, fill=col)

    # ---- Top pairs ----
    py0, py1 = 490, 604
    draw.rounded_rectangle([60, py0, W - 60, py1], radius=20, fill=(18, 25, 40), outline=PANEL_EDGE, width=2)
    draw.text((82, py0 + 14), "TOP PAIRS", font=_font("bold", 17), fill=MUTED)
    pairs = list(stats.get("pairs") or [])[:3]
    if not pairs:
        msg = "No completed fills yet"
        fm = _font("regular", 26)
        draw.text(((W - _text_w(draw, msg, fm)) / 2, py0 + 52), msg, font=fm, fill=DIM)
    else:
        col_w = (W - 120 - 44) // 3
        for i, p in enumerate(pairs):
            x0 = 82 + i * col_w
            if i > 0:
                draw.line([(x0 - 16, py0 + 20), (x0 - 16, py1 - 20)], fill=PANEL_EDGE, width=2)
            sym = str(p.get("symbol", "?"))
            draw.text((x0, py0 + 42), sym, font=_font("bold", 28), fill=TEXT)
            ppnl = _d(p.get("realized_pnl"))
            pc = GREEN if ppnl >= 0 else RED
            pt = fmt_usd_signed(ppnl)
            fp = _font("bold", 24)
            draw.text((x0 + col_w - 40 - _text_w(draw, pt, fp), py0 + 46), pt, font=fp, fill=pc)
            detail = f"{fmt_usd(p.get('volume'))} vol  ·  {_d(p.get('maker_ratio')):,.0f}% maker"
            draw.text((x0, py0 + 80), detail, font=_font("regular", 19), fill=MUTED)

    # ---- Footer ----
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    draw.text((60, H - 56), f"Generated {ts}", font=_font("regular", 19), fill=DIM)
    fb = _font("bold", 20)
    draw.text((W - 60 - _text_w(draw, bot_handle, fb), H - 57), bot_handle, font=fb, fill=CYAN)

    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    return buf.getvalue()
