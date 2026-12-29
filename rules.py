"""True Markets CeFi exchange order rules: tick size, lot size, $1 minimum, price bands.

Source: https://docs.truemarkets.co/documentation/increment-sizes/ and
https://docs.truemarkets.co/documentation/price-bands/
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP

D = Decimal

MIN_NOTIONAL = D("1.00")
DEFAULT_BAND_PCT = D("2.5")  # docs: "typically 2.5%"; can vary per asset


@dataclass(frozen=True)
class Bucket:
    bucket: int
    lower: Decimal
    upper: Decimal | None  # inclusive upper bound; None = infinity
    tick: Decimal
    lot: Decimal


BUCKETS: list[Bucket] = [
    Bucket(1, D("500000"), None, D("1"), D("0.0000001")),
    Bucket(2, D("100000"), D("499999.5"), D("0.5"), D("0.000001")),
    Bucket(3, D("10000"), D("99999.9"), D("0.1"), D("0.00001")),
    Bucket(4, D("1000"), D("9999.99"), D("0.01"), D("0.0001")),
    Bucket(5, D("10"), D("999.999"), D("0.001"), D("0.001")),
    Bucket(6, D("0.1"), D("9.9999"), D("0.0001"), D("0.1")),
    Bucket(7, D("0.001"), D("0.099999"), D("0.000001"), D("10")),
    Bucket(8, D("0.00001"), D("0.00009999"), D("0.00000001"), D("1000")),
    Bucket(9, D("0"), D("0.0000099999"), D("0.0000000001"), D("100000")),
]


class RuleError(ValueError):
    pass


def bucket_for(price: Decimal) -> Bucket:
    price = D(price)
    if price <= 0:
        raise RuleError("price must be positive")
    for b in BUCKETS:
        if price >= b.lower and (b.upper is None or price <= b.upper):
            return b
    # Price sits in a gap between bucket bounds: use the bucket of the lower bound below it.
    for b in BUCKETS:
        if price >= b.lower:
            return b
    return BUCKETS[-1]


def _is_multiple(value: Decimal, step: Decimal) -> bool:
    q = value / step
    return q == q.to_integral_value()


def round_price(price: Decimal, side: str = "nearest") -> Decimal:
    """Round a price to a valid tick. side: 'buy' rounds down, 'sell' rounds up, else nearest."""
    price = D(price)
    mode = ROUND_FLOOR if side == "buy" else (ROUND_CEILING if side == "sell" else ROUND_HALF_UP)
    rounded = price
    for _ in range(3):  # re-evaluate if rounding crosses a bucket boundary
        tick = bucket_for(rounded).tick
        new = (price / tick).to_integral_value(rounding=mode) * tick
        if new <= 0:
            new = tick
        if new == rounded and bucket_for(new).tick == tick:
            break
        rounded = new
        if bucket_for(rounded).tick == tick:
            break
    return rounded


def round_qty(qty: Decimal, price: Decimal, mode: str = "floor") -> Decimal:
    """Round a base quantity to a valid lot size for the price's bucket."""
    qty = D(qty)
    lot = bucket_for(D(price)).lot
    m = ROUND_FLOOR if mode == "floor" else (ROUND_CEILING if mode == "ceil" else ROUND_HALF_UP)
    return (qty / lot).to_integral_value(rounding=m) * lot


def fmt(value: Decimal) -> str:
    """Decimal -> plain string without exponent or trailing zeros."""
    s = format(D(value).normalize(), "f")
    return s


def price_band(ref_price: Decimal, band_pct: Decimal = DEFAULT_BAND_PCT) -> tuple[Decimal, Decimal]:
    ref = D(ref_price)
    return ref * (1 - D(band_pct) / 100), ref * (1 + D(band_pct) / 100)


def validate_order(price: Decimal | None, qty: Decimal, side: str, ref_price: Decimal | None = None,
                   band_pct: Decimal = DEFAULT_BAND_PCT, order_type: str = "limit") -> list[str]:
    """Return a list of rule violations (empty = OK)."""
    problems: list[str] = []
    qty = D(qty)
    if qty <= 0:
        problems.append("quantity must be positive")
    px = D(price) if price is not None else (D(ref_price) if ref_price is not None else None)
    if px is None or px <= 0:
        problems.append("no valid price to value the order")
        return problems
    b = bucket_for(px)
    if order_type == "limit" and price is not None and not _is_multiple(D(price), b.tick):
        problems.append("price " + fmt(D(price)) + " is not a multiple of tick " + fmt(b.tick))
    if qty > 0 and not _is_multiple(qty, b.lot):
        problems.append("quantity " + fmt(qty) + " is not a multiple of lot " + fmt(b.lot))
    if qty * px < MIN_NOTIONAL:
        problems.append("order value $" + fmt((qty * px).quantize(D('0.0001'))) + " is below the $1.00 minimum")
    # Price bands apply to orders that execute on arrival; passive resting orders are exempt.
    if ref_price is not None and D(ref_price) > 0 and (price is not None or order_type == "market"):
        ref = D(ref_price)
        p = D(price) if price is not None else ref
        aggressive = order_type == "market" or (side == "buy" and p >= ref) or (side == "sell" and p <= ref)
        if aggressive:
            lo, hi = price_band(ref, band_pct)
            if p < lo or p > hi:
                problems.append("price " + fmt(p) + " is outside the " + fmt(D(band_pct)) + "% band around " + fmt(ref))
    return problems


def size_from_usd(usd: Decimal, price: Decimal) -> Decimal:
    """Largest lot-valid base quantity whose value is <= usd."""
    return round_qty(D(usd) / D(price), D(price), "floor")


def maker_price(
    side: str,
    bid: Decimal | None,
    ask: Decimal | None,
    ref: Decimal,
    spread_ticks: int = 0,
    improve_ticks: int = 0,
) -> Decimal:
    """Compute a passive post-only-style limit price that rests on the book without crossing.

    - Buy: rests at best bid (or up to improve_ticks inside when spread >= 2 ticks and
      spread_ticks == 0), always strictly below best ask when ask is known.
    - Sell: rests at best ask (or up to improve_ticks inside when spread >= 2 ticks and
      spread_ticks == 0), always strictly above best bid when bid is known.
    Always returns a positive tick-valid price.
    """
    side = side.lower()
    if side not in ("buy", "sell"):
        raise RuleError(f"side must be buy or sell, got {side!r}")
    ref = D(ref)
    bid_d = D(bid) if bid is not None and D(bid) > 0 else None
    ask_d = D(ask) if ask is not None and D(ask) > 0 else None
    imp = max(0, int(improve_ticks))

    if side == "buy":
        if bid_d is not None:
            px = round_price(bid_d, "buy")
            if spread_ticks == 0 and imp > 0 and ask_d is not None:
                tick = bucket_for(px).tick
                if ask_d - px >= tick * 2:
                    max_passive = round_price(ask_d - tick, "buy")
                    if max_passive >= ask_d:
                        max_passive = ask_d - tick
                    improved = round_price(px + tick * imp, "buy")
                    if improved < ask_d and improved <= max_passive and improved > px:
                        px = improved
                    elif max_passive < ask_d and max_passive > px:
                        px = max_passive
        elif ask_d is not None:
            tick = bucket_for(ask_d).tick
            px = round_price(max(ask_d - tick, tick), "buy")
        else:
            tick = bucket_for(ref).tick
            px = round_price(max(ref - tick, tick), "buy")
        if ask_d is not None and px >= ask_d:
            tick = bucket_for(ask_d).tick
            if ask_d > tick:
                candidate = round_price(ask_d - tick, "buy")
                if candidate >= ask_d:
                    candidate = ask_d - tick
                if candidate > 0:
                    px = round_price(candidate, "buy")
        if spread_ticks > 0:
            tick = bucket_for(px).tick
            stepped = px - tick * int(spread_ticks)
            if stepped > 0:
                px = round_price(stepped, "buy")
        return px

    # side == "sell"
    if ask_d is not None:
        px = round_price(ask_d, "sell")
        if spread_ticks == 0 and imp > 0 and bid_d is not None:
            tick = bucket_for(px).tick
            if px - bid_d >= tick * 2:
                min_passive = round_price(bid_d + tick, "sell")
                if min_passive <= bid_d:
                    min_passive = bid_d + tick
                improved = round_price(px - tick * imp, "sell")
                if improved > bid_d and improved >= min_passive and improved < px:
                    px = improved
                elif min_passive > bid_d and min_passive < px:
                    px = min_passive
    elif bid_d is not None:
        tick = bucket_for(bid_d).tick
        px = round_price(bid_d + tick, "sell")
    else:
        tick = bucket_for(ref).tick
        px = round_price(ref + tick, "sell")
    if bid_d is not None and px <= bid_d:
        tick = bucket_for(bid_d).tick
        candidate = round_price(bid_d + tick, "sell")
        if candidate <= bid_d:
            candidate = bid_d + tick
        px = round_price(candidate, "sell")
    if spread_ticks > 0:
        tick = bucket_for(px).tick
        px = round_price(px + tick * int(spread_ticks), "sell")
    return px


def compute_inventory_skew(
    base_value_usd: Decimal,
    quote_value_usd: Decimal,
    threshold: Decimal = D("0.15"),
    max_extra_ticks: int = 3,
) -> dict:
    """Compute inventory-aware maker quote skew from base vs quote USD values.

    - Target inventory ratio is 50/50 (base_ratio = 0.50, imbalance = 0.00).
    - Heavy base (imbalance >= threshold): back off bid (buy_extra_ticks = 1..max_extra_ticks)
      and tighten ask to best ask (sell_tighten=True, still strictly passive).
    - Heavy quote (imbalance <= -threshold): back off ask (sell_extra_ticks = 1..max_extra_ticks)
      and tighten bid to best bid (buy_tighten=True, still strictly passive).
    - Within +/- threshold: neutral (0 extra ticks, no tightening).
    """
    bv = max(D(base_value_usd), D(0))
    qv = max(D(quote_value_usd), D(0))
    total = bv + qv
    thr = max(D("0.01"), min(D(threshold), D("0.49")))
    max_t = max(1, int(max_extra_ticks))
    if total <= 0:
        return {
            "base_ratio": D("0.5"),
            "imbalance": D("0"),
            "bias": "neutral",
            "buy_extra_ticks": 0,
            "sell_extra_ticks": 0,
            "buy_tighten": False,
            "sell_tighten": False,
        }
    base_ratio = bv / total
    imbalance = base_ratio - D("0.5")
    if abs(imbalance) < thr:
        return {
            "base_ratio": base_ratio,
            "imbalance": imbalance,
            "bias": "neutral",
            "buy_extra_ticks": 0,
            "sell_extra_ticks": 0,
            "buy_tighten": False,
            "sell_tighten": False,
        }
    span = D("0.5") - thr
    excess = abs(imbalance) - thr
    frac = min(D(1), excess / span) if span > 0 else D(1)
    ticks = max(1, min(max_t, int((frac * D(max_t)).to_integral_value(rounding=ROUND_CEILING))))
    if imbalance > 0:
        return {
            "base_ratio": base_ratio,
            "imbalance": imbalance,
            "bias": "heavy_base",
            "buy_extra_ticks": ticks,
            "sell_extra_ticks": 0,
            "buy_tighten": False,
            "sell_tighten": True,
        }
    return {
        "base_ratio": base_ratio,
        "imbalance": imbalance,
        "bias": "heavy_quote",
        "buy_extra_ticks": 0,
        "sell_extra_ticks": ticks,
        "buy_tighten": True,
        "sell_tighten": False,
    }


def effective_maker_spread_ticks(
    side: str,
    base_spread_ticks: int = 0,
    skew: dict | None = None,
) -> int:
    """Effective passive offset ticks after applying inventory skew."""
    side_l = side.lower()
    if side_l not in ("buy", "sell"):
        raise RuleError(f"side must be buy or sell, got {side!r}")
    eff_ticks = max(0, int(base_spread_ticks))
    if skew:
        bias = skew.get("bias")
        if side_l == "buy":
            if bias == "heavy_base":
                eff_ticks = eff_ticks + max(0, int(skew.get("buy_extra_ticks") or 0))
            elif bias == "heavy_quote" and skew.get("buy_tighten"):
                eff_ticks = 0
        else:
            if bias == "heavy_quote":
                eff_ticks = eff_ticks + max(0, int(skew.get("sell_extra_ticks") or 0))
            elif bias == "heavy_base" and skew.get("sell_tighten"):
                eff_ticks = 0
    return eff_ticks


def skewed_maker_price(
    side: str,
    bid: Decimal | None,
    ask: Decimal | None,
    ref: Decimal,
    base_spread_ticks: int = 0,
    skew: dict | None = None,
    improve_ticks: int = 0,
) -> Decimal:
    """Compute a strictly passive maker price adjusted by inventory skew.

    Never crosses the opposite side of the book (buy < ask, sell > bid).
    """
    side_l = side.lower()
    eff_ticks = effective_maker_spread_ticks(side_l, base_spread_ticks, skew)
    eff_improve = max(0, int(improve_ticks)) if eff_ticks == 0 else 0
    return maker_price(side_l, bid, ask, ref, spread_ticks=eff_ticks, improve_ticks=eff_improve)


MAX_DAILY_VOLUME_CAP = D("200000")
DEFAULT_QUICK_SIZES: tuple[Decimal, ...] = (D("5"), D("10"), D("20"), D("30"), D("50"), D("100"))
QUICK_SIZE_PRESETS: dict[str, tuple[Decimal, ...]] = {
    "micro": (D("10"), D("25"), D("50"), D("100")),
    "standard": DEFAULT_QUICK_SIZES,
    "pro": (D("100"), D("250"), D("500"), D("1000")),
}


def validate_limit_value(name: str, value: Decimal) -> Decimal:
    """Validate a trading/risk limit name and USD value."""
    n = (name or "").strip().lower()
    if n not in ("max_order", "max_vol", "max_loss"):
        raise RuleError("limit must be one of max_order, max_vol, max_loss")
    v = D(value)
    if not v.is_finite() or v <= 0:
        raise RuleError("limit must be positive")
    if n == "max_order" and v < MIN_NOTIONAL:
        raise RuleError(f"Max order limit must be at least ${fmt(MIN_NOTIONAL)}.")
    if n == "max_vol" and v > MAX_DAILY_VOLUME_CAP:
        raise RuleError(f"Daily volume limit cannot exceed ${fmt(MAX_DAILY_VOLUME_CAP)}.")
    return v


def parse_quick_sizes(
    raw,
    *,
    min_usd: Decimal = MIN_NOTIONAL,
    max_usd: Decimal = MAX_DAILY_VOLUME_CAP,
    exact_count: int | None = None,
) -> list[Decimal]:
    """Parse and validate custom quick order-size USD amounts (e.g. '15, 40, 120, 300')."""
    if isinstance(raw, str):
        tokens = [t.strip().lstrip("$") for t in raw.replace(";", ",").replace("|", ",").replace(" ", ",").split(",") if t.strip()]
    elif isinstance(raw, (list, tuple)):
        tokens = [str(t).strip().lstrip("$") for t in raw if str(t).strip()]
    else:
        raise RuleError("Please enter 4 or 6 USD amounts separated by commas, e.g. 5, 10, 20, 30, 50, 100.")

    if exact_count is not None and len(tokens) != exact_count:
        raise RuleError(f"Please provide exactly {exact_count} USD amounts (e.g. 15, 40, 120, 300).")
    if exact_count is None and len(tokens) not in (4, 6):
        raise RuleError("Please provide 4 or 6 USD amounts (e.g. 5, 10, 20, 30, 50, 100).")
    count_label = str(exact_count) if exact_count is not None else "4 or 6"

    lo = D(min_usd)
    hi = D(max_usd)
    out: list[Decimal] = []
    seen: set[Decimal] = set()
    for tok in tokens:
        try:
            val = D(tok)
        except Exception as exc:
            raise RuleError(f"Invalid USD amount: {tok!r}") from exc
        if not val.is_finite() or val <= 0:
            raise RuleError(f"Amount must be positive: {tok!r}")
        if val < lo:
            raise RuleError(f"Each quick size must be at least ${fmt(lo)} (got ${fmt(val)}).")
        if val > hi:
            raise RuleError(f"Each quick size cannot exceed ${fmt(hi)} (got ${fmt(val)}).")
        norm = val.quantize(D("0.01")) if val != val.to_integral_value() else val.to_integral_value()
        if norm in seen:
            raise RuleError(f"Duplicate quick size amount: ${fmt(norm)}. Please use {count_label} distinct amounts.")
        seen.add(norm)
        out.append(norm)
    out.sort()
    return out
