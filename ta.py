#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
تحليل فني مشترك لمحمد 4 ومحمد 5 — مكتبات قياسية فقط.
بيحسب: EMA20/50/200، RSI، MACD، ATR، حجم التداول، القرب من أعلى قمة، وترند 1H.
وبيدي تقييم من 100 + أولوية + أسباب مختصرة.
"""

import math

# عملات مستقرة / عملات ورقية — مش فرص تداول
EXCLUDED_BASES = {
    "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "USDS", "XUSD",
    "USD1", "RWUSD", "USDE", "EUR", "GBP", "AEUR", "PAXG", "USDT",
}


def is_plain_usdt(symbol):
    if not symbol.endswith("USDT"):
        return False
    base = symbol[:-4]
    return base not in EXCLUDED_BASES


def ema_series(values, period):
    if not values:
        return []
    k = 2.0 / (period + 1.0)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def ema(values, period):
    s = ema_series(values, period)
    return s[-1] if s else 0.0


def rsi(closes, period=14):
    if len(closes) < period + 1:
        return 50.0
    gains = 0.0
    losses = 0.0
    for i in range(len(closes) - period, len(closes)):
        d = closes[i] - closes[i - 1]
        if d >= 0:
            gains += d
        else:
            losses -= d
    if losses == 0:
        return 100.0
    rs = (gains / period) / (losses / period)
    return 100.0 - 100.0 / (1.0 + rs)


def atr(highs, lows, closes, period=14):
    n = min(len(highs), len(lows), len(closes))
    if n < period + 1:
        return 0.0
    trs = []
    for i in range(n - period, n):
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        )
        trs.append(tr)
    return sum(trs) / len(trs)


def macd(closes):
    if len(closes) < 35:
        return 0.0, 0.0, 0.0, 0.0
    e12 = ema_series(closes, 12)
    e26 = ema_series(closes, 26)
    line = [a - b for a, b in zip(e12, e26)]
    sig = ema_series(line, 9)
    hist = [a - b for a, b in zip(line, sig)]
    prev_hist = hist[-2] if len(hist) > 1 else 0.0
    return line[-1], sig[-1], hist[-1], prev_hist


def priority_label(score):
    if score >= 70:
        return "عالية", "⭐⭐⭐"
    if score >= 50:
        return "متوسطة", "⭐⭐"
    if score >= 30:
        return "منخفضة", "⭐"
    return "ضعيفة", ""


def fmt_price(p):
    try:
        p = float(p)
    except Exception:
        return "-"
    if p >= 1000:
        return f"{p:,.2f}"
    if p >= 1:
        return f"{p:.4f}".rstrip("0").rstrip(".")
    return f"{p:.8f}".rstrip("0").rstrip(".")


def _rows_to_series(rows):
    closes = [float(k[4]) for k in rows]
    highs = [float(k[2]) for k in rows]
    lows = [float(k[3]) for k in rows]
    vols = [float(k[7]) for k in rows]
    return closes, highs, lows, vols


def technical_score(daily, h1=None):
    """تقييم صعود محتمل من 100 بناءً على آخر شموع مقفولة."""
    if not daily or len(daily) < 60:
        return None

    closes, highs, lows, vols = _rows_to_series(daily)
    c = closes[-1]
    e20 = ema(closes, 20)
    e50 = ema(closes, 50)
    e200 = ema(closes, 200) if len(closes) >= 200 else ema(closes, len(closes))
    r = rsi(closes)
    ml, ms, mh, mph = macd(closes)
    a = atr(highs, lows, closes)
    avg_vol = sum(vols[-20:]) / min(20, len(vols)) if vols else 0.0
    vol_ratio = (vols[-1] / avg_vol) if avg_vol > 0 else 1.0
    hi20 = max(highs[-20:])
    hi50 = max(highs[-50:]) if len(highs) >= 50 else max(highs)

    score = 0
    reasons = []

    # --- الترند (35)
    if c > e20:
        score += 8
        reasons.append("فوق EMA20")
    if c > e50:
        score += 8
        reasons.append("فوق EMA50")
    if e20 > e50:
        score += 8
        reasons.append("EMA20 > EMA50")
    if e50 > e200:
        score += 6
        reasons.append("ترند صاعد طويل")
    if c > hi20 * 0.98:
        score += 5
        reasons.append("قريب من أعلى 20 يوم")

    # --- 1H
    h1_trend = None
    if h1 and len(h1) >= 60:
        hc, hh, hl, hv = _rows_to_series(h1)
        e50h = ema(hc, 50)
        e200h = ema(hc, 200) if len(hc) >= 200 else ema(hc, len(hc))
        h1_trend = "صاعد" if e50h > e200h else "هابط"
        if hc[-1] > e50h and e50h > e200h:
            score += 5
            reasons.append("1H صاعد")

    # --- الزخم (25)
    if 50 <= r <= 70:
        score += 12
        reasons.append(f"RSI {r:.0f} صحي")
    elif 40 <= r < 50:
        score += 5
        reasons.append(f"RSI {r:.0f}")
    elif 70 < r <= 78:
        score += 4
        reasons.append(f"RSI {r:.0f} قوي")
    elif r > 78:
        score -= 5

    if ml > ms and mh > 0:
        score += 8
        reasons.append("MACD إيجابي")
        if mh > mph:
            score += 3
            reasons.append("زخم MACD بيزيد")
    if ml > 0:
        score += 2

    # --- الحجم (15)
    if vol_ratio >= 2.0:
        score += 15
        reasons.append(f"فوليوم {vol_ratio:.1f}x")
    elif vol_ratio >= 1.5:
        score += 10
        reasons.append(f"فوليوم {vol_ratio:.1f}x")
    elif vol_ratio >= 1.1:
        score += 5

    # --- البنية (20)
    if c > hi20:
        score += 5
        reasons.append("اختراق أعلى 20 يوم")
    if c > hi50:
        score += 5
        reasons.append("اختراق أعلى 50 يوم")
    if c > closes[-2]:
        score += 5

    score = max(0, min(100, int(round(score))))
    level, stars = priority_label(score)

    return {
        "score": score,
        "priority": level,
        "stars": stars,
        "reasons": reasons[:6],
        "rsi": round(r, 1),
        "macd_hist": round(mh, 8),
        "macd_up": bool(ml > ms and mh > 0),
        "vol_ratio": round(vol_ratio, 2),
        "atr": a,
        "atr_pct": round((a / c) * 100, 2) if c else 0.0,
        "ema20": e20,
        "ema50": e50,
        "ema200": e200,
        "hi20": hi20,
        "hi50": hi50,
        "h1_trend": h1_trend,
    }


def quick_summary(ta):
    if not ta:
        return "تحليل فني: غير متاح"
    reasons = " | ".join(ta["reasons"][:4]) if ta["reasons"] else "إشارات محدودة"
    return f"تقييم {ta['score']}/100 {ta['stars']} — {reasons}"
