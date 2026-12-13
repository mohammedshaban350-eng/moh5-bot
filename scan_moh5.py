#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
استراتيجية محمد 5 — دمج SMC-LSR مع استراتيجية محمد 4
=====================================================

المرحلة 1 — فلتر يومي (1D):
  الوضع الافتراضي high: آخر شمعة يومية مقفولة صعودية و Close > هاي الشمعة السابقة
  الوضع full4: شروط محمد 4 كاملة (فوق الهاي + Open تحت جسم السابقة + كسر اللو)

المرحلة 2 — إعادة اختبار على 5 دقائق (LSR):
  - قمة بيفوت مؤكدة: 20 شمعة على الشمال + 20 شمعة على اليمين
  - القمة أعلى من القمة السابقة (HH)
  - القاع اللي كوّن القمة = آخر Swing Low (20/20) بين القمة السابقة والقمة الجديدة
  - بعد القمة، السعر يرجع للقاع ويكسره بالذيل: Low < القاع
  - الذيل السفلي >= 2/3 من طول الشمعة، والإغلاق يرجع فوق القاع
  - فلاتر SMC: القاع المسحوب قريب (<= 2%) + كسر سطحي (<= 0.6%) + جسم الشمعة فوق القاع

التنبيه: رسالة تليجرام منفصلة لكل عملة لحظة إغلاق شمعة السحب.
+ فيو البيتكوين في كل تنبيه.

بيانات: https://data-api.binance.vision  (شغال من سيرفرات GitHub)
"""

import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

import ta

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

BASE_URL = os.environ.get("BINANCE_BASE", "https://data-api.binance.vision")
USER_AGENT = "moh5-scan/1.0"
WATCH_FILE = "moh5_watchlist.json"
LOG_FILE = "moh5_run.log"
MAX_WORKERS = int(os.environ.get("MOH5_WORKERS", "8"))

PIVOT_LEFT = 20
PIVOT_RIGHT = 20
WICK_RATIO = 2.0 / 3.0
MAX_SWEEP_AGE_MIN = 10          # التنبيه فقط لو شمعة السحب قفلت خلال آخر 10 دقايق
MAX_PIVOT_AGE_MIN = 24 * 60     # القمة لازم تكون خلال آخر 24 ساعة
KLINE_5M_LIMIT = 500

BTC_FILTER = os.environ.get("MOH5_BTC_FILTER", "off").strip().lower() in ("1", "on", "true", "yes")
MIN_SCORE = int(os.environ.get("MOH5_MIN_SCORE", "0") or 0)  # أقل تقييم فني مقبول للتنبيه

# --- فلاتر SMC / سحب السيولة ---
MAX_ORIGIN_DIST_PCT = float(os.environ.get("MOH5_MAX_ORIGIN_DIST_PCT", "2.0"))   # القاع لازم يكون قريب من السعر
MAX_SWEEP_DEPTH_PCT = float(os.environ.get("MOH5_MAX_SWEEP_DEPTH_PCT", "0.6"))   # كسر عميق = انهيار مش سحب سيولة
REQUIRE_BULLISH_SWEEP = os.environ.get("MOH5_REQUIRE_BULLISH_SWEEP", "off").strip().lower() in ("1", "on", "true", "yes")


# ---------------------------------------------------------------- helpers
def log(msg):
    line = f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def http_json(path, retries=4, timeout=25):
    url = BASE_URL + path
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (418, 429) or 500 <= e.code < 600:
                time.sleep(2 + attempt * 3)
                continue
            raise
        except Exception as e:
            last_err = e
            time.sleep(1 + attempt * 2)
    raise last_err


def get_symbols():
    info = http_json("/api/v3/exchangeInfo")
    symbols = [
        s["symbol"]
        for s in info.get("symbols", [])
        if s.get("status") == "TRADING"
        and s.get("isSpotTradingAllowed") is True
        and s.get("quoteAsset") == "USDT"
        and ta.is_plain_usdt(s["symbol"])
    ]
    return sorted(symbols)


def get_klines(symbol, interval, limit):
    return http_json(
        "/api/v3/klines?"
        + urllib.parse.urlencode({"symbol": symbol, "interval": interval, "limit": limit})
    )


def closed_only(rows, now_ms):
    return [k for k in rows if int(k[6]) < now_ms]


def fnum(v):
    try:
        return float(v)
    except Exception:
        return 0.0


def ema(values, period):
    if not values:
        return 0.0
    k = 2.0 / (period + 1.0)
    out = values[0]
    for v in values[1:]:
        out = v * k + out * (1 - k)
    return out


# ---------------------------------------------------------------- daily filter
def daily_check(symbol, now_ms, mode="high"):
    """فلتر الديلي: high = إغلاق فوق هاي السابقة (الافتراضي) | full4 = شروط محمد 4 كاملة."""
    try:
        rows = closed_only(get_klines(symbol, "1d", 5), now_ms)
        if len(rows) < 2:
            return None
        prev, last = rows[-2], rows[-1]
        po, ph, pl, pc = fnum(prev[1]), fnum(prev[2]), fnum(prev[3]), fnum(prev[4])
        o, h, l, c = fnum(last[1]), fnum(last[2]), fnum(last[3]), fnum(last[4])
        if o <= 0 or po <= 0:
            return None

        bullish = c > o
        open_below_body = o <= min(po, pc)
        close_above_high = c > ph
        swept_low = l < pl

        if mode == "full4":
            ok = bullish and open_below_body and close_above_high and swept_low
        else:
            ok = bullish and close_above_high
        if not ok:
            return None

        candle_date = datetime.fromtimestamp(int(last[0]) / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        return {
            "symbol": symbol,
            "candle_date": candle_date,
            "close": c,
            "prev_high": ph,
            "prev_low": pl,
            "prev_body_bottom": min(po, pc),
            "change_pct": round(((c - o) / o) * 100, 2),
            "quote_volume": fnum(last[7]),
            "swept_prev_low": swept_low,
            "open_below_body": open_below_body,
        }
    except Exception as e:
        log(f"WARN daily {symbol}: {e}")
        return None


# ------------------------------------------------------------- تحليل فني / خطة
def make_plan(entry, swing_low, atr_val):
    """خطة تداول بسيطة: ستوب تحت القاع، هدف1/هدف2 بمضاعفات ATR مع R:R."""
    if entry <= 0:
        return {}
    a = atr_val if atr_val > 0 else entry * 0.02
    a = min(a, entry * 0.08)  # سقف 8% عشان الستوب ما يبقاش بعيد بشكل غير منطقي
    stop = min(swing_low, entry - 1.0 * a) * 0.998 if swing_low > 0 else entry - 1.5 * a
    if stop >= entry:
        stop = entry - 1.5 * a
    risk = entry - stop
    tp1 = entry + 2.0 * a
    tp2 = entry + 4.0 * a
    rr = ((tp1 - entry) / risk) if risk > 0 else 0.0
    return {
        "entry": round(entry, 10),
        "stop": round(stop, 10),
        "tp1": round(tp1, 10),
        "tp2": round(tp2, 10),
        "rr": round(rr, 2),
        "risk_pct": round((risk / entry) * 100, 2) if entry else 0.0,
    }


def make_plan_5m(entry, sweep_low, origin_low, pivot_high):
    """خطة إشارة 5m: الستوب تحت ذيل شمعة السحب، والهدف الأول القمة السابقة."""
    if entry <= 0:
        return {}
    stop = min(sweep_low, origin_low) * 0.997
    if stop >= entry:
        stop = entry * 0.985
    risk = entry - stop
    tp1 = pivot_high if pivot_high > entry * 1.005 else entry + 2.0 * risk
    tp2 = entry + 2.0 * (tp1 - entry)
    rr = ((tp1 - entry) / risk) if risk > 0 else 0.0
    return {
        "entry": round(entry, 10),
        "stop": round(stop, 10),
        "tp1": round(tp1, 10),
        "tp2": round(tp2, 10),
        "rr": round(rr, 2),
        "risk_pct": round((risk / entry) * 100, 2) if entry else 0.0,
    }


def enrich_daily(item, now_ms=None):
    """تقييم فني (0-100) + أولوية + دخول/ستوب/أهداف لكل عملة في قائمة الديلي."""
    now_ms = now_ms or int(time.time() * 1000)
    symbol = item["symbol"]
    item.setdefault("ta_score", 0)
    item.setdefault("ta_stars", "")
    item.setdefault("ta_priority", "-")
    item.setdefault("ta_reasons", "")
    try:
        daily = closed_only(get_klines(symbol, "1d", 210), now_ms)
        h1 = closed_only(get_klines(symbol, "1h", 210), now_ms)
        info = ta.technical_score(daily, h1)
        if not info:
            return item
        plan = make_plan(
            fnum(daily[-1][4]), fnum(daily[-1][3]), info.get("atr", 0.0)
        )
        item.update(
            {
                "ta_score": info["score"],
                "ta_stars": info["stars"],
                "ta_priority": info["priority"],
                "ta_reasons": " | ".join(info["reasons"][:4]),
                "rsi": info["rsi"],
                "atr": round(info["atr"], 10),
                "atr_pct": info["atr_pct"],
                "ema20": round(info["ema20"], 10),
                "ema50": round(info["ema50"], 10),
                "h1_trend": info["h1_trend"],
            }
        )
        item.update(plan)
    except Exception as e:
        log(f"WARN ta {symbol}: {e}")
    return item


def build_watchlist(symbols=None, mode="high"):
    now_ms = int(time.time() * 1000)
    if symbols is None:
        symbols = get_symbols()
    log(f"DAILY_SCAN_START symbols={len(symbols)} mode={mode}")

    items = []
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(daily_check, s, now_ms, mode): s for s in symbols}
        for fut in as_completed(futures):
            done += 1
            res = fut.result()
            if res:
                items.append(res)
            if done % 100 == 0:
                log(f"DAILY_PROGRESS {done}/{len(symbols)} passed={len(items)}")

    log(f"DAILY_PASSED count={len(items)} → تحليل فني وأولويات")
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        list(pool.map(lambda it: enrich_daily(it, now_ms), items))

    items.sort(
        key=lambda x: (x.get("ta_score", 0), x["quote_volume"]), reverse=True
    )
    candle_date = items[0]["candle_date"] if items else ""

    data = {
        "schema": 2,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "candle_date": candle_date,
        "mode": mode,
        "count": len(items),
        "symbols": items,
    }
    with open(WATCH_FILE, "w", encoding="utf-8-sig") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    log(f"WATCHLIST_SAVED count={len(items)} candle={candle_date} file={WATCH_FILE}")
    for it in items[:30]:
        log(
            f"WATCH: {it['symbol']} close={it['close']:g} prevHigh={it['prev_high']:g} "
            f"chg={it['change_pct']:+.2f}% score={it.get('ta_score',0)} "
            f"entry={it.get('entry',0):g} stop={it.get('stop',0):g}"
        )
    return data


def load_watchlist():
    if not os.path.exists(WATCH_FILE):
        return None
    try:
        with open(WATCH_FILE, "r", encoding="utf-8-sig") as f:
            return json.load(f)
    except Exception:
        return None


# ---------------------------------------------------------------- pivots
def find_pivots(highs, lows, left, right):
    n = len(highs)
    ph, pl = [], []
    for i in range(left, n - right):
        win_h = highs[i - left:i + right + 1]
        win_l = lows[i - left:i + right + 1]
        if highs[i] == max(win_h) and highs[i] > max(highs[i - left:i]):
            ph.append(i)
        if lows[i] == min(win_l) and lows[i] < min(lows[i - left:i]):
            pl.append(i)
    return ph, pl


def scan_live_symbol(item, now_ms, max_age_min, pivot_left, pivot_right, max_origin_dist_pct=None, max_sweep_depth_pct=None):
    symbol = item["symbol"]
    max_origin_dist_pct = MAX_ORIGIN_DIST_PCT if max_origin_dist_pct is None else max_origin_dist_pct
    max_sweep_depth_pct = MAX_SWEEP_DEPTH_PCT if max_sweep_depth_pct is None else max_sweep_depth_pct
    try:
        rows = closed_only(get_klines(symbol, "5m", KLINE_5M_LIMIT), now_ms)
        if len(rows) < pivot_left + pivot_right + 5:
            return None

        highs = [fnum(k[2]) for k in rows]
        lows = [fnum(k[3]) for k in rows]
        ph, pls = find_pivots(highs, lows, pivot_left, pivot_right)
        if len(ph) < 2:
            return None

        i = ph[-1]
        prev_i = ph[-2]
        if highs[i] <= highs[prev_i]:
            return None  # مش قمة أعلى (HH)

        pivot_time = int(rows[i][0])
        pivot_age_min = (now_ms - int(rows[i][6])) / 60000.0
        if pivot_age_min > MAX_PIVOT_AGE_MIN:
            return None

        # القاع اللي كوّن القمة = آخر Swing Low بين القمة السابقة والقمة الجديدة
        candidates = [k for k in pls if prev_i < k < i]
        if candidates:
            origin_idx = candidates[-1]
        else:
            start = max(0, i - pivot_left * 2)
            seg = list(range(start, i))
            if not seg:
                return None
            origin_idx = min(seg, key=lambda x: lows[x])
        origin_low = lows[origin_idx]

        # ندوّر من الأحدث للأقدم على آخر شمعة سحب تحقق شروط SMC كلها
        sweep_idx = None
        skip_reason = "no sweep"
        for m in range(len(rows) - 1, i, -1):
            o, h, l, c = fnum(rows[m][1]), fnum(rows[m][2]), fnum(rows[m][3]), fnum(rows[m][4])
            rng = h - l
            if rng <= 0:
                continue
            wick = min(o, c) - l
            if not (l < origin_low and (wick / rng) >= WICK_RATIO and c > origin_low):
                continue

            origin_dist_pct = ((c - origin_low) / origin_low) * 100 if origin_low > 0 else 999.0
            sweep_depth_pct = ((origin_low - l) / origin_low) * 100 if origin_low > 0 else 999.0

            if origin_dist_pct > max_origin_dist_pct:
                skip_reason = f"origin far {origin_dist_pct:.2f}%"
                continue
            if sweep_depth_pct > max_sweep_depth_pct:
                skip_reason = f"sweep too deep {sweep_depth_pct:.2f}%"
                continue
            if min(o, c) <= origin_low:
                skip_reason = "body below origin low"
                continue
            if REQUIRE_BULLISH_SWEEP and c <= o:
                skip_reason = "sweep not bullish"
                continue

            sweep_idx = m
            break

        if sweep_idx is None:
            if skip_reason != "no sweep":
                log(f"SKIP {symbol} {skip_reason}")
            return None

        sweep_age_min = (now_ms - int(rows[sweep_idx][6])) / 60000.0
        if sweep_age_min > max_age_min:
            return None

        k = rows[sweep_idx]
        o, h, l, c = fnum(k[1]), fnum(k[2]), fnum(k[3]), fnum(k[4])
        rng = h - l
        wick_ratio = ((min(o, c) - l) / rng) if rng > 0 else 0.0
        origin_dist_pct = ((c - origin_low) / origin_low) * 100 if origin_low > 0 else 0.0
        sweep_depth_pct = ((origin_low - l) / origin_low) * 100 if origin_low > 0 else 0.0

        # خطة 5m مبنية على بنية الشارت: ستوب تحت الذيل، والهدف الأول القمة
        plan = make_plan_5m(c, l, origin_low, highs[i])

        return {
            "symbol": symbol,
            "interval": "5m",
            "pivot_high": highs[i],
            "pivot_time_utc": datetime.fromtimestamp(pivot_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "pivot_age_min": round(pivot_age_min, 1),
            "origin_low": origin_low,
            "origin_time_utc": datetime.fromtimestamp(int(rows[origin_idx][0]) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "sweep_time_utc": datetime.fromtimestamp(int(k[0]) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "sweep_age_min": round(sweep_age_min, 1),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "wick_ratio": round(wick_ratio * 100, 1),
            "origin_dist_pct": round(origin_dist_pct, 2),
            "sweep_depth_pct": round(sweep_depth_pct, 2),
            "drop_from_pivot_pct": round(((highs[i] - c) / highs[i]) * 100, 2) if highs[i] else 0.0,
            "quote_volume": fnum(k[7]),
            "ta_score": item.get("ta_score", 0),
            "ta_stars": item.get("ta_stars", ""),
            "ta_priority": item.get("ta_priority", "-"),
            "ta_reasons": item.get("ta_reasons", ""),
            "plan": plan,
            "daily": item,
        }
    except Exception as e:
        log(f"WARN live {symbol}: {e}")
        return None


# ---------------------------------------------------------------- BTC view
def btc_view():
    now_ms = int(time.time() * 1000)
    try:
        d = closed_only(get_klines("BTCUSDT", "1d", 210), now_ms)
        h1 = closed_only(get_klines("BTCUSDT", "1h", 210), now_ms)
        m5 = closed_only(get_klines("BTCUSDT", "5m", 25), now_ms)

        d_close = [fnum(k[4]) for k in d]
        h1_close = [fnum(k[4]) for k in h1]
        m5_close = [fnum(k[4]) for k in m5]

        price = m5_close[-1] if m5_close else (h1_close[-1] if h1_close else 0.0)
        ema50d = ema(d_close, 50)
        ema50h = ema(h1_close, 50)
        ema200h = ema(h1_close, 200)

        d_chg = ((d_close[-1] - d_close[-2]) / d_close[-2] * 100) if len(d_close) >= 2 and d_close[-2] else 0.0
        h1_chg = ((h1_close[-1] - h1_close[-2]) / h1_close[-2] * 100) if len(h1_close) >= 2 and h1_close[-2] else 0.0
        m5_chg = ((m5_close[-1] - m5_close[-13]) / m5_close[-13] * 100) if len(m5_close) >= 13 and m5_close[-13] else 0.0

        trend_1h = "صاعد" if ema50h > ema200h else "هابط"
        above_daily = d_close[-1] > ema50d if d_close else False
        bearish = ema50h < ema200h

        return {
            "price": price,
            "trend_1h": trend_1h,
            "bearish": bearish,
            "daily_above_ema50": above_daily,
            "daily_chg": round(d_chg, 2),
            "h1_chg": round(h1_chg, 2),
            "m5_chg_1h": round(m5_chg, 2),
        }
    except Exception as e:
        log(f"WARN btc: {e}")
        return None


def btc_line(v):
    if not v:
        return "₿ BTC: تعذر جلب البيانات"
    d_txt = "فوق EMA50" if v["daily_above_ema50"] else "تحت EMA50"
    return (
        f"₿ BTC: {v['price']:,.0f}$ | 1D {d_txt} ({v['daily_chg']:+.2f}%) | "
        f"1H {v['trend_1h']} | آخر ساعة {v['m5_chg_1h']:+.2f}%"
    )


# ---------------------------------------------------------------- telegram
def send_telegram(token, chat_id, text):
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = json.dumps(
        {"chat_id": str(chat_id), "text": text, "disable_web_page_preview": True}
    ).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    if not body.get("ok"):
        raise RuntimeError(f"Telegram error: {body}")


def build_alert(m, btc):
    d = m["daily"]
    p = m.get("plan") or {}
    link = f"https://www.tradingview.com/chart/?symbol=BINANCE:{m['symbol']}"
    price = ta.fmt_price
    score = m.get("ta_score", 0)
    stars = m.get("ta_stars", "")
    reasons = m.get("ta_reasons", "") or "إشارات محدودة"

    lines = [
        "🚨 محمد 5 — إعادة اختبار 5m",
        f"🪙 {m['symbol']}  ({m['close']:g}$)",
        f"⏱ شمعة السحب: {m['sweep_time_utc']} UTC",
        "──────────────",
        f"⭐ الأولوية: {m.get('ta_priority','-')} {stars} | التقييم الفني {score}/100",
        f"🧠 {reasons}",
        "──────────────",
        f"✅ فلتر الديلي ({d['candle_date']}): قفل {d['close']:g} فوق هاي {d['prev_high']:g}",
        f"📈 القمة: {m['pivot_high']:g} @ {m['pivot_time_utc']}",
        f"🩸 القاع اللي كوّنها: {m['origin_low']:g} @ {m['origin_time_utc']}",
        f"🕯 شمعة السحب: O {m['open']:g} | H {m['high']:g} | L {m['low']:g} | C {m['close']:g}",
        f"📏 الذيل السفلي: {m['wick_ratio']:.0f}% من الشمعة (الشرط ≥ 67%)",
        f"💧 سحب سيولة: كسر القاع {m.get('sweep_depth_pct', 0):.2f}% فقط (سحب سطحي)",
        f"📌 القاع على بعد {m.get('origin_dist_pct', 0):.2f}% من السعر (قاع قريب)",
        f"📉 نزول من القمة: {m['drop_from_pivot_pct']:.2f}%",
    ]
    if p:
        lines += [
            "──────────────",
            f"🎯 دخول: {price(p.get('entry'))}",
            f"🛑 ستوب: {price(p.get('stop'))}  (مخاطرة {p.get('risk_pct', 0):.2f}%)",
            f"🥇 هدف1: {price(p.get('tp1'))}",
            f"🥈 هدف2: {price(p.get('tp2'))}",
            f"⚖️ R:R = 1:{p.get('rr', 0):.1f}",
        ]
    lines += [
        "──────────────",
        btc_line(btc),
        f"🔗 {link}",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------- commands
def cmd_daily(args):
    data = build_watchlist(mode=args.daily_mode)
    if args.notify:
        token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        if token and chat_id:
            top = data["symbols"][:20]
            high = sum(1 for it in data["symbols"] if it.get("ta_score", 0) >= 70)
            mid = sum(1 for it in data["symbols"] if 50 <= it.get("ta_score", 0) < 70)
            txt = [
                "📋 محمد 5 — قائمة فلتر الديلي (USDT فقط)",
                f"📅 شمعة: {data['candle_date']} | العدد: {data['count']}",
                f"⭐⭐⭐ أولوية عالية: {high} | ⭐⭐ متوسطة: {mid}",
                "──────────────",
            ]
            for i, it in enumerate(top, 1):
                txt.append(
                    f"{i}) {it.get('ta_stars','')} {it['symbol']} | {it['close']:g} | "
                    f"{it['change_pct']:+.2f}% | تقييم {it.get('ta_score',0)}"
                )
                if it.get("entry"):
                    txt.append(
                        f"   دخول {ta.fmt_price(it['entry'])} | ستوب {ta.fmt_price(it['stop'])} | "
                        f"هدف1 {ta.fmt_price(it['tp1'])} | هدف2 {ta.fmt_price(it['tp2'])}"
                    )
            if data["count"] > len(top):
                txt.append(f"... +{data['count'] - len(top)} عملة")
            send_telegram(token, chat_id, "\n".join(txt))
            log("DAILY_TELEGRAM_SENT=True")
    return 0


def ensure_watchlist(force=False, mode="high"):
    data = None if force else load_watchlist()
    today_utc = datetime.now(timezone.utc).date().isoformat()
    if data:
        gen = str(data.get("generated_at_utc", ""))[:10]
        cached_mode = str(data.get("mode", "high"))
        has_ta = int(data.get("schema", 1) or 1) >= 2
        if gen == today_utc and cached_mode == mode and has_ta:
            log(f"WATCHLIST_CACHED count={data.get('count', 0)} candle={data.get('candle_date')} mode={mode}")
            return data
        if not has_ta:
            log("WATCHLIST schema upgrade → rebuild (TA layer)")
        elif cached_mode != mode:
            log(f"WATCHLIST mode changed {cached_mode} → {mode}")
        else:
            log("WATCHLIST_STALE → rebuilding")
    return build_watchlist(mode=mode)


def scan_tick(watch, btc, args, token, chat_id, seen, stats):
    items = watch.get("symbols", [])
    if not items:
        log("TICK watchlist empty")
        return

    now_ms = int(time.time() * 1000)
    matches = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(scan_live_symbol, it, now_ms, args.max_sweep_age_min,
                        args.pivot_left, args.pivot_right,
                        getattr(args, "max_origin_dist_pct", MAX_ORIGIN_DIST_PCT),
                        getattr(args, "max_sweep_depth_pct", MAX_SWEEP_DEPTH_PCT)): it["symbol"]
            for it in items
        }
        for fut in as_completed(futures):
            res = fut.result()
            if res:
                matches.append(res)

    matches.sort(key=lambda m: (m.get("ta_score", 0), m["quote_volume"]), reverse=True)
    min_score = int(getattr(args, "min_score", 0) or 0)
    if min_score > 0:
        before = len(matches)
        matches = [m for m in matches if m.get("ta_score", 0) >= min_score]
        if before != len(matches):
            log(f"SCORE_FILTER min={min_score} dropped={before - len(matches)}")
    log(f"TICK scanned={len(items)} matches={len(matches)}")

    for m in matches:
        key = f"{m['symbol']}|{m['origin_low']}|{m['sweep_time_utc']}"
        if key in seen:
            continue
        seen.add(key)
        stats["alerts"] += 1
        msg = build_alert(m, btc)
        print("ALERT:\n" + msg, flush=True)
        log(f"ALERT {m['symbol']} score={m.get('ta_score',0)} wick={m['wick_ratio']}% origin={m['origin_low']:g}")
        if token and chat_id and not args.no_telegram:
            try:
                send_telegram(token, chat_id, msg)
                log(f"TELEGRAM_SENT {m['symbol']}")
            except Exception as e:
                log(f"TELEGRAM_ERROR {m['symbol']} {e}")


def cmd_once(args):
    watch = ensure_watchlist(force=args.refresh, mode=args.daily_mode)
    btc = btc_view()
    log("BTC " + btc_line(btc))
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    stats = {"alerts": 0}
    scan_tick(watch, btc, args, token, chat_id, set(), stats)
    log(f"DONE alerts={stats['alerts']}")
    return 0


def cmd_live(args):
    duration_min = args.minutes if args.minutes else args.hours * 60
    end_ts = time.time() + duration_min * 60
    log(f"LIVE_START minutes={duration_min} btc_filter={'ON' if BTC_FILTER else 'OFF'}")

    watch = ensure_watchlist(force=args.refresh, mode=args.daily_mode)
    seen = set()
    stats = {"alerts": 0, "ticks": 0}
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

    while time.time() < end_ts:
        stats["ticks"] += 1
        now_day = datetime.now(timezone.utc).date().isoformat()
        gen_day = str(watch.get("generated_at_utc", ""))[:10]
        if gen_day != now_day:
            log("LIVE day changed → rebuild watchlist")
            watch = build_watchlist(mode=args.daily_mode)
            seen.clear()

        btc = btc_view()
        log("BTC " + btc_line(btc))

        if BTC_FILTER and btc and btc["bearish"]:
            log("BTC_FILTER active (1H هابط) → skip alerts this tick")
        else:
            scan_tick(watch, btc, args, token, chat_id, seen, stats)

        # نظبط على أقرب حد 5 دقايق + 15 ثانية
        now = time.time()
        nxt = (int(now // 300) + 1) * 300 + 15
        sleep_s = max(5.0, min(nxt - now, max(5.0, end_ts - now)))
        if now + sleep_s >= end_ts:
            break
        time.sleep(sleep_s)

    log(f"LIVE_END ticks={stats['ticks']} alerts={stats['alerts']}")
    return 0


def main():
    p = argparse.ArgumentParser(description="MOH5 scanner")
    sub = p.add_subparsers(dest="cmd")

    pd = sub.add_parser("daily", help="بناء قائمة فلتر الديلي")
    pd.add_argument("--notify", action="store_true")
    pd.add_argument("--daily-mode", choices=["high", "full4"], default="high")

    po = sub.add_parser("once", help="فحص واحد على 5m")
    po.add_argument("--no-telegram", action="store_true")
    po.add_argument("--refresh", action="store_true")
    po.add_argument("--daily-mode", choices=["high", "full4"], default="high")
    po.add_argument("--max-sweep-age-min", type=int, default=MAX_SWEEP_AGE_MIN)
    po.add_argument("--pivot-left", type=int, default=PIVOT_LEFT)
    po.add_argument("--pivot-right", type=int, default=PIVOT_RIGHT)
    po.add_argument("--min-score", type=int, default=MIN_SCORE)
    po.add_argument("--max-origin-dist-pct", type=float, default=MAX_ORIGIN_DIST_PCT)
    po.add_argument("--max-sweep-depth-pct", type=float, default=MAX_SWEEP_DEPTH_PCT)

    pl = sub.add_parser("live", help="حلقة كل 5 دقايق")
    pl.add_argument("--minutes", type=int, default=0)
    pl.add_argument("--hours", type=float, default=5.7)
    pl.add_argument("--no-telegram", action="store_true")
    pl.add_argument("--refresh", action="store_true")
    pl.add_argument("--daily-mode", choices=["high", "full4"], default="high")
    pl.add_argument("--max-sweep-age-min", type=int, default=MAX_SWEEP_AGE_MIN)
    pl.add_argument("--pivot-left", type=int, default=PIVOT_LEFT)
    pl.add_argument("--pivot-right", type=int, default=PIVOT_RIGHT)
    pl.add_argument("--min-score", type=int, default=MIN_SCORE)
    pl.add_argument("--max-origin-dist-pct", type=float, default=MAX_ORIGIN_DIST_PCT)
    pl.add_argument("--max-sweep-depth-pct", type=float, default=MAX_SWEEP_DEPTH_PCT)

    args = p.parse_args()
    if args.cmd == "daily":
        return cmd_daily(args)
    if args.cmd == "once":
        return cmd_once(args)
    if args.cmd == "live":
        return cmd_live(args)
    p.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
