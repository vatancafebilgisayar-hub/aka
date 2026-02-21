from bot_guard import wrap_client
import os
import time
import random
import fcntl
import requests
import pandas as pd
from binance.client import Client
from binance.exceptions import BinanceAPIException
from datetime import datetime, timedelta
from collections import defaultdict


# ================= ENV YÜKLEME =================
def load_env_file(path: str):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


load_env_file("/root/alsat.env")

# ================= AYARLAR =================
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "")
CHAT_ID = os.getenv("CHAT_ID", "")
API_KEY = os.getenv("BINANCE_API_KEY") or os.getenv("API_KEY", "")
API_SECRET = os.getenv("BINANCE_API_SECRET") or os.getenv("API_SECRET", "")

PANEL_SIGNAL_URL = os.getenv("PANEL_SIGNAL_URL", "http://127.0.0.1:5000/signal")
PANEL_SIGNAL_KEY = os.getenv("PANEL_SIGNAL_KEY", "")
BOT_NAME = os.getenv("BOT_NAME", "alsat")

KLINES_LIMIT = int(os.getenv("KLINES_LIMIT", "200"))
COOLDOWN_HOURS = int(os.getenv("COOLDOWN_HOURS", "4"))
MAX_SAME_SIGNAL_COUNT = int(os.getenv("MAX_SAME_SIGNAL_COUNT", "2"))
DUPLICATE_SIGNAL_BLOCK_SECONDS = int(os.getenv("DUPLICATE_SIGNAL_BLOCK_SECONDS", "90"))
MAX_SIGNALS_PER_SYMBOL_SIDE = int(os.getenv("MAX_SIGNALS_PER_SYMBOL_SIDE", "1"))
SIGNAL_ORDER_USDT = float(os.getenv("SIGNAL_ORDER_USDT", "1000"))
MAX_SYMBOL_NOTIONAL_USDT = float(os.getenv("MAX_SYMBOL_NOTIONAL_USDT", "1000"))
AFTER_CLOSE_DELAY = float(os.getenv("AFTER_CLOSE_DELAY", "2.0"))
SYMBOL_REFRESH_HOURS = int(os.getenv("SYMBOL_REFRESH_HOURS", "6"))
SCAN_TOP_N_BY_QUOTE_VOL = int(os.getenv("SCAN_TOP_N_BY_QUOTE_VOL", "0"))

RSI_TIMEFRAME = os.getenv("RSI_TIMEFRAME", "15m")
VOLUME_TIMEFRAME = os.getenv("VOLUME_TIMEFRAME", "5m")
SUPERTREND_TIMEFRAME = os.getenv("SUPERTREND_TIMEFRAME", "5m")
LOOP_TIMEFRAME = os.getenv("LOOP_TIMEFRAME", VOLUME_TIMEFRAME)

RSI_PERIOD = int(os.getenv("RSI_PERIOD", "14"))
RSI_HIGH = float(os.getenv("RSI_HIGH", "90"))
RSI_LOW = float(os.getenv("RSI_LOW", "10"))

VOL_AVG_LEN = int(os.getenv("VOL_AVG_LEN", "20"))
VOL_SPIKE_MULT = float(os.getenv("VOL_SPIKE_MULT", "2.0"))
RSI_DELTA_THRESHOLD = float(os.getenv("RSI_DELTA_THRESHOLD", "30"))

ST_PERIOD = int(os.getenv("ST_PERIOD", "10"))
ST_MULT = float(os.getenv("ST_MULT", "3.0"))

MAX_OPEN_LONGS = int(os.getenv("MAX_OPEN_LONGS", "5"))
MAX_OPEN_SHORTS = int(os.getenv("MAX_OPEN_SHORTS", "5"))
ENABLE_ENTRY_LIMITS = os.getenv("ENABLE_ENTRY_LIMITS", "0") == "1"

STRATEGY_PRIORITY = ["RSI", "VOLUME", "SUPERTREND"]

ENABLE_RSI = os.getenv("ENABLE_RSI", "1") == "1"
ENABLE_VOLUME = os.getenv("ENABLE_VOLUME", "1") == "1"
ENABLE_SUPERTREND = os.getenv("ENABLE_SUPERTREND", "1") == "1"

if not API_KEY or not API_SECRET:
    raise SystemExit("⛔ Binance API anahtarları eksik. BINANCE_API_KEY/BINANCE_API_SECRET veya API_KEY/API_SECRET tanımlayın.")

client = Client(API_KEY, API_SECRET)
client = wrap_client(client, bot_id=BOT_NAME)

signal_history: dict[str, list[datetime]] = defaultdict(list)
last_signal_fingerprint: dict[str, tuple] = {}

process_lock = None


def acquire_single_instance_lock() -> None:
    global process_lock
    lock_path = f"/tmp/{BOT_NAME}_alsat_bot.lock"
    process_lock = open(lock_path, "w")
    try:
        fcntl.flock(process_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        raise SystemExit(f"⛔ Bot zaten çalışıyor (lock: {lock_path}). İkinci instance engellendi.")

    process_lock.write(str(os.getpid()))
    process_lock.flush()


# ================= TELEGRAM =================
def send_telegram(msg: str) -> None:
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print("⚠️ TELEGRAM_TOKEN / CHAT_ID boş. Telegram kapalı.")
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    try:
        r = requests.post(
            url,
            data={"chat_id": CHAT_ID, "text": msg, "parse_mode": "HTML"},
            timeout=10,
        )
        if r.status_code != 200:
            print("Telegram gönderim başarısız:", r.status_code, r.text[:200])
    except Exception as e:
        print(f"❌ Telegram mesaj gönderimi hatası: {e}")


# ================= PANEL =================
def send_to_panel(bot_name: str, symbol: str, side: str, strategy: str, mode: str) -> bool:
    symbol = (symbol or "").upper().strip()
    side = (side or "").upper().strip()

    if side == "BUY":
        side = "LONG"
    elif side == "SELL":
        side = "SHORT"

    if not symbol or side not in ("LONG", "SHORT"):
        print(f"panel signal skip: bot={bot_name} symbol={symbol!r} side={side!r}", flush=True)
        return False

    headers = {"X-SIGNAL-KEY": PANEL_SIGNAL_KEY} if PANEL_SIGNAL_KEY else {}

    # 1) Yeni payload (strateji/mode ile)
    payload_full = {
        "bot": bot_name,
        "source": bot_name,
        "symbol": symbol,
        "side": side,
        "strategy": strategy,
        "mode": mode,
    }

    # 2) Geriye dönük payload (bazı paneller sadece bunu bekliyor)
    payload_legacy = {
        "bot": bot_name,
        "symbol": symbol,
        "side": side,
    }

    for payload in (payload_full, payload_legacy):
        try:
            r = requests.post(PANEL_SIGNAL_URL, json=payload, headers=headers, timeout=5)
            if 200 <= r.status_code < 300:
                return True
            print(f"panel signal rejected: status={r.status_code} body={r.text[:200]}", flush=True)
        except Exception as e:
            print("panel signal error:", e, flush=True)

    return False


# ================= RATE-LIMIT / BACKOFF =================
def safe_call(fn, *args, **kwargs):
    delay = 1.0
    for _ in range(7):
        try:
            return fn(*args, **kwargs)
        except BinanceAPIException as e:
            status = getattr(e, "status_code", None)
            if status in (429, 418):
                sleep_for = min(60.0, delay) + random.uniform(0, 0.5)
                print(f"⏳ Binance rate-limit ({status}). {sleep_for:.2f}s bekleniyor...")
                time.sleep(sleep_for)
                delay *= 2
                continue
            print("BinanceAPIException:", status, str(e)[:200])
            return None
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            sleep_for = min(30.0, delay) + random.uniform(0, 0.5)
            print(f"🌐 Ağ hatası: {e}. {sleep_for:.2f}s bekleniyor...")
            time.sleep(sleep_for)
            delay *= 2
            continue
        except Exception as e:
            print("safe_call genel hata:", e)
            return None
    return None


def get_server_time_ms() -> int:
    t = safe_call(client.futures_time)
    if not t:
        return int(time.time() * 1000)
    return int(t["serverTime"])


def interval_to_seconds(interval: str) -> int:
    s = (interval or "").strip().lower()
    if len(s) < 2:
        return 15 * 60
    n = int(s[:-1])
    unit = s[-1]
    if unit == "m":
        return n * 60
    if unit == "h":
        return n * 3600
    if unit == "d":
        return n * 86400
    return 15 * 60


def seconds_to_next_close_server(interval: str) -> float:
    now_ms = get_server_time_ms()
    now = now_ms / 1000.0
    interval_sec = max(60, interval_to_seconds(interval))
    next_close = ((int(now) // interval_sec) + 1) * interval_sec
    return max(0.0, next_close - now)


# ================= İNDİKATÖRLER =================
def calculate_rsi(closes, period: int = RSI_PERIOD):
    s = pd.Series(closes, dtype="float64")
    delta = s.diff()

    gain = delta.where(delta > 0, 0.0)
    loss = (-delta.where(delta < 0, 0.0))

    avg_gain = gain.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    avg_loss = loss.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

    rs = avg_gain / avg_loss
    rsi = 100 - (100 / (1 + rs))
    val = rsi.iloc[-1]
    if pd.isna(val):
        return None
    return float(val)


def calculate_supertrend_signal(highs, lows, closes, close_times, period: int, mult: float):
    df = pd.DataFrame({"high": highs, "low": lows, "close": closes}, dtype="float64")
    if len(df) < period + 5:
        return None

    hl2 = (df["high"] + df["low"]) / 2.0
    prev_close = df["close"].shift(1)

    tr = pd.concat([
        (df["high"] - df["low"]).abs(),
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs(),
    ], axis=1).max(axis=1)

    atr = tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

    basic_ub = hl2 + mult * atr
    basic_lb = hl2 - mult * atr

    final_ub = basic_ub.copy()
    final_lb = basic_lb.copy()

    for i in range(1, len(df)):
        if basic_ub.iloc[i] < final_ub.iloc[i - 1] or df["close"].iloc[i - 1] > final_ub.iloc[i - 1]:
            final_ub.iloc[i] = basic_ub.iloc[i]
        else:
            final_ub.iloc[i] = final_ub.iloc[i - 1]

        if basic_lb.iloc[i] > final_lb.iloc[i - 1] or df["close"].iloc[i - 1] < final_lb.iloc[i - 1]:
            final_lb.iloc[i] = basic_lb.iloc[i]
        else:
            final_lb.iloc[i] = final_lb.iloc[i - 1]

    supertrend = pd.Series(index=df.index, dtype="float64")
    direction = pd.Series(index=df.index, dtype="int64")

    supertrend.iloc[0] = final_ub.iloc[0]
    direction.iloc[0] = -1

    for i in range(1, len(df)):
        prev_st = supertrend.iloc[i - 1]
        prev_ub = final_ub.iloc[i - 1]
        prev_lb = final_lb.iloc[i - 1]
        close_i = df["close"].iloc[i]

        if prev_st == prev_ub:
            if close_i <= final_ub.iloc[i]:
                supertrend.iloc[i] = final_ub.iloc[i]
                direction.iloc[i] = -1
            else:
                supertrend.iloc[i] = final_lb.iloc[i]
                direction.iloc[i] = 1
        elif prev_st == prev_lb:
            if close_i >= final_lb.iloc[i]:
                supertrend.iloc[i] = final_lb.iloc[i]
                direction.iloc[i] = 1
            else:
                supertrend.iloc[i] = final_ub.iloc[i]
                direction.iloc[i] = -1
        else:
            if close_i >= final_lb.iloc[i]:
                supertrend.iloc[i] = final_lb.iloc[i]
                direction.iloc[i] = 1
            else:
                supertrend.iloc[i] = final_ub.iloc[i]
                direction.iloc[i] = -1

    prev_dir = int(direction.iloc[-2])
    curr_dir = int(direction.iloc[-1])
    if prev_dir == curr_dir:
        return None

    flip_close_ms = int(close_times[-1])
    if prev_dir == -1 and curr_dir == 1:
        return "LONG", flip_close_ms
    if prev_dir == 1 and curr_dir == -1:
        return "SHORT", flip_close_ms
    return None


# ================= VERİ =================
def get_futures_symbols() -> list[str]:
    info = safe_call(client.futures_exchange_info)
    if not info:
        return []

    symbols = [
        s["symbol"]
        for s in info.get("symbols", [])
        if s.get("quoteAsset") == "USDT"
        and s.get("status") == "TRADING"
        and s.get("contractType") == "PERPETUAL"
    ]
    print(f"✅ {len(symbols)} aktif USDT PERP coin yüklendi")
    return symbols


def prefilter_symbols_by_volume(all_symbols: list[str], top_n: int) -> list[str]:
    if top_n <= 0:
        return all_symbols

    tickers = safe_call(client.futures_ticker)
    if not tickers:
        print("⚠️ futures_ticker alınamadı, tüm coinler taranacak.")
        return all_symbols

    allowed = set(all_symbols)
    rows = []
    for t in tickers:
        sym = t.get("symbol")
        if sym not in allowed:
            continue
        try:
            qv = float(t.get("quoteVolume", "0") or "0")
        except Exception:
            qv = 0.0
        rows.append((sym, qv))

    rows.sort(key=lambda x: x[1], reverse=True)
    picked = [s for s, _ in rows[:top_n]]
    print(f"🎯 Ön filtre: Top {len(picked)} / {len(all_symbols)} (quoteVolume)")
    return picked if picked else all_symbols


def min_required_len() -> int:
    return max(RSI_PERIOD + 5, ST_PERIOD + 5, VOL_AVG_LEN + 5)


def get_market_bundle(symbol: str, interval: str, server_now_ms: int):
    candles = safe_call(client.futures_klines, symbol=symbol, interval=interval, limit=KLINES_LIMIT)
    if not candles:
        return None

    highs = [float(c[2]) for c in candles]
    lows = [float(c[3]) for c in candles]
    closes_live = [float(c[4]) for c in candles]
    volumes_live = [float(c[5]) for c in candles]

    price_live = closes_live[-1] if closes_live else None

    candles_close = candles
    if int(candles[-1][6]) > server_now_ms:
        candles_close = candles[:-1]

    if len(candles_close) < min_required_len():
        return None

    highs_close = [float(c[2]) for c in candles_close]
    lows_close = [float(c[3]) for c in candles_close]
    closes_close = [float(c[4]) for c in candles_close]
    volumes_close = [float(c[5]) for c in candles_close]
    close_times_close = [int(c[6]) for c in candles_close]
    price_close = closes_close[-1]

    rsi_close = calculate_rsi(closes_close, RSI_PERIOD)
    rsi_prev_close = calculate_rsi(closes_close[:-1], RSI_PERIOD)

    if rsi_close is None or rsi_prev_close is None:
        return None

    if rsi_close < 0 or rsi_close > 100 or rsi_prev_close < 0 or rsi_prev_close > 100:
        return None

    return {
        "interval": interval,
        "highs_close": highs_close,
        "lows_close": lows_close,
        "closes_close": closes_close,
        "volumes_close": volumes_close,
        "close_times_close": close_times_close,
        "closes_live": closes_live,
        "volumes_live": volumes_live,
        "price_close": price_close,
        "price_live": price_live,
        "rsi_close": rsi_close,
        "rsi_prev_close": rsi_prev_close,
    }


def get_position_state():
    info = safe_call(client.futures_position_information)
    state = {"open_symbols": set(), "symbol_side": {}, "symbol_notional_abs": {}, "long_count": 0, "short_count": 0}

    if not info:
        return state

    for p in info:
        sym = p.get("symbol", "")
        try:
            amt = float(p.get("positionAmt", "0") or "0")
        except Exception:
            amt = 0.0

        if abs(amt) < 1e-12:
            continue

        state["open_symbols"].add(sym)
        try:
            n = float(p.get("notional", "0") or "0")
        except Exception:
            n = 0.0
        state["symbol_notional_abs"][sym] = abs(n)

        if amt > 0:
            state["symbol_side"][sym] = "LONG"
            state["long_count"] += 1
        elif amt < 0:
            state["symbol_side"][sym] = "SHORT"
            state["short_count"] += 1

    return state


# ================= STRATEJİLER =================
def strategy_rsi(symbol: str, bundle: dict):
    out = []
    prev_rsi = bundle["rsi_prev_close"]
    curr_rsi = bundle["rsi_close"]

    # RSI için seviye değil, eşik KESİŞİMİ üret: ikiz/tekrarlı sinyal gürültüsünü azaltır
    if prev_rsi < RSI_HIGH <= curr_rsi:
        out.append(("RSI", "SHORT", "CLOSE", curr_rsi, bundle["price_close"], f"RSI eşik kesişimi yukarı ({bundle['interval']})"))
    elif prev_rsi > RSI_LOW >= curr_rsi:
        out.append(("RSI", "LONG", "CLOSE", curr_rsi, bundle["price_close"], f"RSI eşik kesişimi aşağı ({bundle['interval']})"))

    return out


def strategy_volume_rsi(symbol: str, bundle: dict):
    out = []
    vols = bundle["volumes_close"]
    closes = bundle["closes_close"]
    if len(vols) < VOL_AVG_LEN + 1 or len(closes) < RSI_PERIOD + 2:
        return out

    current_vol = vols[-1]
    avg_vol = sum(vols[-(VOL_AVG_LEN + 1):-1]) / float(VOL_AVG_LEN)
    if avg_vol <= 0:
        return out

    spike = current_vol / avg_vol
    if spike < VOL_SPIKE_MULT:
        return out

    prev_rsi_close = calculate_rsi(closes[:-1], RSI_PERIOD)
    if prev_rsi_close is None:
        return out

    rsi_delta = bundle["rsi_close"] - prev_rsi_close
    if rsi_delta >= RSI_DELTA_THRESHOLD:
        out.append(("VOLUME", "SHORT", "CLOSE", bundle["rsi_close"], bundle["price_close"], f"Hacim ters sinyal x{spike:.2f} + RSIΔ {rsi_delta:.2f} ({bundle['interval']})"))
    elif rsi_delta <= -RSI_DELTA_THRESHOLD:
        out.append(("VOLUME", "LONG", "CLOSE", bundle["rsi_close"], bundle["price_close"], f"Hacim ters sinyal x{spike:.2f} + RSIΔ {rsi_delta:.2f} ({bundle['interval']})"))

    return out


def strategy_supertrend(symbol: str, bundle: dict):
    out = []
    st_result = calculate_supertrend_signal(
        bundle["highs_close"],
        bundle["lows_close"],
        bundle["closes_close"],
        bundle["close_times_close"],
        ST_PERIOD,
        ST_MULT,
    )
    if not st_result:
        return out

    st_side, _flip_close_ms = st_result
    out.append(("SUPERTREND", st_side, "CLOSE", bundle["rsi_close"], bundle["price_close"], f"Supertrend flip ({bundle['interval']})"))
    return out


def ordered_candidates(candidates):
    prio = {name: i for i, name in enumerate(STRATEGY_PRIORITY)}
    return sorted(candidates, key=lambda x: (prio.get(x[0], 999), x[2]))


# ================= SİNYAL & LİMİT =================
def can_send_signal(symbol: str, side: str, pos_state: dict, pending_symbol_side: dict, pending_symbol_side_count: dict, pending_symbol_notional: dict, pending_long: int, pending_short: int):
    existing_side = pending_symbol_side.get(symbol) or pos_state["symbol_side"].get(symbol)
    if existing_side and existing_side != side:
        return False, f"Bu sembolde {existing_side} açık/pending, hedge kapalı iken ters yöne giriş yok"

    if ENABLE_ENTRY_LIMITS:
        sent_for_symbol_side = pending_symbol_side_count.get((symbol, side), 0)
        if sent_for_symbol_side >= MAX_SIGNALS_PER_SYMBOL_SIDE:
            return False, f"{symbol} {side} için strateji limiti dolu ({sent_for_symbol_side}/{MAX_SIGNALS_PER_SYMBOL_SIDE})"

        existing_notional = pos_state["symbol_notional_abs"].get(symbol, 0.0)
        pending_notional = pending_symbol_notional.get(symbol, 0.0)
        if existing_notional + pending_notional + SIGNAL_ORDER_USDT > MAX_SYMBOL_NOTIONAL_USDT + 1e-9:
            return False, f"{symbol} notional limiti aşılır ({existing_notional + pending_notional + SIGNAL_ORDER_USDT:.2f}>{MAX_SYMBOL_NOTIONAL_USDT:.2f} USDT)"

        long_total = pos_state["long_count"] + pending_long
        short_total = pos_state["short_count"] + pending_short

        if side == "LONG" and long_total >= MAX_OPEN_LONGS:
            return False, f"LONG limiti dolu ({long_total}/{MAX_OPEN_LONGS})"
        if side == "SHORT" and short_total >= MAX_OPEN_SHORTS:
            return False, f"SHORT limiti dolu ({short_total}/{MAX_OPEN_SHORTS})"

    return True, ""


def send_signal(symbol: str, strategy: str, rsi: float, price: float, side: str, mode: str, reason: str):
    key = f"{symbol}_{side}_{strategy}"
    now = datetime.utcnow()

    # Aynı sinyalin saniyeler içinde ikiz/tekrar düşmesini kesin engelle
    fp = (round(float(rsi), 2), round(float(price), 6), (reason or "").strip(), mode)
    last_fp = last_signal_fingerprint.get(key)
    if last_fp:
        prev_ts, prev_fp = last_fp
        if fp == prev_fp and (now - prev_ts).total_seconds() <= DUPLICATE_SIGNAL_BLOCK_SECONDS:
            print(f"⛔ {symbol} {strategy} {side} ikiz sinyal engellendi ({DUPLICATE_SIGNAL_BLOCK_SECONDS}s): {fp}")
            return False

    window_start = now - timedelta(hours=COOLDOWN_HOURS)
    signal_history[key] = [ts for ts in signal_history[key] if ts >= window_start]

    if len(signal_history[key]) >= MAX_SAME_SIGNAL_COUNT:
        print(f"⏳ {symbol} {strategy} {side} cooldown limiti: {len(signal_history[key])}/{MAX_SAME_SIGNAL_COUNT} ({COOLDOWN_HOURS}saat)")
        return False

    emoji = "🔴" if side == "SHORT" else "🟢"

    if strategy == "RSI":
        header = f"{emoji} RSI {side}"
    elif strategy == "VOLUME":
        header = f"{emoji} HACIM {side}"
    elif strategy == "SUPERTREND":
        header = f"{emoji} SUPERTREND {side}"
    else:
        header = f"{emoji} {strategy} {side}"

    msg = (
        f"<b>{header}</b>\n\n"
        f"💰 Coin: <b>{symbol}</b>\n"
        f"📌 Yön: <b>{side}</b>\n"
        f"📊 RSI: <b>{rsi:.2f}</b>\n"
        f"💵 Fiyat: <b>{price:.6f}</b>\n"
        f"🧠 Neden: <b>{reason}</b>\n"
        f"🕐 Zaman: <b>{now.strftime('%Y-%m-%d %H:%M:%S')} UTC</b>"
    )
    send_telegram(msg)
    sent_panel = send_to_panel(BOT_NAME, symbol, side, strategy, mode)
    if not sent_panel:
        print(f"⚠️ Panel gönderimi başarısız: {symbol} {side} {strategy} {mode}")

    signal_history[key].append(now)
    last_signal_fingerprint[key] = (now, fp)
    print(f"🔔 {symbol} {strategy} {side} {mode} RSI:{rsi:.2f} price:{price:.6f}")
    return True


# ================= BAŞLAT =================
def main():
    acquire_single_instance_lock()

    send_telegram(
        "📊 <b>Multi-Strategy Bot Başladı</b>\n\n"
        f"✅ RSI({RSI_TIMEFRAME}) + VOLUME({VOLUME_TIMEFRAME}) + SUPERTREND({SUPERTREND_TIMEFRAME}) aktif\n"
        f"🧱 Limitler: entry_limits={ENABLE_ENTRY_LIMITS}, LONG={MAX_OPEN_LONGS}, SHORT={MAX_OPEN_SHORTS}, aynı_sinyal={MAX_SAME_SIGNAL_COUNT}/{COOLDOWN_HOURS}saat, ikiz_blok={DUPLICATE_SIGNAL_BLOCK_SECONDS}s, sembol_bası={MAX_SIGNALS_PER_SYMBOL_SIDE}, order={SIGNAL_ORDER_USDT:.0f}usdt, sembol_notional={MAX_SYMBOL_NOTIONAL_USDT:.0f}usdt, hedge=off\n"
        f"⚙️ Aktif Stratejiler: RSI={ENABLE_RSI} VOLUME={ENABLE_VOLUME} SUPERTREND={ENABLE_SUPERTREND}"
    )

    all_symbols = get_futures_symbols()
    if not all_symbols:
        raise SystemExit("⛔ Sembol listesi alınamadı.")

    next_symbol_refresh = datetime.utcnow() + timedelta(hours=SYMBOL_REFRESH_HOURS)
    cycle = 0

    while True:
        try:
            wait = seconds_to_next_close_server(LOOP_TIMEFRAME)
            print(f"🕒 Sonraki {LOOP_TIMEFRAME} kapanışa {wait:.1f}s (server time)")
            time.sleep(wait + AFTER_CLOSE_DELAY)

            cycle += 1

            if datetime.utcnow() >= next_symbol_refresh:
                new_all = get_futures_symbols()
                if new_all:
                    all_symbols = new_all
                next_symbol_refresh = datetime.utcnow() + timedelta(hours=SYMBOL_REFRESH_HOURS)
                print(f"🔄 Sembol listesi yenilendi | sonraki: {next_symbol_refresh} UTC")

            symbols = prefilter_symbols_by_volume(all_symbols, SCAN_TOP_N_BY_QUOTE_VOL)
            pos_state = get_position_state()
            pending_symbol_side = {}
            pending_symbol_side_count = {}
            pending_symbol_notional = {}
            pending_long = 0
            pending_short = 0

            t0 = time.time()
            ok = 0
            fail = 0
            hits = 0
            cand_counts = {"RSI": 0, "VOLUME": 0, "SUPERTREND": 0}
            sent_counts = {"RSI": 0, "VOLUME": 0, "SUPERTREND": 0}

            for symbol in symbols:
                bundle_cache = {}
                for tf in {RSI_TIMEFRAME, VOLUME_TIMEFRAME, SUPERTREND_TIMEFRAME}:
                    est_now_ms = int(time.time() * 1000)
                    bundle_cache[tf] = get_market_bundle(symbol, tf, est_now_ms)

                candidates = []

                rsi_bundle = bundle_cache.get(RSI_TIMEFRAME)
                if ENABLE_RSI and rsi_bundle:
                    rsi_candidates = strategy_rsi(symbol, rsi_bundle)
                    cand_counts["RSI"] += len(rsi_candidates)
                    candidates.extend(rsi_candidates)

                volume_bundle = bundle_cache.get(VOLUME_TIMEFRAME)
                if ENABLE_VOLUME and volume_bundle:
                    vol_candidates = strategy_volume_rsi(symbol, volume_bundle)
                    cand_counts["VOLUME"] += len(vol_candidates)
                    candidates.extend(vol_candidates)

                st_bundle = bundle_cache.get(SUPERTREND_TIMEFRAME)
                if ENABLE_SUPERTREND and st_bundle:
                    st_candidates = strategy_supertrend(symbol, st_bundle)
                    cand_counts["SUPERTREND"] += len(st_candidates)
                    candidates.extend(st_candidates)

                if any(bundle_cache.values()):
                    ok += 1
                else:
                    fail += 1
                    continue

                if not candidates:
                    continue

                for cand in ordered_candidates(candidates):
                    strategy, side, mode, rsi_val, px, reason = cand
                    allowed, why = can_send_signal(symbol, side, pos_state, pending_symbol_side, pending_symbol_side_count, pending_symbol_notional, pending_long, pending_short)
                    if not allowed:
                        print(f"⛔ {symbol} {strategy} {side} atlandı: {why}")
                        continue

                    if send_signal(symbol, strategy, rsi_val, px, side, mode, reason):
                        hits += 1
                        if strategy in sent_counts:
                            sent_counts[strategy] += 1
                        pending_symbol_side[symbol] = side
                        key_side = (symbol, side)
                        pending_symbol_side_count[key_side] = pending_symbol_side_count.get(key_side, 0) + 1
                        pending_symbol_notional[symbol] = pending_symbol_notional.get(symbol, 0.0) + SIGNAL_ORDER_USDT
                        if side == "LONG":
                            pending_long += 1
                        elif side == "SHORT":
                            pending_short += 1

            dt = time.time() - t0
            now_str = datetime.utcnow().strftime("%H:%M:%S")
            print(
                f"✅ [{now_str}] Döngü #{cycle} | taranan:{len(symbols)} | OK:{ok} FAIL:{fail} | sinyal:{hits} | süre:{dt:.1f}s | long:{pos_state['long_count']}+{pending_long} short:{pos_state['short_count']}+{pending_short} | candidates RSI:{cand_counts['RSI']} VOL:{cand_counts['VOLUME']} ST:{cand_counts['SUPERTREND']} | sent RSI:{sent_counts['RSI']} VOL:{sent_counts['VOLUME']} ST:{sent_counts['SUPERTREND']}"
            )

        except KeyboardInterrupt:
            send_telegram("⛔ <b>Bot Durduruldu</b>")
            break
        except Exception as e:
            print("Hata:", e)
            time.sleep(5)


if __name__ == "__main__":
    main()
