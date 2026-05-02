import os
import time
import json
import math
import threading
from datetime import datetime, UTC
from typing import Dict, Any, List, Optional

import ccxt
from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware

# ============================================================
# BINANCE SPOT CRYPTO SNIPER BOT
# ============================================================
# Safe defaults:
# - TESTNET=True by default
# - Spot only, no leverage/futures
# - No PDT / no market hours
# - Hard stop first
# - Trailing profit
# - API-key protected trading controls
# ============================================================

BOT_NAME = "Binance Spot Crypto Sniper Bot"

BINANCE_API_KEY = os.getenv("BINANCE_API_KEY", "")
BINANCE_API_SECRET = os.getenv("BINANCE_API_SECRET", "")
DASHBOARD_API_KEY = os.getenv("DASHBOARD_API_KEY", "")

# Keep this TRUE until you are happy with testing.
BINANCE_TESTNET = os.getenv("BINANCE_TESTNET", "true").lower() == "true"
DRY_RUN = os.getenv("DRY_RUN", "true").lower() == "true"

QUOTE_CURRENCY = os.getenv("QUOTE_CURRENCY", "USDT")

CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL", "10"))
MAX_POSITIONS = int(os.getenv("MAX_POSITIONS", "8"))
MAX_NEW_BUYS_PER_LOOP = int(os.getenv("MAX_NEW_BUYS_PER_LOOP", "1"))
MAX_NEW_BUYS_PER_DAY = int(os.getenv("MAX_NEW_BUYS_PER_DAY", "20"))

TARGET_POSITION_VALUE_PCT = float(os.getenv("TARGET_POSITION_VALUE_PCT", "0.08"))
MAX_POSITION_VALUE_PCT = float(os.getenv("MAX_POSITION_VALUE_PCT", "0.12"))
MIN_ORDER_NOTIONAL = float(os.getenv("MIN_ORDER_NOTIONAL", "10"))
CASH_BUFFER = float(os.getenv("CASH_BUFFER", "5"))

MAX_SPREAD = float(os.getenv("MAX_SPREAD", "0.004"))
PREFER_SPREAD_UNDER = float(os.getenv("PREFER_SPREAD_UNDER", "0.0015"))

BUY_DIP = float(os.getenv("BUY_DIP", "0.9985"))
MIN_PULLBACK = float(os.getenv("MIN_PULLBACK", "0.001"))
MAX_PULLBACK = float(os.getenv("MAX_PULLBACK", "0.04"))
MIN_TICKS_BEFORE_BUY = int(os.getenv("MIN_TICKS_BEFORE_BUY", "4"))
MOMENTUM_LOOKBACK_POINTS = int(os.getenv("MOMENTUM_LOOKBACK_POINTS", "5"))
MIN_SHORT_MOMENTUM = float(os.getenv("MIN_SHORT_MOMENTUM", "-0.003"))
REQUIRE_BOUNCE_CONFIRMATION = os.getenv("REQUIRE_BOUNCE_CONFIRMATION", "true").lower() == "true"

SNIPER_MIN_CONFIDENCE = float(os.getenv("SNIPER_MIN_CONFIDENCE", "0.58"))
SNIPER_MIN_QUALITY = float(os.getenv("SNIPER_MIN_QUALITY", "0.012"))
A_PLUS_MIN_CONFIDENCE = float(os.getenv("A_PLUS_MIN_CONFIDENCE", "0.62"))
A_PLUS_MIN_QUALITY = float(os.getenv("A_PLUS_MIN_QUALITY", "0.015"))
A_PLUS_MAX_SPREAD = float(os.getenv("A_PLUS_MAX_SPREAD", "0.0035"))

FAST_STOP_LOSS_PCT = float(os.getenv("FAST_STOP_LOSS_PCT", "-1.0"))
TRAIL_START_PCT = float(os.getenv("TRAIL_START_PCT", "1.2"))
TRAIL_GIVEBACK_PCT = float(os.getenv("TRAIL_GIVEBACK_PCT", "0.7"))
PARTIAL_PROFIT_ENABLED = os.getenv("PARTIAL_PROFIT_ENABLED", "true").lower() == "true"
PARTIAL_PROFIT_TRIGGER_PCT = float(os.getenv("PARTIAL_PROFIT_TRIGGER_PCT", "1.2"))
PARTIAL_PROFIT_SELL_PCT = float(os.getenv("PARTIAL_PROFIT_SELL_PCT", "0.35"))
POST_PARTIAL_TRAIL_GIVEBACK_PCT = float(os.getenv("POST_PARTIAL_TRAIL_GIVEBACK_PCT", "0.45"))

MAX_DAILY_LOSS = float(os.getenv("MAX_DAILY_LOSS", "-20"))
MAX_DAILY_PROFIT_TARGET = float(os.getenv("MAX_DAILY_PROFIT_TARGET", "30"))
PAUSE_AFTER_DAILY_TARGET = os.getenv("PAUSE_AFTER_DAILY_TARGET", "false").lower() == "true"
PAUSE_AFTER_DAILY_LOSS = os.getenv("PAUSE_AFTER_DAILY_LOSS", "true").lower() == "true"

# Good high-liquidity spot pairs for a first crypto bot.
DEFAULT_UNIVERSE = [
    "BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT",
    "ADA/USDT", "AVAX/USDT", "LINK/USDT", "DOGE/USDT", "LTC/USDT",
    "DOT/USDT", "MATIC/USDT", "NEAR/USDT", "UNI/USDT", "ATOM/USDT",
]
UNIVERSE = [s.strip().upper() for s in os.getenv("CRYPTO_UNIVERSE", ",".join(DEFAULT_UNIVERSE)).split(",") if s.strip()]

# =========================
# APP / STATE
# =========================
app = FastAPI(title=BOT_NAME)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

exchange: Optional[ccxt.Exchange] = None
markets: Dict[str, Any] = {}

state: Dict[str, Dict[str, Any]] = {}
for symbol in UNIVERSE:
    state[symbol] = {"ref": None, "highest": None, "price_curve": [], "partial_taken": False}

latest_status: Dict[str, Any] = {}
latest_scans: List[Dict[str, Any]] = []
trade_events: List[Dict[str, Any]] = []
open_positions: Dict[str, Dict[str, Any]] = {}  # local position tracking, reliable for bot-created trades
error_events: List[Dict[str, Any]] = []

bot_enabled = True
manual_override = False
emergency_stop = False
bot_thread_started = False
bot_lock = threading.Lock()
starting_equity_today: Optional[float] = None
starting_day: Optional[str] = None

# =========================
# UTIL
# =========================
def today_str() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%d")

def now_iso() -> str:
    return datetime.now(UTC).isoformat()

def now_time() -> str:
    return datetime.now(UTC).strftime("%H:%M:%S")

def now_chart_time() -> str:
    return datetime.now(UTC).strftime("%H:%M")

def verify_api_key(request: Request):
    if not DASHBOARD_API_KEY:
        raise HTTPException(status_code=500, detail="DASHBOARD_API_KEY not configured")
    if request.headers.get("x-api-key") != DASHBOARD_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")

def add_error(where: str, message: str, symbol: str = ""):
    event = {"time": now_time(), "timestamp": now_iso(), "where": where, "symbol": symbol, "message": str(message)}
    error_events.append(event)
    if len(error_events) > 100:
        error_events.pop(0)
    print(f"ERROR | {where} | {symbol} | {message}")

def init_exchange():
    global exchange, markets
    if not BINANCE_API_KEY or not BINANCE_API_SECRET:
        # Public market data still works, trading will fail until keys are set.
        print("WARNING: BINANCE_API_KEY / BINANCE_API_SECRET not set. Market data only.")

    exchange = ccxt.binance({
        "apiKey": BINANCE_API_KEY,
        "secret": BINANCE_API_SECRET,
        "enableRateLimit": True,
        "options": {"defaultType": "spot"},
    })

    if BINANCE_TESTNET:
        exchange.set_sandbox_mode(True)

    markets = exchange.load_markets()
    print(f"EXCHANGE READY | binance spot | testnet={BINANCE_TESTNET} | dry_run={DRY_RUN}")

def ensure_symbol(symbol: str):
    symbol = symbol.upper()
    if symbol not in state:
        state[symbol] = {"ref": None, "highest": None, "price_curve": [], "partial_taken": False}
    return symbol

def safe_market(symbol: str):
    if not exchange:
        return None
    return exchange.market(symbol) if symbol in exchange.markets else None

def round_amount(symbol: str, amount: float) -> float:
    if not exchange:
        return amount
    try:
        return float(exchange.amount_to_precision(symbol, amount))
    except Exception:
        return max(0.0, math.floor(amount * 1_000_000) / 1_000_000)

def round_price(symbol: str, price: float) -> float:
    if not exchange:
        return price
    try:
        return float(exchange.price_to_precision(symbol, price))
    except Exception:
        return price

# =========================
# MARKET / ACCOUNT
# =========================
def get_orderbook_quote(symbol: str) -> Dict[str, float]:
    if not exchange:
        raise RuntimeError("Exchange not ready")
    ob = exchange.fetch_order_book(symbol, limit=5)
    bid = float(ob["bids"][0][0]) if ob.get("bids") else 0.0
    ask = float(ob["asks"][0][0]) if ob.get("asks") else 0.0
    if bid <= 0 or ask <= 0:
        raise ValueError(f"Bad order book for {symbol}")
    mid = (bid + ask) / 2.0
    spread = (ask - bid) / mid
    return {"bid": bid, "ask": ask, "mid": mid, "spread": spread}

def get_balances() -> Dict[str, float]:
    if DRY_RUN or not exchange or not BINANCE_API_KEY:
        return {QUOTE_CURRENCY: float(os.getenv("DRY_RUN_BALANCE", "1000"))}
    bal = exchange.fetch_balance()
    totals = bal.get("total", {}) or {}
    return {k: float(v or 0.0) for k, v in totals.items()}

def get_free_quote_balance() -> float:
    if DRY_RUN or not exchange or not BINANCE_API_KEY:
        return float(os.getenv("DRY_RUN_BALANCE", "1000")) - used_local_notional()
    bal = exchange.fetch_balance()
    return float((bal.get("free", {}) or {}).get(QUOTE_CURRENCY, 0.0) or 0.0)

def used_local_notional() -> float:
    total = 0.0
    for pos in open_positions.values():
        total += float(pos.get("qty", 0)) * float(pos.get("entry", 0))
    return total

def estimate_equity() -> float:
    quote_balance = get_free_quote_balance()
    total = quote_balance
    for symbol, pos in list(open_positions.items()):
        try:
            q = get_orderbook_quote(symbol)
            total += float(pos["qty"]) * q["mid"]
        except Exception:
            total += float(pos.get("qty", 0)) * float(pos.get("entry", 0))
    return total

def reset_daily_if_needed():
    global starting_day, starting_equity_today
    day = today_str()
    if starting_day != day:
        starting_day = day
        starting_equity_today = estimate_equity()
        for s in state.values():
            s["partial_taken"] = False

def daily_pnl() -> float:
    global starting_equity_today
    equity = estimate_equity()
    if starting_equity_today is None:
        starting_equity_today = equity
    return equity - starting_equity_today

def today_buy_count() -> int:
    day = today_str()
    return len([e for e in trade_events if e.get("day") == day and e.get("side") == "BUY"])

def risk_blocked() -> tuple[bool, str]:
    pnl = daily_pnl()
    if PAUSE_AFTER_DAILY_LOSS and pnl <= MAX_DAILY_LOSS:
        return True, f"Daily loss limit hit: {pnl:.2f} {QUOTE_CURRENCY}"
    if PAUSE_AFTER_DAILY_TARGET and pnl >= MAX_DAILY_PROFIT_TARGET:
        return True, f"Daily profit target hit: {pnl:.2f} {QUOTE_CURRENCY}"
    if today_buy_count() >= MAX_NEW_BUYS_PER_DAY:
        return True, f"Max buys per day reached: {MAX_NEW_BUYS_PER_DAY}"
    return False, ""

# =========================
# SIGNALS
# =========================
def compute_short_momentum(symbol: str, current_price: float) -> float:
    curve = state[symbol].get("price_curve", [])
    if len(curve) < MOMENTUM_LOOKBACK_POINTS:
        return 0.0
    old = float(curve[-MOMENTUM_LOOKBACK_POINTS]["value"])
    return 0.0 if old <= 0 else (current_price / old) - 1.0

def calculate_confidence(scan: Dict[str, Any]) -> tuple[float, str]:
    quality = float(scan.get("quality_score", 0.0))
    spread = float(scan.get("spread", 1.0))
    momentum = float(scan.get("short_momentum", 0.0))
    pullback = float(scan.get("pullback", 0.0))

    confidence = 0.0
    confidence += min(0.35, quality * 10.0)
    confidence += 0.22 if spread <= PREFER_SPREAD_UNDER else 0.10 if spread <= MAX_SPREAD else 0.0
    confidence += 0.23 if momentum >= 0 else 0.08 if momentum >= MIN_SHORT_MOMENTUM else 0.0
    confidence += 0.15 if MIN_PULLBACK <= pullback <= MAX_PULLBACK else 0.0
    confidence = max(0.0, min(1.0, confidence))
    label = "HIGH" if confidence >= 0.75 else "MEDIUM" if confidence >= 0.58 else "LOW"
    return confidence, label

def compute_scan(symbol: str) -> Dict[str, Any]:
    symbol = ensure_symbol(symbol)
    quote = get_orderbook_quote(symbol)
    price = quote["mid"]
    spread = quote["spread"]

    st = state[symbol]
    if st["ref"] is None:
        st["ref"] = price
    if price > st["ref"]:
        st["ref"] = price
    ref = float(st["ref"])

    curve = st["price_curve"]
    curve.append({"t": now_chart_time(), "value": price})
    if len(curve) > 300:
        curve.pop(0)

    short_momentum = compute_short_momentum(symbol, price)
    pullback = max(0.0, (ref - price) / ref) if ref > 0 else 0.0
    tightness_score = max(0.0, PREFER_SPREAD_UNDER - spread)

    quality_score = 0.0
    if MIN_PULLBACK <= pullback <= MAX_PULLBACK:
        quality_score += pullback * 3.5
    if spread <= MAX_SPREAD:
        quality_score += tightness_score * 4.0
    if short_momentum >= 0:
        quality_score += short_momentum * 0.8
    elif short_momentum < MIN_SHORT_MOMENTUM:
        quality_score -= 0.02

    buy_trigger = ref * BUY_DIP
    ready_to_buy = (
        symbol not in open_positions and
        price <= buy_trigger and
        spread <= MAX_SPREAD and
        MIN_PULLBACK <= pullback <= MAX_PULLBACK and
        short_momentum >= MIN_SHORT_MOMENTUM and
        len(curve) >= MIN_TICKS_BEFORE_BUY
    )
    if REQUIRE_BOUNCE_CONFIRMATION:
        ready_to_buy = ready_to_buy and short_momentum >= 0

    temp = {"symbol": symbol, "quality_score": quality_score, "spread": spread, "short_momentum": short_momentum, "pullback": pullback}
    confidence, confidence_label = calculate_confidence(temp)

    sniper_pass = (
        confidence >= SNIPER_MIN_CONFIDENCE and
        quality_score >= SNIPER_MIN_QUALITY and
        spread <= MAX_SPREAD
    )
    a_plus_pass = (
        confidence >= A_PLUS_MIN_CONFIDENCE and
        quality_score >= A_PLUS_MIN_QUALITY and
        spread <= A_PLUS_MAX_SPREAD and
        short_momentum >= 0
    )

    return {
        "symbol": symbol,
        "price": price,
        "bid": quote["bid"],
        "ask": quote["ask"],
        "spread": spread,
        "ref": ref,
        "pullback": pullback,
        "short_momentum": short_momentum,
        "quality_score": quality_score,
        "buy_trigger": buy_trigger,
        "ready_to_buy": ready_to_buy,
        "confidence": confidence,
        "confidence_label": confidence_label,
        "sniper_pass": sniper_pass,
        "a_plus_pass": a_plus_pass,
        "price_curve": curve,
        "held": symbol in open_positions,
    }

def pick_candidates(scans: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    picks = [s for s in scans if s.get("ready_to_buy") and s.get("sniper_pass") and s.get("a_plus_pass")]
    picks.sort(key=lambda x: (-float(x["confidence"]), -float(x["quality_score"]), float(x["spread"])))
    return picks

# =========================
# ORDERS
# =========================
def calculate_notional() -> float:
    equity = estimate_equity()
    free = get_free_quote_balance()
    target = equity * TARGET_POSITION_VALUE_PCT
    cap = equity * MAX_POSITION_VALUE_PCT
    usable = max(0.0, free - CASH_BUFFER)
    return round(max(0.0, min(target, cap, usable)), 2)

def record_event(side: str, symbol: str, qty: float, price: float, reason: str, pnl: float = 0.0, pnl_pct: float = 0.0):
    event = {
        "day": today_str(),
        "time": now_time(),
        "timestamp": now_iso(),
        "side": side,
        "symbol": symbol,
        "qty": qty,
        "price": price,
        "amount": qty * price,
        "reason": reason,
        "pnl": pnl,
        "pnlPct": pnl_pct,
    }
    trade_events.append(event)
    if len(trade_events) > 1000:
        trade_events.pop(0)
    return event

def market_buy(symbol: str, notional: float, reason: str):
    q = get_orderbook_quote(symbol)
    price = q["ask"]
    qty = round_amount(symbol, notional / price)
    if qty <= 0 or qty * price < MIN_ORDER_NOTIONAL:
        raise ValueError(f"Order too small: {qty} {symbol}")

    if not DRY_RUN:
        exchange.create_market_buy_order(symbol, qty)

    open_positions[symbol] = {
        "symbol": symbol,
        "qty": qty,
        "entry": price,
        "openedAt": now_iso(),
        "highest": price,
        "partialTaken": False,
    }
    state[symbol]["highest"] = price
    state[symbol]["ref"] = price
    record_event("BUY", symbol, qty, price, reason)
    print(f"BUY | {symbol} | qty={qty} | price={price:.6f} | notional={qty*price:.2f} | {reason}")

def market_sell(symbol: str, qty: float, reason: str):
    pos = open_positions.get(symbol)
    if not pos:
        return
    q = get_orderbook_quote(symbol)
    price = q["bid"]
    sell_qty = round_amount(symbol, min(float(qty), float(pos["qty"])))
    if sell_qty <= 0 or sell_qty * price < MIN_ORDER_NOTIONAL:
        return

    if not DRY_RUN:
        exchange.create_market_sell_order(symbol, sell_qty)

    entry = float(pos["entry"])
    pnl = (price - entry) * sell_qty
    pnl_pct = ((price / entry) - 1.0) * 100.0 if entry > 0 else 0.0
    record_event("SELL", symbol, sell_qty, price, reason, pnl=pnl, pnl_pct=pnl_pct)

    remaining = float(pos["qty"]) - sell_qty
    if remaining <= 1e-9:
        del open_positions[symbol]
        state[symbol]["highest"] = None
        state[symbol]["partial_taken"] = False
    else:
        pos["qty"] = remaining
        pos["partialTaken"] = True
        state[symbol]["partial_taken"] = True

    print(f"SELL | {symbol} | qty={sell_qty} | price={price:.6f} | pnl={pnl:.4f} ({pnl_pct:.2f}%) | {reason}")

def manage_positions():
    for symbol, pos in list(open_positions.items()):
        try:
            q = get_orderbook_quote(symbol)
            price = q["mid"]
            entry = float(pos["entry"])
            qty = float(pos["qty"])
            if entry <= 0 or qty <= 0:
                continue

            pnl_pct = ((price / entry) - 1.0) * 100.0
            highest = max(float(pos.get("highest", entry)), price)
            pos["highest"] = highest
            state[symbol]["highest"] = highest

            print(f"POSITION CHECK | {symbol} | pnl={pnl_pct:.2f}% | stop={FAST_STOP_LOSS_PCT:.2f}%")

            # Hard stop always first.
            if pnl_pct <= FAST_STOP_LOSS_PCT:
                market_sell(symbol, qty, "HARD FAST STOP LOSS")
                continue

            # Partial profit.
            if PARTIAL_PROFIT_ENABLED and not pos.get("partialTaken") and pnl_pct >= PARTIAL_PROFIT_TRIGGER_PCT:
                partial_qty = qty * PARTIAL_PROFIT_SELL_PCT
                market_sell(symbol, partial_qty, "PARTIAL PROFIT TAKE")
                continue

            # Trailing profit.
            if pnl_pct >= TRAIL_START_PCT:
                giveback = POST_PARTIAL_TRAIL_GIVEBACK_PCT if pos.get("partialTaken") else TRAIL_GIVEBACK_PCT
                trail_floor = highest * (1.0 - giveback / 100.0)
                if price <= trail_floor:
                    market_sell(symbol, qty, "TRAILING PROFIT SELL")
                    continue

        except Exception as e:
            add_error("manage_positions", e, symbol)

def money_mode_buy(scans: List[Dict[str, Any]], manual: bool = False) -> str:
    if emergency_stop:
        return "BUY BLOCKED | emergency stop"
    blocked, reason = risk_blocked()
    if blocked:
        return f"BUY BLOCKED | {reason}"
    if len(open_positions) >= MAX_POSITIONS:
        return f"BUY BLOCKED | max positions reached ({MAX_POSITIONS})"

    picks = pick_candidates(scans)
    if manual and not picks:
        picks = [s for s in scans if s.get("ready_to_buy") and float(s.get("spread", 1)) <= MAX_SPREAD]
        picks.sort(key=lambda x: (-float(x.get("confidence", 0)), -float(x.get("quality_score", 0))))

    if not picks:
        return "No crypto sniper candidates ready."

    messages = []
    bought = 0
    for scan in picks:
        if bought >= MAX_NEW_BUYS_PER_LOOP:
            break
        symbol = scan["symbol"]
        if symbol in open_positions:
            continue
        notional = calculate_notional()
        if notional < MIN_ORDER_NOTIONAL:
            messages.append(f"SKIP {symbol} | notional too small {notional:.2f}")
            continue
        try:
            market_buy(symbol, notional, f"{'MANUAL' if manual else 'AUTO'} CRYPTO SNIPER BUY confidence={scan['confidence']:.2f}")
            bought += 1
            messages.append(f"BUY {symbol} {notional:.2f} {QUOTE_CURRENCY}")
        except Exception as e:
            add_error("money_mode_buy", e, symbol)
            messages.append(f"BUY ERROR {symbol}: {e}")
    return " | ".join(messages) if messages else "No buys placed."

# =========================
# STATUS
# =========================
def positions_payload() -> List[Dict[str, Any]]:
    items = []
    for symbol, pos in list(open_positions.items()):
        try:
            q = get_orderbook_quote(symbol)
            price = q["mid"]
        except Exception:
            price = float(pos.get("entry", 0))
        entry = float(pos.get("entry", 0))
        qty = float(pos.get("qty", 0))
        pnl = (price - entry) * qty if entry > 0 else 0.0
        pnl_pct = ((price / entry) - 1) * 100.0 if entry > 0 else 0.0
        highest = float(pos.get("highest", entry))
        trailing_active = pnl_pct >= TRAIL_START_PCT
        giveback = POST_PARTIAL_TRAIL_GIVEBACK_PCT if pos.get("partialTaken") else TRAIL_GIVEBACK_PCT
        trail_floor = highest * (1.0 - giveback / 100.0) if trailing_active else 0.0
        items.append({
            "symbol": symbol,
            "qty": qty,
            "entry": entry,
            "price": price,
            "marketValue": qty * price,
            "pnl": pnl,
            "pnlPct": pnl_pct,
            "highest": highest,
            "trailingActive": trailing_active,
            "trailFloor": trail_floor,
            "partialTaken": bool(pos.get("partialTaken")),
        })
    items.sort(key=lambda x: x["marketValue"], reverse=True)
    return items

def build_status(scans: List[Dict[str, Any]]) -> Dict[str, Any]:
    equity = estimate_equity()
    return {
        "ok": True,
        "id": "binance-crypto-sniper",
        "name": BOT_NAME,
        "exchange": "binance",
        "testnet": BINANCE_TESTNET,
        "dryRun": DRY_RUN,
        "botEnabled": bot_enabled,
        "manualOverride": manual_override,
        "emergencyStop": emergency_stop,
        "market": {"isOpen": True, "label": "CRYPTO 24/7"},
        "quoteCurrency": QUOTE_CURRENCY,
        "account": {
            "equity": equity,
            "freeQuoteBalance": get_free_quote_balance(),
            "dailyPnl": daily_pnl(),
        },
        "config": {
            "checkInterval": CHECK_INTERVAL,
            "maxPositions": MAX_POSITIONS,
            "fastStopLossPct": FAST_STOP_LOSS_PCT,
            "trailStartPct": TRAIL_START_PCT,
            "trailGivebackPct": TRAIL_GIVEBACK_PCT,
            "partialProfitEnabled": PARTIAL_PROFIT_ENABLED,
            "partialProfitTriggerPct": PARTIAL_PROFIT_TRIGGER_PCT,
        },
        "universe": UNIVERSE,
        "positions": positions_payload(),
        "scans": scans,
        "trades": trade_events[-100:],
        "errors": error_events[-50:],
        "logs": [
            f"MODE | BINANCE_SPOT_CRYPTO | testnet={BINANCE_TESTNET} | dry_run={DRY_RUN}",
            f"POSITIONS | {len(open_positions)}/{MAX_POSITIONS}",
            f"EQUITY | {equity:.2f} {QUOTE_CURRENCY} | daily={daily_pnl():.2f}",
            f"RISK | stop={FAST_STOP_LOSS_PCT}% | trail={TRAIL_START_PCT}%/{TRAIL_GIVEBACK_PCT}%",
        ],
        "updatedAt": now_iso(),
    }

def update_status(scans: List[Dict[str, Any]]):
    latest_status.clear()
    latest_status.update(build_status(scans))

# =========================
# ROUTES
# =========================
@app.get("/")
def root():
    return {"ok": True, "message": f"{BOT_NAME} running", "status": "/status", "testnet": BINANCE_TESTNET, "dryRun": DRY_RUN}

@app.get("/health")
def health():
    return {"ok": True, "bot": BOT_NAME, "testnet": BINANCE_TESTNET, "dryRun": DRY_RUN}

@app.get("/market-status")
def market_status():
    return {"isOpen": True, "label": "CRYPTO 24/7", "timestamp": now_iso()}

@app.get("/status")
def status():
    return latest_status

@app.get("/quick-status")
def quick_status():
    return {
        "ok": True,
        "botEnabled": bot_enabled,
        "manualOverride": manual_override,
        "emergencyStop": emergency_stop,
        "positionsCount": len(open_positions),
        "scanCount": len(latest_scans),
        "testnet": BINANCE_TESTNET,
        "dryRun": DRY_RUN,
        "updatedAt": now_iso(),
    }

@app.post("/pause")
def pause(request: Request):
    verify_api_key(request)
    global bot_enabled
    bot_enabled = False
    latest_status["botEnabled"] = False
    return {"ok": True, "message": "Bot paused"}

@app.post("/resume")
def resume(request: Request):
    verify_api_key(request)
    global bot_enabled, emergency_stop
    bot_enabled = True
    emergency_stop = False
    latest_status["botEnabled"] = True
    latest_status["emergencyStop"] = False
    return {"ok": True, "message": "Bot resumed"}

@app.post("/manual-override/on")
def override_on(request: Request):
    verify_api_key(request)
    global manual_override
    manual_override = True
    latest_status["manualOverride"] = True
    return {"ok": True, "message": "Manual override ON"}

@app.post("/manual-override/off")
def override_off(request: Request):
    verify_api_key(request)
    global manual_override
    manual_override = False
    latest_status["manualOverride"] = False
    return {"ok": True, "message": "Manual override OFF"}

@app.post("/manual-buy")
def manual_buy(request: Request):
    verify_api_key(request)
    with bot_lock:
        result = money_mode_buy(latest_scans, manual=True)
        update_status(latest_scans)
        return {"ok": True, "message": result}

@app.post("/sell/{symbol_path:path}")
def sell_symbol(symbol_path: str, request: Request):
    verify_api_key(request)
    symbol = symbol_path.upper().replace("-", "/")
    with bot_lock:
        if symbol not in open_positions:
            return {"ok": False, "message": f"No open position for {symbol}"}
        market_sell(symbol, float(open_positions[symbol]["qty"]), "MANUAL SELL")
        update_status(latest_scans)
        return {"ok": True, "message": f"Manual sell submitted for {symbol}"}

@app.post("/emergency-sell")
def emergency_sell(request: Request):
    verify_api_key(request)
    global emergency_stop, bot_enabled
    with bot_lock:
        emergency_stop = True
        bot_enabled = False
        results = []
        for symbol in list(open_positions.keys()):
            try:
                market_sell(symbol, float(open_positions[symbol]["qty"]), "EMERGENCY SELL")
                results.append({"symbol": symbol, "ok": True})
            except Exception as e:
                add_error("emergency_sell", e, symbol)
                results.append({"symbol": symbol, "ok": False, "error": str(e)})
        update_status(latest_scans)
        return {"ok": True, "message": "Emergency sell attempted", "results": results}

# =========================
# LOOP
# =========================
def run_loop():
    print(f"{BOT_NAME} started...")
    try:
        init_exchange()
    except Exception as e:
        add_error("init_exchange", e)

    reset_daily_if_needed()
    update_status([])

    while True:
        try:
            with bot_lock:
                reset_daily_if_needed()
                scans = []
                for symbol in UNIVERSE:
                    try:
                        scan = compute_scan(symbol)
                        scans.append(scan)
                        print(f"{symbol} | price={scan['price']:.6f} | quality={scan['quality_score']:.4f} | confidence={scan['confidence']:.2f} | ready={scan['ready_to_buy']}")
                    except Exception as e:
                        add_error("scan", e, symbol)

                latest_scans.clear()
                latest_scans.extend(scans)

                if bot_enabled and not emergency_stop:
                    manage_positions()
                    if not manual_override:
                        result = money_mode_buy(scans, manual=False)
                        if result:
                            print(result)

                update_status(scans)

            time.sleep(CHECK_INTERVAL)
        except Exception as e:
            add_error("main_loop", e)
            time.sleep(10)

@app.on_event("startup")
def startup_event():
    global bot_thread_started
    if bot_thread_started:
        return
    bot_thread_started = True
    threading.Thread(target=run_loop, daemon=True).start()
