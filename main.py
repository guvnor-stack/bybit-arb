import asyncio
import csv
import io
import json
import math
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import httpx
import websockets
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

load_dotenv()

try:
    from polymarket import AsyncSecureClient
except ImportError:
    AsyncSecureClient = None

GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
WS_MARKET_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
KALSHI_API_URL = "https://external-api.kalshi.com/trade-api/v2"

FAST_ASSETS = ["btc", "eth", "sol", "xrp", "doge", "bnb", "hype"]
SHORT_TFS = [("5m", 300), ("15m", 900)]
KALSHI_15M_SERIES = {"BTC": "KXBTC15M", "ETH": "KXETH15M", "SOL": "KXSOL15M", "XRP": "KXXRP15M"}

POLY_PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
POLY_WALLET_ADDRESS = os.environ.get("POLYMARKET_WALLET_ADDRESS", "").strip()
ENV_LIVE_UNLOCKED = os.environ.get("POLYMARKET_LIVE", "false").strip().lower() == "true"
MAX_LIVE_STAKE_USDC = float(os.environ.get("MAX_LIVE_STAKE_USDC", "5.0"))


class PolyConfig(BaseModel):
    freestyle_demo_active: bool = True
    live_trading_active: bool = False
    demo_mode: str = "shadow_live"     # "shadow_live" or "taker_only"
    stake_per_trade_usdc: float = 10.0
    min_net_profit_pct: float = 0.50
    max_concurrent_trades: int = 8
    scan_interval_sec: float = 0.5


class KalshiArbConfig(BaseModel):
    shadow_active: bool = True
    stake_per_trade_usdc: float = 20.0
    min_net_profit_pct: float = 1.00
    max_concurrent_trades: int = 6
    scan_interval_sec: float = 2.0


poly_cfg = PolyConfig()
kalshi_cfg = KalshiArbConfig()


def new_wallet(bal: float = 100.0) -> dict:
    return {
        "starting_balance": bal, "free_usdc": bal, "locked_usdc": 0.0,
        "realized_pnl": 0.0, "total_fees_paid": 0.0, "wins": 0, "losses": 0,
        "open_positions": [],
        "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": bal}],
    }


poly_demo = new_wallet(100.0)
kalshi_demo = new_wallet(100.0)

active_markets_meta: Dict[str, dict] = {}
local_books: Dict[str, dict] = {}
latest_poly_markets: List[dict] = []
kalshi_markets_cache: Dict[str, dict] = {}   # asset -> metadata
latest_kalshi_pairs: List[dict] = []

poly_history: List[dict] = []
kalshi_history: List[dict] = []
poly_logs: List[str] = []
kalshi_logs: List[str] = []
poly_ws_clients: List[WebSocket] = []
kalshi_ws_clients: List[WebSocket] = []

last_ws_msg_ts: float = 0.0
kalshi_latency_ms: int = 0
poly_active_slugs: set = set()
kalshi_active_pairs: set = set()
poly_cooldown: Dict[str, float] = {}
kalshi_cooldown: Dict[str, float] = {}
live_active_slugs: Dict[str, float] = {}
live_cooldown: Dict[str, float] = {}

poly_lock = asyncio.Lock()
kalshi_lock = asyncio.Lock()
live_lock = asyncio.Lock()

live_client = None
live_wallet_status = "NOT CONNECTED (SHADOW ONLY)"
http_client: Optional[httpx.AsyncClient] = None


def log_poly(msg: str):
    entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
    poly_logs.insert(0, entry)
    if len(poly_logs) > 120:
        poly_logs.pop()
    print(f"[POLY] {entry}")


def log_kalshi(msg: str):
    entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
    kalshi_logs.insert(0, entry)
    if len(kalshi_logs) > 120:
        kalshi_logs.pop()
    print(f"[KALSHI-ARB] {entry}")


def calc_poly_fee(shares: float, price: float, rate: float, exponent: float) -> float:
    if rate <= 0 or price <= 0 or price >= 1:
        return 0.0
    return shares * rate * ((price * (1.0 - price)) ** exponent)


def calc_kalshi_fee(contracts: float, price: float) -> float:
    """Kalshi official fee: 0.07 * C * P * (1 - P) rounded up to nearest cent."""
    if contracts <= 0 or price <= 0 or price >= 1:
        return 0.0
    raw = 0.07 * contracts * price * (1.0 - price)
    return math.ceil(raw * 100.0 - 1e-9) / 100.0


def simulate_poly_buy(
    asks_dict: Dict[str, float], shares: float, fee_rate: float, exponent: float, max_price: Optional[float] = None
) -> Optional[dict]:
    if not asks_dict or shares <= 0:
        return None
    lvls = sorted(((float(p), sz) for p, sz in asks_dict.items() if sz > 0), key=lambda x: x[0])
    rem, raw_cost, fee_cost = shares, 0.0, 0.0
    for p, sz in lvls:
        if max_price is not None and p > max_price + 1e-6:
            break
        take = min(rem, sz)
        raw_cost += take * p
        fee_cost += calc_poly_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4 or not lvls:
        return None
    return {"avg_price": raw_cost / shares, "raw_cost": raw_cost, "fee_cost": fee_cost, "total_cost": raw_cost + fee_cost}


def simulate_poly_sell(bids_list: List[dict], shares: float, fee_rate: float, exponent: float) -> dict:
    lvls = sorted(
        ((float(x["price"]), float(x["size"])) for x in (bids_list or []) if float(x["size"]) > 0),
        key=lambda x: x[0], reverse=True,
    )
    rem, gross, fee = shares, 0.0, 0.0
    for p, sz in lvls:
        take = min(rem, sz)
        gross += take * p
        fee += calc_poly_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        gross += rem * 0.01
    return {"gross": gross, "fee": fee, "net": max(0.0, gross - fee), "avg_price": gross / max(shares, 0.01)}


def parse_kalshi_book(raw_json: dict) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]], List[Tuple[float, float]], List[Tuple[float, float]]]:
    """
    Kalshi returns bids only (yes_dollars & no_dollars).
    A NO bid at P = YES ask at (1 - P). A YES bid at P = NO ask at (1 - P).
    """
    fp = raw_json.get("orderbook_fp") or {}
    yb_raw = fp.get("yes_dollars") or []
    nb_raw = fp.get("no_dollars") or []

    yes_bids = sorted(((float(p), float(sz)) for p, sz in yb_raw if float(sz) > 0), key=lambda x: x[0], reverse=True)
    no_bids = sorted(((float(p), float(sz)) for p, sz in nb_raw if float(sz) > 0), key=lambda x: x[0], reverse=True)
    yes_asks = sorted(((round(1.0 - float(p), 4), float(sz)) for p, sz in nb_raw if float(sz) > 0), key=lambda x: x[0])
    no_asks = sorted(((round(1.0 - float(p), 4), float(sz)) for p, sz in yb_raw if float(sz) > 0), key=lambda x: x[0])
    return yes_asks, no_asks, yes_bids, no_bids


def simulate_kalshi_buy(asks: List[Tuple[float, float]], contracts: float, max_price: Optional[float] = None) -> Optional[dict]:
    if not asks or contracts <= 0:
        return None
    rem, raw_cost = contracts, 0.0
    for p, sz in asks:
        if max_price is not None and p > max_price + 1e-6:
            break
        take = min(rem, sz)
        raw_cost += take * p
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        return None
    avg_p = raw_cost / contracts
    fee = calc_kalshi_fee(contracts, avg_p)
    return {"avg_price": avg_p, "raw_cost": raw_cost, "fee_cost": fee, "total_cost": raw_cost + fee}


def simulate_kalshi_sell(bids: List[Tuple[float, float]], contracts: float) -> dict:
    rem, gross = contracts, 0.0
    for p, sz in bids:
        take = min(rem, sz)
        gross += take * p
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        gross += rem * 0.01
    avg_p = gross / max(contracts, 0.01)
    fee = calc_kalshi_fee(contracts, avg_p)
    return {"gross": gross, "fee": fee, "net": max(0.0, gross - fee), "avg_price": avg_p}


async def init_live_client():
    global live_client, live_wallet_status
    if not POLY_PRIVATE_KEY or not POLY_WALLET_ADDRESS:
        live_wallet_status = "NOT CONNECTED (SHADOW ONLY)"
        return
    if AsyncSecureClient is None:
        live_wallet_status = "SDK MISSING (polymarket-client)"
        return
    try:
        live_client = await AsyncSecureClient.create(private_key=POLY_PRIVATE_KEY, wallet=POLY_WALLET_ADDRESS)
        if ENV_LIVE_UNLOCKED:
            live_wallet_status = f"READY ({POLY_WALLET_ADDRESS[:6]}...{POLY_WALLET_ADDRESS[-4:]})"
        else:
            live_wallet_status = "CONNECTED BUT LOCKED (SET POLYMARKET_LIVE=true)"
    except Exception as e:
        live_client = None
        live_wallet_status = f"WALLET ERROR: {str(e)[:35]}"


# ======================== POLYMARKET DISCOVERY & WS ========================

def parse_gamma_market(m: dict, slug: str, asset_label: str, tf_label: str) -> Optional[dict]:
    if m.get("closed"):
        return None
    raw_tokens = m.get("positionIds") or m.get("clobTokenIds")
    if not raw_tokens:
        return None
    token_ids = json.loads(raw_tokens) if isinstance(raw_tokens, str) else raw_tokens
    outcomes = json.loads(m["outcomes"]) if isinstance(m.get("outcomes"), str) else (m.get("outcomes") or ["Up", "Down"])
    if len(token_ids) != 2 or len(outcomes) < 2:
        return None

    up_idx, dn_idx = 0, 1
    for idx, name in enumerate(outcomes):
        low = str(name).strip().lower()
        if low in ("up", "yes"):
            up_idx = idx
        elif low in ("down", "no"):
            dn_idx = idx

    fs = m.get("feeSchedule") or {}
    fees_enabled = m.get("feesEnabled", True)
    rate = float(fs.get("rate", 0.05 if fees_enabled else 0.0))
    exp = float(fs.get("exponent", 1))
    min_sz = float(m.get("orderMinSize") or 5.0)
    end_dt = m.get("endDate")
    if not end_dt:
        return None
    secs_left = max(0, int(datetime.fromisoformat(end_dt.replace("Z", "+00:00")).timestamp() - time.time()))
    if secs_left <= 20:
        return None
    return {
        "slug": slug, "asset": asset_label, "tf": tf_label,
        "up_token": str(token_ids[up_idx]), "down_token": str(token_ids[dn_idx]),
        "fee_rate": rate, "fee_exp": exp, "min_order_size": min_sz,
        "secs_left": secs_left, "end_ts": time.time() + secs_left,
        "url": f"https://polymarket.com/event/{slug}",
    }


async def fetch_all_fast_markets(client: httpx.AsyncClient) -> Dict[str, dict]:
    now = int(time.time())
    jobs = [(a.upper(), tf, f"{a}-updown-{tf}-{(now // d) * d}") for a in FAST_ASSETS for tf, d in SHORT_TFS]
    sem = asyncio.Semaphore(12)

    async def get_ev(a, tf, slug):
        async with sem:
            try:
                r = await client.get(f"{GAMMA_URL}/events", params={"slug": slug}, timeout=6.0)
                arr = r.json()
                mkts = arr[0].get("markets") if arr else None
                return parse_gamma_market(mkts[0], slug, a, tf) if mkts else None
            except Exception:
                return None

    found = await asyncio.gather(*[get_ev(a, tf, s) for a, tf, s in jobs])
    return {x["slug"]: x for x in found if x is not None}


async def seed_initial_books(client: httpx.AsyncClient, token_ids: List[str]):
    sem = asyncio.Semaphore(15)

    async def get_book(tid):
        async with sem:
            try:
                r = await client.get(f"{CLOB_URL}/book", params={"token_id": tid}, timeout=5.0)
                data = r.json()
                local_books[tid] = {
                    "bids": {str(x["price"]): float(x["size"]) for x in (data.get("bids") or [])},
                    "asks": {str(x["price"]): float(x["size"]) for x in (data.get("asks") or [])},
                }
            except Exception:
                pass

    await asyncio.gather(*[get_book(t) for t in token_ids])


def apply_ws_event(msg: dict):
    global last_ws_msg_ts
    last_ws_msg_ts = time.time()
    ev = msg.get("event_type")
    if ev == "book":
        tid = msg.get("asset_id")
        if tid:
            local_books[tid] = {
                "bids": {str(x["price"]): float(x["size"]) for x in (msg.get("bids") or [])},
                "asks": {str(x["price"]): float(x["size"]) for x in (msg.get("asks") or [])},
            }
    elif ev == "price_change":
        for ch in (msg.get("price_changes") or []):
            tid = ch.get("asset_id") or msg.get("asset_id")
            if not tid or tid not in local_books:
                continue
            side_key = "bids" if ch.get("side") == "BUY" else "asks"
            price_str = str(ch.get("price"))
            sz = float(ch.get("size") or 0)
            if sz <= 0:
                local_books[tid][side_key].pop(price_str, None)
            else:
                local_books[tid][side_key][price_str] = sz


def evaluate_poly_markets() -> List[dict]:
    now_ts = time.time()
    out = []
    for slug, m in list(active_markets_meta.items()):
        try:
            b_up, b_dn = local_books.get(m["up_token"]), local_books.get(m["down_token"])
            if not b_up or not b_dn:
                continue
            up_asks = [float(p) for p, sz in b_up["asks"].items() if sz > 0]
            dn_asks = [float(p) for p, sz in b_dn["asks"].items() if sz > 0]
            if not (up_asks and dn_asks):
                continue

            up_ask, dn_ask = min(up_asks), min(dn_asks)
            raw_ask_sum = up_ask + dn_ask
            shares = poly_cfg.stake_per_trade_usdc / max(raw_ask_sum, 0.01)
            t_up = simulate_poly_buy(b_up["asks"], shares, m["fee_rate"], m["fee_exp"])
            t_dn = simulate_poly_buy(b_dn["asks"], shares, m["fee_rate"], m["fee_exp"])
            taker_net_pct, taker_net_usdc, taker_fees, taker_cost = -99.0, 0.0, 0.0, 0.0
            if t_up and t_dn:
                taker_cost = t_up["total_cost"] + t_dn["total_cost"]
                taker_fees = t_up["fee_cost"] + t_dn["fee_cost"]
                taker_net_usdc = shares - taker_cost
                taker_net_pct = (taker_net_usdc / taker_cost) * 100

            out.append({
                **m, "secs_left": max(0, int(m["end_ts"] - now_ts)),
                "up_ask": round(up_ask, 4), "dn_ask": round(dn_ask, 4),
                "raw_ask_sum": round(raw_ask_sum, 4), "shares": round(shares, 2),
                "taker_fees_usdc": round(taker_fees, 4), "taker_cost_usdc": round(taker_cost, 4),
                "taker_net_usdc": round(taker_net_usdc, 4), "taker_net_pct": round(taker_net_pct, 2),
            })
        except Exception:
            continue
    out.sort(key=lambda x: x["taker_net_pct"], reverse=True)
    return out


# ======================== POLYMARKET-ONLY SHADOW & LIVE ========================

async def enter_poly_shadow(mkt: dict):
    slug, now_ts = mkt["slug"], time.time()
    if poly_cfg.demo_mode != "shadow_live":
        async with poly_lock:
            if slug in poly_active_slugs or len(poly_demo["open_positions"]) >= poly_cfg.max_concurrent_trades:
                return
            cost, fees = mkt["taker_cost_usdc"], mkt["taker_fees_usdc"]
            if cost <= 0 or poly_demo["free_usdc"] < cost:
                return
            poly_demo["free_usdc"] -= cost
            poly_demo["locked_usdc"] += cost
            poly_demo["total_fees_paid"] = round(poly_demo["total_fees_paid"] + fees, 4)
            poly_active_slugs.add(slug)
            pos = {
                "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                "type": "TAKER INSTANT", "shares": mkt["shares"], "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                "cost_usdc": round(cost, 4), "fees_usdc": round(fees, 4),
                "expected_pnl": round(mkt["shares"] - cost, 4), "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
            }
            poly_demo["open_positions"].append(pos)
        log_poly(f"DEMO ENTRY {mkt['asset']} {mkt['tf']} | Cost: ${cost:.2f}")
        return

    async with poly_lock:
        if slug in poly_active_slugs or len(poly_demo["open_positions"]) >= poly_cfg.max_concurrent_trades or now_ts < poly_cooldown.get(slug, 0):
            return
        shares = round(poly_cfg.stake_per_trade_usdc / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc, dn_usdc = round(shares * mkt["up_ask"], 2), round(shares * mkt["dn_ask"], 2)
        if shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0 or poly_demo["free_usdc"] < poly_cfg.stake_per_trade_usdc:
            poly_cooldown[slug] = now_ts + 5
            return
        poly_active_slugs.add(slug)

    up_leg = {"label": "UP", "token": mkt["up_token"], "usdc": up_usdc, "price": mkt["up_ask"]}
    dn_leg = {"label": "DOWN", "token": mkt["down_token"], "usdc": dn_usdc, "price": mkt["dn_ask"]}
    low_leg, high_leg = (up_leg, dn_leg) if up_usdc <= dn_usdc else (dn_leg, up_leg)

    try:
        await asyncio.sleep(0.025)
        r_low = await http_client.get(f"{CLOB_URL}/book", params={"token_id": low_leg["token"]})
        low_asks = {str(x["price"]): float(x["size"]) for x in (r_low.json().get("asks") or [])}
        low_fill = simulate_poly_buy(low_asks, shares, mkt["fee_rate"], mkt["fee_exp"], low_leg["price"])
        if not low_fill:
            async with poly_lock:
                poly_active_slugs.discard(slug)
                poly_cooldown[slug] = time.time() + 6
                poly_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW ({low_leg['label']} 1st)", "shares": shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": 0.0, "cost_usdc": 0.0, "status": "SHADOW SAFE MISS (0% PnL)", "pnl": 0.0, "slug": slug,
                })
            log_poly(f"[SHADOW MISS] {mkt['asset']} {mkt['tf']} lower ({low_leg['label']}) vanished ($0 spent).")
            return

        await asyncio.sleep(0.025)
        r_high = await http_client.get(f"{CLOB_URL}/book", params={"token_id": high_leg["token"]})
        high_asks = {str(x["price"]): float(x["size"]) for x in (r_high.json().get("asks") or [])}
        high_fill = simulate_poly_buy(high_asks, shares, mkt["fee_rate"], mkt["fee_exp"], high_leg["price"])

        if high_fill:
            total_cost = round(low_fill["total_cost"] + high_fill["total_cost"], 4)
            total_fees = round(low_fill["fee_cost"] + high_fill["fee_cost"], 4)
            async with poly_lock:
                if poly_demo["free_usdc"] < total_cost:
                    poly_active_slugs.discard(slug)
                    return
                poly_demo["free_usdc"] -= total_cost
                poly_demo["locked_usdc"] += total_cost
                poly_demo["total_fees_paid"] = round(poly_demo["total_fees_paid"] + total_fees, 4)
                pos = {
                    "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW LIVE ({low_leg['label']} 1st)", "shares": shares,
                    "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"], "cost_usdc": total_cost, "fees_usdc": total_fees,
                    "expected_pnl": round(shares - total_cost, 4), "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
                }
                poly_demo["open_positions"].append(pos)
            log_poly(f"[SHADOW FILLED BOTH] {mkt['asset']} {mkt['tf']} | Cost: ${total_cost:.2f} -> Est +${pos['expected_pnl']:.2f}")
        else:
            await asyncio.sleep(0.025)
            r_exit = await http_client.get(f"{CLOB_URL}/book", params={"token_id": low_leg["token"]})
            sell = simulate_poly_sell(r_exit.json().get("bids") or [], shares, mkt["fee_rate"], mkt["fee_exp"])
            buy_cost = low_fill["total_cost"]
            pnl = sell["net"] - buy_cost
            fees = low_fill["fee_cost"] + sell["fee"]
            async with poly_lock:
                poly_active_slugs.discard(slug)
                poly_cooldown[slug] = time.time() + 10
                poly_demo["free_usdc"] = max(0.0, poly_demo["free_usdc"] + pnl)
                poly_demo["realized_pnl"] = round(poly_demo["realized_pnl"] + pnl, 4)
                poly_demo["total_fees_paid"] = round(poly_demo["total_fees_paid"] + fees, 4)
                if pnl >= 0:
                    poly_demo["wins"] += 1
                else:
                    poly_demo["losses"] += 1
                poly_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(poly_demo["starting_balance"] + poly_demo["realized_pnl"], 2)})
                poly_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW ({low_leg['label']} 1st)", "shares": shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": round(fees, 4), "cost_usdc": round(buy_cost, 4), "status": "SHADOW PANIC EXIT", "pnl": round(pnl, 4), "slug": slug,
                })
            log_poly(f"[SHADOW PANIC EXIT] Sold {low_leg['label']} @ ${sell['avg_price']:.3f} | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
    except Exception as e:
        async with poly_lock:
            poly_active_slugs.discard(slug)
            poly_cooldown[slug] = time.time() + 5
        log_poly(f"[SHADOW ERR] {e}")


async def check_poly_settlements():
    now_ts = time.time()
    async with poly_lock:
        snap = list(poly_demo["open_positions"])
    for pos in snap:
        if now_ts < pos["settle_at"] + 10:
            continue
        try:
            r = await http_client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            if arr and arr[0].get("markets") and arr[0]["markets"][0].get("closed"):
                payout = pos["shares"]
                pnl = payout - pos["cost_usdc"]
                async with poly_lock:
                    if pos in poly_demo["open_positions"]:
                        poly_demo["open_positions"].remove(pos)
                        poly_demo["locked_usdc"] = max(0.0, poly_demo["locked_usdc"] - pos["cost_usdc"])
                        poly_demo["free_usdc"] += payout
                        poly_demo["realized_pnl"] = round(poly_demo["realized_pnl"] + pnl, 4)
                        if pnl >= 0:
                            poly_demo["wins"] += 1
                        else:
                            poly_demo["losses"] += 1
                        poly_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(poly_demo["starting_balance"] + poly_demo["realized_pnl"], 2)})
                        poly_active_slugs.discard(pos["slug"])
                        poly_history.insert(0, {**pos, "status": "SETTLED ($1.00/pair)", "pnl": round(pnl, 4)})
                        log_poly(f"SETTLED {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


def _resp_filled(resp) -> bool:
    if isinstance(resp, Exception) or resp is None:
        return False
    return bool(getattr(resp, "ok", False) and str(getattr(resp, "status", "")).lower() in ("matched", "filled"))


async def enter_live_poly(mkt: dict):
    if not (ENV_LIVE_UNLOCKED and poly_cfg.live_trading_active and live_client is not None):
        return
    now_ts, slug = time.time(), mkt["slug"]
    async with live_lock:
        for s in [k for k, v in live_active_slugs.items() if now_ts > v + 20]:
            live_active_slugs.pop(s, None)
        if slug in live_active_slugs or len(live_active_slugs) >= poly_cfg.max_concurrent_trades or now_ts < live_cooldown.get(slug, 0):
            return
        budget = min(poly_cfg.stake_per_trade_usdc, MAX_LIVE_STAKE_USDC)
        shares = round(budget / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc, dn_usdc = round(shares * mkt["up_ask"], 2), round(shares * mkt["dn_ask"], 2)
        if shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0:
            live_cooldown[slug] = now_ts + 5
            return
        up_leg = {"label": "UP", "token": mkt["up_token"], "usdc": up_usdc, "price": mkt["up_ask"]}
        dn_leg = {"label": "DOWN", "token": mkt["down_token"], "usdc": dn_usdc, "price": mkt["dn_ask"]}
        low_leg, high_leg = (up_leg, dn_leg) if up_usdc <= dn_usdc else (dn_leg, up_leg)
        live_active_slugs[slug] = mkt["end_ts"]

    try:
        r1 = await live_client.place_market_order(asset_id=low_leg["token"], side="BUY", amount=f"{low_leg['usdc']:.2f}", max_price=f"{low_leg['price']:.2f}", order_type="FOK")
    except Exception as e:
        r1 = e
    if not _resp_filled(r1):
        live_active_slugs.pop(slug, None)
        live_cooldown[slug] = time.time() + 5
        log_poly(f"[LIVE SAFE MISS] Lower ({low_leg['label']}) missed ($0 spent).")
        return
    try:
        r2 = await live_client.place_market_order(asset_id=high_leg["token"], side="BUY", amount=f"{high_leg['usdc']:.2f}", max_price=f"{high_leg['price']:.2f}", order_type="FOK")
    except Exception as e:
        r2 = e
    if _resp_filled(r2):
        log_poly(f"[LIVE SUCCESS] Both legs filled on {mkt['asset']} {mkt['tf']}!")
    else:
        sh = float(getattr(r1, "size_matched", None) or getattr(r1, "taking_amount", None) or shares)
        for attempt in range(1, 4):
            try:
                sr = await live_client.place_market_order(asset_id=low_leg["token"], side="SELL", shares=f"{sh:.2f}", min_price="0.01", order_type="FAK")
                if getattr(sr, "ok", False):
                    log_poly(f"[LIVE PANIC EXIT OK] Sold {low_leg['label']} on attempt {attempt}!")
                    break
            except Exception:
                pass
            await asyncio.sleep(0.1)
        live_active_slugs.pop(slug, None)
        live_cooldown[slug] = time.time() + 10


# ======================== KALSHI x POLYMARKET ARB ENGINE ========================

async def refresh_kalshi_15m_markets():
    global kalshi_markets_cache
    new_cache = {}
    for asset, series in KALSHI_15M_SERIES.items():
        try:
            r = await http_client.get(f"{KALSHI_API_URL}/markets", params={"series_ticker": series, "status": "open", "limit": 4}, timeout=5.0)
            mkts = r.json().get("markets") or []
            if not mkts:
                continue
            # Pick soonest-closing open window
            mkts.sort(key=lambda x: x.get("close_time") or "")
            m = mkts[0]
            close_dt = m.get("close_time")
            end_ts = datetime.fromisoformat(close_dt.replace("Z", "+00:00")).timestamp() if close_dt else 0
            if end_ts - time.time() <= 20:
                continue
            new_cache[asset] = {
                "asset": asset,
                "ticker": m["ticker"],
                "title": m.get("title") or f"{asset} 15m Up/Down",
                "end_ts": end_ts,
                "url": f"https://kalshi.com/markets/{series.lower()}",
            }
        except Exception:
            continue
    kalshi_markets_cache = new_cache


async def scan_kalshi_poly_pairs():
    global latest_kalshi_pairs, kalshi_latency_ms
    if not kalshi_markets_cache:
        await refresh_kalshi_15m_markets()
    else:
        # Refresh if any cached Kalshi market is close to expiry
        if any(time.time() > v["end_ts"] - 15 for v in kalshi_markets_cache.values()):
            await refresh_kalshi_15m_markets()

    poly_15m_map = {m["asset"]: m for m in latest_poly_markets if m["tf"] == "15m"}
    t0 = time.time()

    async def eval_pair(asset: str, km: dict) -> Optional[dict]:
        pm = poly_15m_map.get(asset)
        if not pm:
            return None
        # Ensure we match the exact same 15-minute window
        if abs(km["end_ts"] - pm["end_ts"]) > 120:
            return None
        try:
            r = await http_client.get(f"{KALSHI_API_URL}/markets/{km['ticker']}/orderbook", timeout=5.0)
            k_yes_asks, k_no_asks, k_yes_bids, k_no_bids = parse_kalshi_book(r.json())
            if not (k_yes_asks and k_no_asks):
                return None
            b_up = local_books.get(pm["up_token"])
            b_dn = local_books.get(pm["down_token"])
            if not b_up or not b_dn:
                return None

            k_yes_ask = k_yes_asks[0][0]
            k_no_ask = k_no_asks[0][0]
            p_up_ask = pm["up_ask"]
            p_dn_ask = pm["dn_ask"]

            # Direction A: Buy YES on Kalshi + Buy DOWN on Polymarket
            raw_a = k_yes_ask + p_dn_ask
            sh_a = max(5.0, round(kalshi_cfg.stake_per_trade_usdc / max(raw_a, 0.01), 2))
            ka_sim = simulate_kalshi_buy(k_yes_asks, sh_a)
            pa_sim = simulate_poly_buy(b_dn["asks"], sh_a, pm["fee_rate"], pm["fee_exp"])
            net_pct_a, net_usdc_a, cost_a, fee_a = -99.0, 0.0, 0.0, 0.0
            if ka_sim and pa_sim:
                cost_a = ka_sim["total_cost"] + pa_sim["total_cost"]
                fee_a = ka_sim["fee_cost"] + pa_sim["fee_cost"]
                net_usdc_a = sh_a - cost_a
                net_pct_a = (net_usdc_a / cost_a) * 100

            # Direction B: Buy UP on Polymarket + Buy NO on Kalshi
            raw_b = p_up_ask + k_no_ask
            sh_b = max(5.0, round(kalshi_cfg.stake_per_trade_usdc / max(raw_b, 0.01), 2))
            pb_sim = simulate_poly_buy(b_up["asks"], sh_b, pm["fee_rate"], pm["fee_exp"])
            kb_sim = simulate_kalshi_buy(k_no_asks, sh_b)
            net_pct_b, net_usdc_b, cost_b, fee_b = -99.0, 0.0, 0.0, 0.0
            if pb_sim and kb_sim:
                cost_b = pb_sim["total_cost"] + kb_sim["total_cost"]
                fee_b = pb_sim["fee_cost"] + kb_sim["fee_cost"]
                net_usdc_b = sh_b - cost_b
                net_pct_b = (net_usdc_b / cost_b) * 100

            best_dir = "K_YES + P_DN" if net_pct_a >= net_pct_b else "P_UP + K_NO"
            best_pct = max(net_pct_a, net_pct_b)
            best_usdc = net_usdc_a if net_pct_a >= net_pct_b else net_usdc_b
            best_cost = cost_a if net_pct_a >= net_pct_b else cost_b
            best_fee = fee_a if net_pct_a >= net_pct_b else fee_b
            best_sh = sh_a if net_pct_a >= net_pct_b else sh_b

            return {
                "asset": asset,
                "kalshi_ticker": km["ticker"],
                "poly_slug": pm["slug"],
                "poly_up_token": pm["up_token"],
                "poly_dn_token": pm["down_token"],
                "poly_fee_rate": pm["fee_rate"],
                "poly_fee_exp": pm["fee_exp"],
                "secs_left": max(0, int(min(km["end_ts"], pm["end_ts"]) - time.time())),
                "end_ts": min(km["end_ts"], pm["end_ts"]),
                "k_yes_ask": round(k_yes_ask, 4), "k_no_ask": round(k_no_ask, 4),
                "p_up_ask": round(p_up_ask, 4), "p_dn_ask": round(p_dn_ask, 4),
                "sum_a": round(raw_a, 4), "sum_b": round(raw_b, 4),
                "best_dir": best_dir, "best_pct": round(best_pct, 2), "best_usdc": round(best_usdc, 4),
                "best_cost": round(best_cost, 4), "best_fee": round(best_fee, 4), "best_shares": round(best_sh, 2),
                "kalshi_url": km["url"], "poly_url": pm["url"],
            }
        except Exception:
            return None

    res = await asyncio.gather(*[eval_pair(a, km) for a, km in list(kalshi_markets_cache.items())])
    kalshi_latency_ms = int((time.time() - t0) * 1000)
    valid = [x for x in res if x is not None]
    valid.sort(key=lambda x: x["best_pct"], reverse=True)
    latest_kalshi_pairs = valid

    if kalshi_cfg.shadow_active:
        for pair in valid:
            if pair["secs_left"] >= 25 and pair["best_pct"] >= kalshi_cfg.min_net_profit_pct:
                asyncio.create_task(enter_kalshi_poly_shadow(pair))


async def enter_kalshi_poly_shadow(pair: dict):
    """
    Cross-Venue Shadow Live (Kalshi x Polymarket):
    Always fires the LOWER dollar leg FIRST (25ms delay + live book re-check).
    If higher leg on the 2nd venue vanished 25ms later -> Panic-Exit lower leg into live bids!
    """
    pair_key = f"{pair['kalshi_ticker']}|{pair['poly_slug']}"
    now_ts = time.time()

    async with kalshi_lock:
        if pair_key in kalshi_active_pairs or len(kalshi_demo["open_positions"]) >= kalshi_cfg.max_concurrent_trades:
            return
        if now_ts < kalshi_cooldown.get(pair_key, 0):
            return
        shares = round(pair["best_shares"], 2)
        if pair["best_dir"] == "K_YES + P_DN":
            k_leg = {"venue": "KALSHI", "side": "YES", "price": pair["k_yes_ask"], "usdc": round(shares * pair["k_yes_ask"], 2)}
            p_leg = {"venue": "POLY", "side": "DOWN", "token": pair["poly_dn_token"], "price": pair["p_dn_ask"], "usdc": round(shares * pair["p_dn_ask"], 2)}
        else:
            k_leg = {"venue": "KALSHI", "side": "NO", "price": pair["k_no_ask"], "usdc": round(shares * pair["k_no_ask"], 2)}
            p_leg = {"venue": "POLY", "side": "UP", "token": pair["poly_up_token"], "price": pair["p_up_ask"], "usdc": round(shares * pair["p_up_ask"], 2)}

        if shares < 5.0 or k_leg["usdc"] < 1.0 or p_leg["usdc"] < 1.0 or kalshi_demo["free_usdc"] < kalshi_cfg.stake_per_trade_usdc:
            kalshi_cooldown[pair_key] = now_ts + 5
            return
        kalshi_active_pairs.add(pair_key)

    low_leg, high_leg = (k_leg, p_leg) if k_leg["usdc"] <= p_leg["usdc"] else (p_leg, k_leg)

    async def check_fill(leg: dict):
        await asyncio.sleep(0.025)
        if leg["venue"] == "KALSHI":
            r = await http_client.get(f"{KALSHI_API_URL}/markets/{pair['kalshi_ticker']}/orderbook")
            y_asks, n_asks, _, _ = parse_kalshi_book(r.json())
            asks = y_asks if leg["side"] == "YES" else n_asks
            return simulate_kalshi_buy(asks, shares, leg["price"])
        else:
            r = await http_client.get(f"{CLOB_URL}/book", params={"token_id": leg["token"]})
            asks = {str(x["price"]): float(x["size"]) for x in (r.json().get("asks") or [])}
            return simulate_poly_buy(asks, shares, pair["poly_fee_rate"], pair["poly_fee_exp"], leg["price"])

    try:
        low_fill = await check_fill(low_leg)
        if not low_fill:
            async with kalshi_lock:
                kalshi_active_pairs.discard(pair_key)
                kalshi_cooldown[pair_key] = time.time() + 6
                kalshi_history.insert(0, {
                    "entered_at": time.strftime("%H:%M:%S"), "asset": pair["asset"], "dir": pair["best_dir"],
                    "shares": shares, "fees_usdc": 0.0, "cost_usdc": 0.0,
                    "status": f"SAFE MISS ({low_leg['venue']} {low_leg['side']})", "pnl": 0.0,
                })
            log_kalshi(f"[MISS] {pair['asset']} {low_leg['venue']} {low_leg['side']} vanished ($0 spent).")
            return

        high_fill = await check_fill(high_leg)
        if high_fill:
            total_cost = round(low_fill["total_cost"] + high_fill["total_cost"], 4)
            total_fees = round(low_fill["fee_cost"] + high_fill["fee_cost"], 4)
            async with kalshi_lock:
                if kalshi_demo["free_usdc"] < total_cost:
                    kalshi_active_pairs.discard(pair_key)
                    return
                kalshi_demo["free_usdc"] -= total_cost
                kalshi_demo["locked_usdc"] += total_cost
                kalshi_demo["total_fees_paid"] = round(kalshi_demo["total_fees_paid"] + total_fees, 4)
                pos = {
                    "id": str(uuid.uuid4())[:6], "pair_key": pair_key, "asset": pair["asset"],
                    "kalshi_ticker": pair["kalshi_ticker"], "poly_slug": pair["poly_slug"],
                    "dir": pair["best_dir"], "shares": shares, "cost_usdc": total_cost, "fees_usdc": total_fees,
                    "expected_pnl": round(shares - total_cost, 4), "settle_at": pair["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
                }
                kalshi_demo["open_positions"].append(pos)
            log_kalshi(f"[BOTH FILLED] {pair['asset']} ({pair['best_dir']}) | Cost: ${total_cost:.2f} -> Est +${pos['expected_pnl']:.2f}")
        else:
            await asyncio.sleep(0.025)
            if low_leg["venue"] == "KALSHI":
                r_ex = await http_client.get(f"{KALSHI_API_URL}/markets/{pair['kalshi_ticker']}/orderbook")
                _, _, y_bids, n_bids = parse_kalshi_book(r_ex.json())
                sell = simulate_kalshi_sell(y_bids if low_leg["side"] == "YES" else n_bids, shares)
            else:
                r_ex = await http_client.get(f"{CLOB_URL}/book", params={"token_id": low_leg["token"]})
                sell = simulate_poly_sell(r_ex.json().get("bids") or [], shares, pair["poly_fee_rate"], pair["poly_fee_exp"])

            buy_cost = low_fill["total_cost"]
            pnl = sell["net"] - buy_cost
            fees = low_fill["fee_cost"] + sell["fee"]
            async with kalshi_lock:
                kalshi_active_pairs.discard(pair_key)
                kalshi_cooldown[pair_key] = time.time() + 10
                kalshi_demo["free_usdc"] = max(0.0, kalshi_demo["free_usdc"] + pnl)
                kalshi_demo["realized_pnl"] = round(kalshi_demo["realized_pnl"] + pnl, 4)
                kalshi_demo["total_fees_paid"] = round(kalshi_demo["total_fees_paid"] + fees, 4)
                if pnl >= 0:
                    kalshi_demo["wins"] += 1
                else:
                    kalshi_demo["losses"] += 1
                kalshi_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(kalshi_demo["starting_balance"] + kalshi_demo["realized_pnl"], 2)})
                kalshi_history.insert(0, {
                    "entered_at": time.strftime("%H:%M:%S"), "asset": pair["asset"], "dir": pair["best_dir"],
                    "shares": shares, "fees_usdc": round(fees, 4), "cost_usdc": round(buy_cost, 4),
                    "status": f"PANIC EXIT ({low_leg['venue']})", "pnl": round(pnl, 4),
                })
            log_kalshi(f"[PANIC EXIT] {high_leg['venue']} vanished -> Sold {low_leg['venue']} @ ${sell['avg_price']:.3f} | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
    except Exception as e:
        async with kalshi_lock:
            kalshi_active_pairs.discard(pair_key)
            kalshi_cooldown[pair_key] = time.time() + 5
        log_kalshi(f"[SHADOW ERR] {e}")


async def check_kalshi_settlements():
    """Checks BOTH Kalshi and Polymarket outcomes so even Oracle Splits are caught honestly!"""
    now_ts = time.time()
    async with kalshi_lock:
        snap = list(kalshi_demo["open_positions"])
    for pos in snap:
        if now_ts < pos["settle_at"] + 20:
            continue
        try:
            rk, rp = await asyncio.gather(
                http_client.get(f"{KALSHI_API_URL}/markets/{pos['kalshi_ticker']}", timeout=5.0),
                http_client.get(f"{GAMMA_URL}/events", params={"slug": pos["poly_slug"]}, timeout=5.0),
            )
            km = rk.json().get("market") or {}
            parr = rp.json()
            pm = parr[0]["markets"][0] if (parr and parr[0].get("markets")) else None
            k_res = str(km.get("result") or "").lower()
            if k_res not in ("yes", "no") or not (pm and pm.get("closed")):
                continue

            prices = json.loads(pm["outcomePrices"]) if isinstance(pm.get("outcomePrices"), str) else (pm.get("outcomePrices") or ["0.5", "0.5"])
            p_up_won = float(prices[0]) >= 0.99
            p_dn_won = float(prices[1]) >= 0.99
            if not (p_up_won or p_dn_won):
                continue

            if pos["dir"] == "K_YES + P_DN":
                legs_won = (1 if k_res == "yes" else 0) + (1 if p_dn_won else 0)
            else:
                legs_won = (1 if k_res == "no" else 0) + (1 if p_up_won else 0)

            payout = pos["shares"] * legs_won
            pnl = payout - pos["cost_usdc"]
            status_lbl = "SETTLED ($1.00/pair)" if legs_won == 2 else (f"ORACLE SPLIT ({legs_won}/2 WON!)" if legs_won == 0 else "ORACLE SPLIT (BOTH WON!)")

            async with kalshi_lock:
                if pos in kalshi_demo["open_positions"]:
                    kalshi_demo["open_positions"].remove(pos)
                    kalshi_demo["locked_usdc"] = max(0.0, kalshi_demo["locked_usdc"] - pos["cost_usdc"])
                    kalshi_demo["free_usdc"] += payout
                    kalshi_demo["realized_pnl"] = round(kalshi_demo["realized_pnl"] + pnl, 4)
                    if pnl >= 0:
                        kalshi_demo["wins"] += 1
                    else:
                        kalshi_demo["losses"] += 1
                    kalshi_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(kalshi_demo["starting_balance"] + kalshi_demo["realized_pnl"], 2)})
                    kalshi_active_pairs.discard(pos["pair_key"])
                    kalshi_history.insert(0, {
                        "entered_at": pos["entered_at"], "asset": pos["asset"], "dir": pos["dir"],
                        "shares": pos["shares"], "fees_usdc": pos["fees_usdc"], "cost_usdc": pos["cost_usdc"],
                        "status": status_lbl, "pnl": round(pnl, 4),
                    })
                    log_kalshi(f"{status_lbl} | {pos['asset']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


# ======================== SHARED WORKERS & API ROUTES ========================

async def process_realtime_edge():
    global latest_poly_markets
    valid = evaluate_poly_markets()
    latest_poly_markets = valid
    for m in valid:
        if m["secs_left"] < 25 or m["taker_net_pct"] < poly_cfg.min_net_profit_pct:
            continue
        if poly_cfg.freestyle_demo_active:
            asyncio.create_task(enter_poly_shadow(m))
        if ENV_LIVE_UNLOCKED and poly_cfg.live_trading_active:
            asyncio.create_task(enter_live_poly(m))


async def ws_stream_worker():
    global active_markets_meta, last_ws_msg_ts
    log_poly("Starting 5m & 15m WebSocket Engine...")
    while True:
        try:
            current_window = int(time.time()) // 300
            active_markets_meta = await fetch_all_fast_markets(http_client)
            token_ids = [t for m in active_markets_meta.values() for t in (m["up_token"], m["down_token"])]
            if not token_ids:
                await asyncio.sleep(3)
                continue
            await seed_initial_books(http_client, token_ids)
            await process_realtime_edge()

            async with websockets.connect(WS_MARKET_URL, ping_interval=15, ping_timeout=10, open_timeout=10) as ws:
                await ws.send(json.dumps({"assets_ids": token_ids, "type": "market"}))
                last_ws_msg_ts = time.time()
                log_poly(f"WS Connected! Streaming {len(active_markets_meta)} 5m/15m Polymarket books.")

                async def pinger():
                    while True:
                        await asyncio.sleep(10)
                        await ws.send("PING")

                ping_task = asyncio.create_task(pinger())
                try:
                    while (int(time.time()) // 300) == current_window:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=20.0)
                        except asyncio.TimeoutError:
                            break
                        if raw == "PONG":
                            last_ws_msg_ts = time.time()
                            continue
                        data = json.loads(raw)
                        for ev in (data if isinstance(data, list) else [data]):
                            if isinstance(ev, dict):
                                apply_ws_event(ev)
                        await process_realtime_edge()
                finally:
                    ping_task.cancel()
        except websockets.ConnectionClosed:
            log_poly("WS reconnecting (Polymarket reset the line)...")
            await asyncio.sleep(0.5)
        except Exception as e:
            log_poly(f"WS worker error: {e}")
            await asyncio.sleep(2)


def build_poly_payload() -> dict:
    age = int((time.time() - last_ws_msg_ts) * 1000) if last_ws_msg_ts else 0
    return {
        "config": poly_cfg.model_dump(), "live_status": live_wallet_status,
        "env_live_unlocked": ENV_LIVE_UNLOCKED, "max_live_stake": MAX_LIVE_STAKE_USDC,
        "demo": poly_demo, "latency_ms": age, "markets": (latest_poly_markets or evaluate_poly_markets())[:20],
        "history": poly_history[:50], "logs": poly_logs[:35],
    }


def build_kalshi_payload() -> dict:
    return {
        "config": kalshi_cfg.model_dump(), "demo": kalshi_demo, "latency_ms": kalshi_latency_ms,
        "pairs": latest_kalshi_pairs, "history": kalshi_history[:50], "logs": kalshi_logs[:35],
    }


async def ui_and_settlement_loop():
    global latest_poly_markets
    while True:
        try:
            latest_poly_markets = evaluate_poly_markets()
            await check_poly_settlements()
            p_pay = build_poly_payload()
            for ws in list(poly_ws_clients):
                try:
                    await ws.send_json(p_pay)
                except Exception:
                    if ws in poly_ws_clients:
                        poly_ws_clients.remove(ws)
        except Exception as e:
            log_poly(f"UI loop error: {e}")
        await asyncio.sleep(poly_cfg.scan_interval_sec)


async def kalshi_scanner_loop():
    log_kalshi("Started Kalshi x Polymarket 15m Cross-Venue Scanner (BTC, ETH, SOL, XRP)...")
    while True:
        try:
            await check_kalshi_settlements()
            await scan_kalshi_poly_pairs()
            k_pay = build_kalshi_payload()
            for ws in list(kalshi_ws_clients):
                try:
                    await ws.send_json(k_pay)
                except Exception:
                    if ws in kalshi_ws_clients:
                        kalshi_ws_clients.remove(ws)
        except Exception as e:
            log_kalshi(f"Scanner error: {e}")
        await asyncio.sleep(kalshi_cfg.scan_interval_sec)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    http_client = httpx.AsyncClient(timeout=6.0)
    await init_live_client()
    t1 = asyncio.create_task(ws_stream_worker())
    t2 = asyncio.create_task(ui_and_settlement_loop())
    t3 = asyncio.create_task(kalshi_scanner_loop())
    yield
    t1.cancel()
    t2.cancel()
    t3.cancel()
    await http_client.aclose()


app = FastAPI(title="Polymarket + Kalshi Arbitrage Engine", lifespan=lifespan)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "alive"}


@app.get("/")
async def poly_dashboard():
    with open("templates/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/kalshi")
async def kalshi_dashboard():
    with open("templates/kalshi.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


def rows_to_csv_response(rows: List[dict], filename: str, priority_cols: List[str]) -> StreamingResponse:
    buf = io.StringIO()
    if not rows:
        buf.write("message\nNo records found\n")
    else:
        all_keys, seen = [], set()
        for c in priority_cols:
            if any(c in r for r in rows) and c not in seen:
                all_keys.append(c)
                seen.add(c)
        for r in rows:
            for k, v in r.items():
                if k not in seen and not isinstance(v, (dict, list)):
                    all_keys.append(k)
                    seen.add(k)
        writer = csv.DictWriter(buf, fieldnames=all_keys, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({k: r.get(k, "") for k in all_keys})
    buf.seek(0)
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv", headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.get("/api/export/csv")
@app.get("/api/export/demo.csv")
async def export_poly_csv():
    async with poly_lock:
        rows = list(poly_history) + [{**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in poly_demo["open_positions"]]
    return rows_to_csv_response(rows, "polymarket_5m_15m_shadow.csv", ["id", "entered_at", "asset", "tf", "type", "shares", "up_price", "dn_price", "fees_usdc", "cost_usdc", "status", "pnl", "slug"])


@app.get("/api/kalshi/export/demo.csv")
async def export_kalshi_csv():
    async with kalshi_lock:
        rows = list(kalshi_history) + [{**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in kalshi_demo["open_positions"]]
    return rows_to_csv_response(rows, "kalshi_x_polymarket_shadow.csv", ["entered_at", "asset", "dir", "shares", "fees_usdc", "cost_usdc", "status", "pnl"])


@app.get("/api/export/polymarket.csv")
async def export_real_poly_csv(wallet: str, kind: str = "positions"):
    wallet = wallet.strip()
    if not wallet.startswith("0x") or len(wallet) != 42 or kind not in ("positions", "trades", "activity"):
        return JSONResponse({"error": "Invalid wallet or kind"}, status_code=400)
    url, all_rows, cursor = f"https://data-api.polymarket.com/v2/{kind}", [], None
    async with httpx.AsyncClient(timeout=15.0) as client:
        for _ in range(30):
            params = {"user": wallet, "limit": 500}
            if cursor:
                params["cursor"] = cursor
            r = await client.get(url, params=params)
            if r.status_code != 200:
                return JSONResponse({"error": f"API error {r.status_code}"}, status_code=502)
            payload = r.json()
            batch = payload.get("data") if isinstance(payload, dict) else payload
            if not batch:
                break
            all_rows.extend(batch)
            cursor = payload.get("pagination", {}).get("next_cursor") if isinstance(payload, dict) else None
            if not cursor:
                break
    return rows_to_csv_response(all_rows, f"polymarket_{kind}_{wallet[:8]}.csv", ["timestamp", "created_at", "title", "slug", "outcome", "side", "size", "avg_price", "price", "realized_pnl", "cash_pnl", "status"])


@app.post("/api/config")
async def update_poly_cfg(new_cfg: PolyConfig):
    global poly_cfg
    if new_cfg.live_trading_active and not ENV_LIVE_UNLOCKED:
        new_cfg.live_trading_active = False
    poly_cfg = new_cfg
    return {"status": "ok"}


@app.post("/api/kalshi/config")
async def update_kalshi_cfg(new_cfg: KalshiArbConfig):
    global kalshi_cfg
    kalshi_cfg = new_cfg
    log_kalshi(f"Config updated | Stake: ${kalshi_cfg.stake_per_trade_usdc} | MinProfit: {kalshi_cfg.min_net_profit_pct}%")
    return {"status": "ok"}


@app.post("/api/demo/reset")
async def reset_poly(starting_balance: float = 100.0):
    async with poly_lock:
        poly_demo.update(new_wallet(starting_balance))
        poly_active_slugs.clear()
        poly_cooldown.clear()
        poly_history.clear()
    return {"status": "ok"}


@app.post("/api/kalshi/reset")
async def reset_kalshi(starting_balance: float = 100.0):
    async with kalshi_lock:
        kalshi_demo.update(new_wallet(starting_balance))
        kalshi_active_pairs.clear()
        kalshi_cooldown.clear()
        kalshi_history.clear()
    log_kalshi(f"Kalshi x Poly wallet reset to ${starting_balance:.2f}")
    return {"status": "ok"}


@app.post("/api/test/{slug}")
async def test_poly(slug: str):
    m = next((x for x in latest_poly_markets if x["slug"] == slug), None)
    if m:
        asyncio.create_task(enter_poly_shadow(m))
    return {"status": "ok" if m else "error"}


@app.post("/api/kalshi/test/{asset}")
async def test_kalshi(asset: str):
    p = next((x for x in latest_kalshi_pairs if x["asset"] == asset.upper()), None)
    if p:
        asyncio.create_task(enter_kalshi_poly_shadow(p))
    return {"status": "ok" if p else "error"}


@app.websocket("/ws")
async def ws_poly(websocket: WebSocket):
    await websocket.accept()
    poly_ws_clients.append(websocket)
    try:
        await websocket.send_json(build_poly_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in poly_ws_clients:
            poly_ws_clients.remove(websocket)


@app.websocket("/ws/kalshi")
async def ws_kalshi(websocket: WebSocket):
    await websocket.accept()
    kalshi_ws_clients.append(websocket)
    try:
        await websocket.send_json(build_kalshi_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in kalshi_ws_clients:
            kalshi_ws_clients.remove(websocket)
