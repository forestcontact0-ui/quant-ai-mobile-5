
import asyncio
import os
import json
import logging
import secrets
import sqlite3
from datetime import datetime, timezone

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse

app = FastAPI(title="QUANT AI TRADING")

BASE_URL = "https://api.geckoterminal.com/api/v2"

NETWORKS = {
    "solana": "Solana",
    "bsc": "BNB Chain",
    "eth": "Ethereum",
    "base": "Base",
}

# Paper trading settings
STARTING_BALANCE = 1000.0
TRADE_AMOUNT = 50.0
trade_amount = TRADE_AMOUNT
portfolio_basis = STARTING_BALANCE
TAKE_PROFIT = 80.0
STOP_LOSS = -25.0
MAX_POSITIONS = 5
SCAN_INTERVAL = 90

balance = STARTING_BALANCE
positions = {}
history = []
latest_coins = []
last_scan = None
scan_error = None
bot_running = True
scan_lock = asyncio.Lock()

log = logging.getLogger("quant")
ADMIN_KEY = os.getenv("ADMIN_KEY", "")
DB_PATH = os.getenv("DB_PATH", "state.db")
CHECK_INTERVAL = 30
sold = set()      # pools never bought again
missing = {}      # failed price lookups per position
tasks = []


def db():
    con = sqlite3.connect(DB_PATH)
    con.execute("CREATE TABLE IF NOT EXISTS s (id INTEGER PRIMARY KEY, data TEXT)")
    return con


def save_state():
    data = json.dumps({"balance": balance, "positions": positions,
                       "history": history, "sold": list(sold),
                       "trade_amount": trade_amount,
                       "portfolio_basis": portfolio_basis,
                       "bot_running": bot_running})
    con = db()
    with con:
        con.execute("REPLACE INTO s VALUES (1, ?)", (data,))
    con.close()


def load_state():
    global balance, positions, history, bot_running, trade_amount, portfolio_basis
    con = db()
    row = con.execute("SELECT data FROM s WHERE id=1").fetchone()
    con.close()
    if row:
        d = json.loads(row[0])
        balance, positions = d["balance"], d["positions"]
        history, bot_running = d["history"], d["bot_running"]
        sold.update(d["sold"])
        trade_amount = d.get("trade_amount", TRADE_AMOUNT)
        portfolio_basis = d.get("portfolio_basis", STARTING_BALANCE)


def require_admin(x_admin_key: str = Header("")):
    if not ADMIN_KEY or not secrets.compare_digest(
            x_admin_key.encode(), ADMIN_KEY.encode()):
        raise HTTPException(401, "Admin key required")


def number(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def get_token_data(pool, included):
    relationships = pool.get("relationships", {})
    base = relationships.get("base_token", {}).get("data", {})
    token_id = base.get("id")

    for item in included:
        if item.get("id") == token_id:
            return item.get("attributes", {})

    return {}


def pool_to_coin(pool, included, network):
    a = pool.get("attributes", {})
    token = get_token_data(pool, included)

    price = number(a.get("base_token_price_usd"))
    liquidity = number(a.get("reserve_in_usd"))
    volume = number(
        a.get("volume_usd", {}).get("h24")
        if isinstance(a.get("volume_usd"), dict)
        else 0
    )

    created = a.get("pool_created_at")
    age_hours = 9999

    if created:
        try:
            dt = datetime.fromisoformat(
                created.replace("Z", "+00:00")
            )
            age_hours = (
                datetime.now(timezone.utc) - dt
            ).total_seconds() / 3600
        except Exception:
            pass

    address = a.get("address", "")
    token_address = token.get("address", "")
    symbol = token.get("symbol", "UNKNOWN")
    name = token.get("name", symbol)

    return {
        "id": pool.get("id", ""),
        "network": network,
        "network_name": NETWORKS.get(network, network),
        "pool_address": address,
        "token_address": token_address,
        "symbol": symbol,
        "name": name,
        "price": price,
        "liquidity": liquidity,
        "volume_24h": volume,
        "age_hours": round(age_hours, 2),
        "created_at": created,
        "dex": pool.get("relationships", {}).get(
            "dex", {}
        ).get("data", {}).get("id", "Unknown"),
    }



async def fetch_new_pools(network):
    url = f"{BASE_URL}/networks/{network}/new_pools"

    headers = {
        "Accept": "application/json;version=20230302",
        "User-Agent": "QUANT-AI-Paper-Trading/1.0",
    }

    async with httpx.AsyncClient(
        timeout=30,
        headers=headers
    ) as client:

        for attempt in range(4):
            response = await client.get(
                url,
                params={
                    "page": 1,
                    "include": "base_token,dex",
                },
            )

            if response.status_code == 429:
                if attempt == 3:
                    response.raise_for_status()

                retry_after = response.headers.get("Retry-After")

                try:
                    wait_time = float(retry_after)
                except (TypeError, ValueError):
                    wait_time = 10 * (2 ** attempt)

                await asyncio.sleep(min(wait_time, 120))
                continue

            response.raise_for_status()
            result = response.json()
            break

    included = result.get("included", [])
    pools = result.get("data", [])

    coins = []

    for pool in pools:
        coin = pool_to_coin(pool, included, network)

        if coin["price"] > 0:
            coins.append(coin)

    return coins



def is_candidate(coin):
    try:
        price = float(coin.get("price", 0))
        liquidity = float(coin.get("liquidity", 0))
        volume = float(coin.get("volume_24h", 0))
        age = float(coin.get("age_hours", 999999))

        token_address = str(
            coin.get("token_address", "")
        ).strip()

        pool_address = str(
            coin.get("pool_address", "")
        ).strip()

        symbol = str(
            coin.get("symbol", "")
        ).strip()

        return (
            price > 0
            and liquidity >= 10000
            and volume >= 5000
            and 0 <= age <= 24
            and bool(token_address)
            and bool(pool_address)
            and bool(symbol)
            and symbol.upper() != "UNKNOWN"
        )

    except (TypeError, ValueError):
        return False


async def get_pool_price(network, address):
    url = f"{BASE_URL}/networks/{network}/pools/{address}"

    headers = {
        "Accept": "application/json;version=20230302",
        "User-Agent": "QUANT-AI-Paper-Trading/1.0",
    }

    async with httpx.AsyncClient(
        timeout=15,
        headers=headers
    ) as client:
        response = await client.get(url)
        response.raise_for_status()
        data = response.json()

    attributes = data.get("data", {}).get("attributes", {})
    return number(attributes.get("base_token_price_usd"))


def add_history(action, coin, price, amount, profit=0):
    history.insert(0, {
        "time": datetime.now(timezone.utc).isoformat(),
        "action": action,
        "symbol": coin["symbol"],
        "network": coin["network_name"],
        "price": price,
        "amount": amount,
        "profit": profit,
    })

    del history[100:]



def paper_buy(coin):
    global balance

    key = coin["network"] + ":" + coin["pool_address"]

    # Prevent buying the same coin twice
    if key in positions or key in sold:
        return False

    # Prevent exceeding maximum positions
    if len(positions) >= MAX_POSITIONS:
        return False

    # Validate price
    try:
        price = float(coin["price"])
    except (TypeError, ValueError):
        return False

    if price <= 0:
        return False

    if any(k.startswith(coin["network"] + ":") and p["symbol"] == coin["symbol"]
           for k, p in positions.items()):
        return False

    # Validate trade amount and balance
    if trade_amount <= 0 or balance < trade_amount:
        return False

    # Simulated 0.5% entry fee
    fee = trade_amount * 0.005
    invested = trade_amount - fee
    quantity = invested / price

    if quantity <= 0:
        return False

    balance -= trade_amount

    positions[key] = {
        "key": key,
        "symbol": coin["symbol"],
        "name": coin["name"],
        "network": coin["network"],
        "network_name": coin["network_name"],
        "pool_address": coin["pool_address"],
        "token_address": coin["token_address"],
        "entry_price": price,
        "current_price": price,
        "quantity": quantity,
        "invested": trade_amount,
        "opened_at": datetime.now(timezone.utc).isoformat(),
        "pnl_percent": 0.0,
        "pnl_usd": -fee,
    }

    add_history(
        "PAPER BUY",
        coin,
        price,
        trade_amount,
    )

    return True


def paper_sell(key, reason):
    global balance

    position = positions.get(key)

    if not position:
        return

    current_price = position["current_price"]
    quantity = position["quantity"]

    gross = quantity * current_price

    # Simulated 0.5% exit fee
    exit_fee = gross * 0.005
    received = gross - exit_fee

    profit = received - position["invested"]

    balance += received

    coin = {
        "symbol": position["symbol"],
        "network_name": position["network_name"],
    }

    add_history(
        "PAPER SELL - " + reason,
        coin,
        current_price,
        received,
        profit,
    )

    del positions[key]
    sold.add(key)
    missing.pop(key, None)


async def update_positions():
    for key in list(positions.keys()):
        position = positions.get(key)

        if not position:
            continue

        try:
            price = await get_pool_price(
                position["network"],
                position["pool_address"],
            )

            if price <= 0:
                raise ValueError("no price")
            missing.pop(key, None)

            position["current_price"] = price

            entry = position["entry_price"]

            change = ((price - entry) / entry) * 100

            position["pnl_percent"] = round(change, 2)

            estimated_value = (
                position["quantity"] * price
            )

            position["pnl_usd"] = round(
                estimated_value
                - position["invested"]
                - estimated_value * 0.005,
                2,
            )

            if change >= TAKE_PROFIT:
                paper_sell(key, "TAKE PROFIT +80%")

            elif change <= STOP_LOSS:
                paper_sell(key, "STOP LOSS -25%")

        except Exception as exc:
            log.warning("price check %s: %s", key, exc)
            gone = isinstance(exc, ValueError) or (
                isinstance(exc, httpx.HTTPStatusError)
                and exc.response.status_code == 404)
            if gone:
                missing[key] = missing.get(key, 0) + 1
                if missing[key] >= 3:
                    position["current_price"] = 0.0
                    paper_sell(key, "POOL LOST")



async def perform_scan():
    global latest_coins, last_scan, scan_error

    async with scan_lock:
        networks = list(NETWORKS.keys())

        # Scan one network per cycle
        slot = int(
            datetime.now(timezone.utc).timestamp()
            // SCAN_INTERVAL
        )

        network = networks[slot % len(networks)]

        try:
            coins = await fetch_new_pools(network)

            latest_coins = sorted(
                coins,
                key=lambda x: (
                    x["liquidity"],
                    x["volume_24h"],
                ),
                reverse=True,
            )[:100]

            scan_error = None

            # Automatic paper buying
            if bot_running:
                for coin in latest_coins:
                    if len(positions) >= MAX_POSITIONS:
                        break

                    if is_candidate(coin):
                        paper_buy(coin)
                save_state()

        except Exception as exc:
            log.warning("scan %s: %s", network, exc)
            scan_error = (
                network + ": " + str(exc)[:200]
            )

        last_scan = datetime.now(
            timezone.utc
        ).isoformat()


async def background_scanner():
    while True:
        try:
            await perform_scan()
        except Exception as exc:
            global scan_error
            scan_error = str(exc)[:250]

        await asyncio.sleep(SCAN_INTERVAL)


async def position_monitor():
    # Runs on its own, so stop loss works even when scanning fails
    while True:
        try:
            async with scan_lock:
                await update_positions()
                save_state()
        except Exception:
            log.exception("monitor")
        await asyncio.sleep(CHECK_INTERVAL)


@app.on_event("startup")
async def startup_event():
    load_state()
    tasks.append(asyncio.create_task(background_scanner()))
    tasks.append(asyncio.create_task(position_monitor()))


def get_total_value():
    value = balance

    for p in positions.values():
        value += (
            p["quantity"] * p["current_price"]
        ) * 0.995

    return round(value, 2)


@app.get("/", response_class=HTMLResponse)
async def home():
    return HTMLResponse(PAGE)


@app.get("/api/status")
async def status():
    total = get_total_value()

    return {
        "mode": "PAPER TRADING ONLY",
        "trade_amount": trade_amount,
        "bot_running": bot_running,
        "balance": round(balance, 2),
        "starting_balance": STARTING_BALANCE,
        "total_value": total,
        "total_pnl": round(total - portfolio_basis, 2),
        "available_balance": round(balance, 2),
        "open_positions": len(positions),
        "max_positions": MAX_POSITIONS,
        "take_profit": TAKE_PROFIT,
        "stop_loss": STOP_LOSS,
        "last_scan": last_scan,
        "scan_error": scan_error,
        "scan_interval_seconds": SCAN_INTERVAL,
    }


@app.get("/api/coins")
async def coins():
    return {
        "coins": latest_coins,
        "count": len(latest_coins),
    }


@app.get("/api/positions")
async def open_positions():
    return {
        "positions": list(positions.values()),
    }


@app.get("/api/history")
async def trade_history():
    return {"history": history}


@app.post("/api/scan", dependencies=[Depends(require_admin)])
async def manual_scan():
    try:
        await perform_scan()

        return {
            "success": True,
            "count": len(latest_coins),
            "error": scan_error,
        }

    except Exception as exc:
        return JSONResponse(
            status_code=500,
            content={"error": str(exc)[:250]},
        )


@app.post("/api/bot/toggle", dependencies=[Depends(require_admin)])
async def toggle_bot():
    global bot_running

    bot_running = not bot_running
    save_state()

    return {"bot_running": bot_running}


@app.post("/api/portfolio", dependencies=[Depends(require_admin)])
async def set_portfolio(value: float):
    global balance, portfolio_basis
    if not 1 <= value <= 1000:
        raise HTTPException(400, "Portfolio must be between 1 and 1000")
    async with scan_lock:
        holdings_value = sum(
            p["quantity"] * p["current_price"] * 0.995
            for p in positions.values()
        )
        balance = round(value - holdings_value, 2)
        portfolio_basis = round(value, 2)
        save_state()
    return {
        "portfolio": round(get_total_value(), 2),
        "balance": round(balance, 2),
        "holdings_value": round(holdings_value, 2),
    }


@app.post("/api/amount", dependencies=[Depends(require_admin)])
async def set_amount(value: float):
    global trade_amount
    if not 1 <= value <= 1000:
        raise HTTPException(400, "Amount must be between 1 and 1000")
    async with scan_lock:
        trade_amount = round(value, 2)
        save_state()
    return {"trade_amount": trade_amount, "enough_cash": balance >= trade_amount,
            "cash": round(balance, 2)}


@app.post("/api/close", dependencies=[Depends(require_admin)])
async def close_position(key: str):
    async with scan_lock:
        position = positions.get(key)
        if not position:
            raise HTTPException(404, "Position not found")
        fresh = True
        try:
            price = await get_pool_price(*key.split(":", 1))
            if price > 0:
                position["current_price"] = price
            else:
                fresh = False
        except Exception as exc:
            log.warning("close %s: %s", key, exc)
            fresh = False
        paper_sell(key, "MANUAL CLOSE")
        save_state()
    return {"closed": True, "fresh_price": fresh}


@app.post("/api/reset", dependencies=[Depends(require_admin)])
async def reset_paper_wallet():
    global balance, positions, history

    async with scan_lock:
        balance = STARTING_BALANCE
        positions = {}
        history = []
        sold.clear()
        missing.clear()
        save_state()

    return {
        "success": True,
        "balance": balance,
    }


PAGE = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QUANT AI TRADING</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;background:#080d18;color:#e8eef8;
 font-family:Arial,sans-serif;padding:15px
}
header{padding:18px 4px}
h1{margin:0;color:#20d6a0;font-size:25px}
.sub{color:#8292a8;font-size:12px;margin-top:7px}
.card{
 background:#111d30;border:1px solid #293b55;
 border-radius:15px;padding:17px;margin:13px 0
}
h2{font-size:17px;margin:0 0 15px}
.grid{
 display:grid;grid-template-columns:1fr 1fr;
 gap:10px
}
.stat{
 background:#0b1526;padding:13px;border-radius:10px
}
.stat small{color:#8292a8}
.stat strong{display:block;font-size:21px;margin-top:8px}
.green{color:#20d6a0}
.red{color:#ff657a}
button{
 background:#159b75;color:white;border:0;
 padding:13px 17px;border-radius:9px;
 font-weight:bold;font-size:14px;margin:5px 3px
}
button.secondary{background:#30435d}
button.danger{background:#a83e50}
button:disabled{opacity:.5}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{
 padding:11px 7px;text-align:left;
 border-bottom:1px solid #293b55
}
th{color:#8ea0b9}
.muted{color:#8ea0b9}
.tag{
 display:inline-block;background:#153c38;
 color:#41e4b5;padding:5px 8px;
 border-radius:6px;font-size:11px
}
.warning{
 background:#382d19;color:#ffd27c;
 padding:12px;border-radius:9px;font-size:12px;
 line-height:1.6
}
.error{color:#ff8a9a;font-size:12px}
.scroll{overflow-x:auto}
footer{color:#77869a;font-size:11px;line-height:1.7}
</style>
</head>
<body>

<header>
<h1>QUANT AI TRADING</h1>
<div class="sub">NEW COINS DISCOVERY · PAPER AUTO TRADING</div>
</header>

<div class="warning">
DEMO MODE ONLY — No real money, no real orders.
Target +80% · Stop loss -25%.
</div>

<div class="card">
<h2>PHANTOM WALLET</h2>
<button onclick="phantom()" id="phbtn">Connect Phantom</button>
<p class="muted" id="phaddr" style="word-break:break-all">Shows your address only. No transactions.</p>
</div>

<div class="card">
<h2>VIRTUAL WALLET</h2>
<div class="grid">
<div class="stat">
<small>Total portfolio</small>
<strong id="total">$1000</strong>
</div>
<div class="stat">
<small>Available balance</small>
<strong id="cash">$1000</strong>
</div>
<div class="stat">
<small>Total profit / loss</small>
<strong id="pnl">$0</strong>
</div>
<div class="stat">
<small>Open positions</small>
<strong id="open">0 / 5</strong>
</div>
</div>
<p>Set total portfolio ($1 to $1000)<br>
<input id="portfolioInput" type="number" min="1" max="1000" step="0.01" value="1000"
 inputmode="decimal" style="padding:10px;width:130px;font-size:16px">
<button onclick="savePortfolio()">Save portfolio</button></p>
</div>

<div class="card">
<h2>AUTOMATIC TRADING</h2>
<p class="muted" id="botstatus">Loading...</p>
<p>Trade size ($1 to $1000)<br>
<input id="amount" type="number" min="1" max="1000" value="50"
 inputmode="decimal" style="padding:10px;width:110px;font-size:16px">
<button onclick="saveAmount()">Save size</button></p>
<button onclick="toggleBot()" id="botbutton">
PAUSE BOT
</button>
<button class="secondary" onclick="scanNow()">
SCAN NOW
</button>
<p class="muted" style="font-size:12px">
Buy size: <span id="size">$50</span> · Take profit: +80% · Stop loss: -25%
</p>
<p class="muted" id="lastscan"></p>
<p class="error" id="error"></p>
</div>

<div class="card">
<h2>NEW COINS DISCOVERED</h2>
<div class="scroll">
<table>
<thead>
<tr>
<th>COIN</th>
<th>NETWORK</th>
<th>PRICE</th>
<th>LIQUIDITY</th>
<th>AGE</th>
</tr>
</thead>
<tbody id="coins">
<tr><td colspan="5">Loading coins...</td></tr>
</tbody>
</table>
</div>
<p class="muted" style="font-size:11px">
Automatic buying requires liquidity >= $10,000,
24h volume >= $5,000 and pool age <= 24 hours.
</p>
</div>

<div class="card">
<h2>OPEN PAPER POSITIONS</h2>
<div class="scroll">
<table>
<thead>
<tr>
<th>COIN</th>
<th>ENTRY</th>
<th>PRICE</th>
<th>P/L</th>
<th></th>
</tr>
</thead>
<tbody id="positions">
<tr><td colspan="5">No positions yet</td></tr>
</tbody>
</table>
</div>
</div>

<div class="card">
<h2>TRADE HISTORY</h2>
<div class="scroll">
<table>
<thead>
<tr>
<th>ACTION</th>
<th>COIN</th>
<th>PRICE</th>
<th>PROFIT</th>
</tr>
</thead>
<tbody id="history">
<tr><td colspan="4">No trades yet</td></tr>
</tbody>
</table>
</div>
</div>

<div class="card">
<h2>RESET DEMO WALLET</h2>
<button class="danger" onclick="resetWallet()">
RESET PAPER WALLET
</button>
</div>

<footer>
Data provider: GeckoTerminal public API.<br>
Paper trading is a simulation. Prices may be delayed.
New pool discovery does not verify token safety.
The application does not guarantee profits.
</footer>

<script>
async function api(url, method="GET"){
 const headers={};
 if(method!=="GET"){
  let k=sessionStorage.getItem("adminKey")||prompt("Admin key");
  if(!k)throw new Error("Admin key required");
  sessionStorage.setItem("adminKey",k);
  headers["X-Admin-Key"]=k;
 }
 const r=await fetch(url,{method,headers});
 if(r.status===401){
  sessionStorage.removeItem("adminKey");
  alert("Wrong or missing admin key");
  throw new Error("Unauthorized");
 }
 return await r.json();
}

async function phantom(){
 const w=window.phantom?.solana;
 const out=document.getElementById("phaddr");
 const btn=document.getElementById("phbtn");
 if(!w){
  const u=encodeURIComponent(location.href);
  location.href="https://phantom.app/ul/browse/"+u+"?ref="+u;
  return;
 }
 try{
  if(w.isConnected){
   await w.disconnect();
   out.textContent="Disconnected";
   btn.textContent="Connect Phantom";
  }else{
   const r=await w.connect();
   out.textContent=r.publicKey.toString();
   btn.textContent="Disconnect";
  }
 }catch(e){out.textContent="Connection cancelled";}
}

function money(x){
 const n=Number(x||0);
 const o=Math.abs(n)<1?{maximumSignificantDigits:4}:{maximumFractionDigits:2};
 return "$"+n.toLocaleString("en-US",o);
}

async function savePortfolio(){
 const v=Number(document.getElementById("portfolioInput").value);
 if(!(v>=1&&v<=1000)){alert("Enter a value from 1 to 1000");return;}
 try{
  const r=await api("/api/portfolio?value="+v,"POST");
  document.getElementById("total").textContent=money(r.portfolio);
  document.getElementById("cash").textContent=money(r.balance);
  alert(r.balance<0?"Saved. Open positions are preserved, but their current value exceeds the selected portfolio, so available balance is negative.":"Portfolio saved.");
  await refresh();
 }catch(e){alert("Could not save portfolio: "+e);}
}

async function saveAmount(){
 const v=Number(document.getElementById("amount").value);
 if(!(v>=1&&v<=1000)){alert("Enter a value from 1 to 1000");return;}
 const r=await api("/api/amount?value="+v,"POST");
 document.getElementById("size").textContent=money(r.trade_amount);
 alert(r.enough_cash?"Saved":"Saved, but only "+money(r.cash)+" cash is left, so no new buys");
}

async function closePos(btn){
 if(!confirm("Close this position?"))return;
 btn.disabled=true;
 const r=await api("/api/close?key="+encodeURIComponent(btn.dataset.key),"POST");
 if(r.fresh_price===false)alert("Closed at the last known price");
 location.reload();
}

function safe(x){
 return String(x??"").replace(/[&<>"']/g,c=>({
 "&":"&amp;","<":"&lt;",">":"&gt;",
 '"':"&quot;","'":"&#39;"
 }[c]));
}

async function refresh(){
 try{
  const s=await api("/api/status");

  document.getElementById("size").textContent=money(s.trade_amount);
  document.getElementById("total").textContent=money(s.total_value);
  document.getElementById("cash").textContent=money(s.available_balance);

  const pnl=document.getElementById("pnl");
  pnl.textContent=money(s.total_pnl);
  pnl.className=s.total_pnl>=0?"green":"red";

  document.getElementById("open").textContent=
   s.open_positions+" / "+s.max_positions;

  document.getElementById("botstatus").textContent=
   s.bot_running?"BOT RUNNING · PAPER MODE":"BOT PAUSED";

  document.getElementById("botbutton").textContent=
   s.bot_running?"PAUSE BOT":"START BOT";

  document.getElementById("lastscan").textContent=
   "Last scan: "+(s.last_scan||"Waiting for first scan");

  document.getElementById("error").textContent=
   s.scan_error||"";

  const c=await api("/api/coins");
  const tbody=document.getElementById("coins");

  tbody.innerHTML=c.coins.length?c.coins.map(x=>`
   <tr>
    <td><b>${safe(x.symbol)}</b></td>
    <td>${safe(x.network_name)}</td>
    <td>${money(x.price)}</td>
    <td>${money(x.liquidity)}</td>
    <td>${safe(x.age_hours)}h</td>
   </tr>
  `).join(""):'<tr><td colspan="5">No coins found yet</td></tr>';

  const p=await api("/api/positions");
  document.getElementById("positions").innerHTML=
   p.positions.length?p.positions.map(x=>`
    <tr>
     <td>${safe(x.symbol)}</td>
     <td>${money(x.entry_price)}</td>
     <td>${money(x.current_price)}</td>
     <td class="${x.pnl_percent>=0?"green":"red"}">
      ${x.pnl_percent}%
     </td>
     <td><button data-key="${safe(x.key)}" onclick="closePos(this)">Close</button></td>
    </tr>
   `).join(""):'<tr><td colspan="5">No open positions</td></tr>';

  const h=await api("/api/history");
  document.getElementById("history").innerHTML=
   h.history.length?h.history.map(x=>`
    <tr>
     <td>${safe(x.action)}</td>
     <td>${safe(x.symbol)}</td>
     <td>${money(x.price)}</td>
     <td class="${x.profit>=0?"green":"red"}">
      ${money(x.profit)}
     </td>
    </tr>
   `).join(""):'<tr><td colspan="4">No trades yet</td></tr>';

 }catch(e){
  document.getElementById("error").textContent=
   "Connection error: "+e;
 }
}

async function scanNow(){
 document.getElementById("error").textContent="Scanning...";
 try{
  await api("/api/scan","POST");
  await refresh();
 }catch(e){
  document.getElementById("error").textContent=String(e);
 }
}

async function toggleBot(){
 await api("/api/bot/toggle","POST");
 refresh();
}

async function resetWallet(){
 if(!confirm("Reset all demo positions and history?"))return;
 await api("/api/reset","POST");
 refresh();
}

refresh();
setInterval(refresh,15000);
</script>
</body>
</html>
"""
