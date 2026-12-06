import asyncio, json, time, sqlite3
from datetime import datetime, timezone
from collections import deque
import websockets

DB = "market_v4.sqlite"
URL = "wss://ws-feed.exchange.coinbase.com"
db = sqlite3.connect(DB)
db.execute("PRAGMA journal_mode=WAL")
db.execute("CREATE TABLE IF NOT EXISTS trades(id INTEGER PRIMARY KEY, ts REAL, price REAL, size REAL, taker TEXT)")
db.execute("CREATE TABLE IF NOT EXISTS snapshots(ts REAL PRIMARY KEY, price REAL, buy60 REAL, sell60 REAL, imbalance REAL, spread REAL)")
db.execute("CREATE TABLE IF NOT EXISTS gaps(ts REAL, reason TEXT)")
db.commit()

async def session():
    bids, asks = {}, {}
    trades = deque()
    ready = False
    last_id = None
    last_price = None
    last_save = 0
    async with websockets.connect(URL, ping_interval=20, ping_timeout=20, max_queue=8192) as ws:
        await ws.send(json.dumps({"type":"subscribe","product_ids":["BTC-USD"],"channels":["matches","level2_batch","heartbeat"]}))
        while True:
            m = json.loads(await asyncio.wait_for(ws.recv(),30))
            typ = m.get("type")
            if typ == "error":
                raise RuntimeError(m.get("message"))
            if typ == "snapshot":
                bids = {float(p):float(s) for p,s in m["bids"]}
                asks = {float(p):float(s) for p,s in m["asks"]}
                ready = True
            elif typ == "l2update" and ready:
                for side,p,s in m["changes"]:
                    book = bids if side == "buy" else asks
                    p,s = float(p),float(s)
                    if s: book[p] = s
                    else: book.pop(p,None)
            elif typ == "match":
                tid = int(m["trade_id"])
                if last_id is not None and tid <= last_id: continue
                if last_id is not None and tid != last_id+1:
                    raise RuntimeError("Trade sequence gap")
                last_id = tid
                ts = datetime.fromisoformat(m["time"].replace("Z","+00:00")).timestamp()
                price,size = float(m["price"]),float(m["size"])
                taker = "buy" if m["side"] == "sell" else "sell"
                db.execute("INSERT OR IGNORE INTO trades VALUES(?,?,?,?,?)",(tid,ts,price,size,taker))
                trades.append((ts,size,taker))
                last_price = price
            now = time.time()
            while trades and trades[0][0]<now-60: trades.popleft()
            if now-last_save>=1 and ready and bids and asks and trades and last_price and now-trades[-1][0]<10:
                bid,ask = max(bids),min(asks)
                if bid>=ask: raise RuntimeError("Crossed book")
                b=sum(bids[p] for p in sorted(bids,reverse=True)[:10])
                a=sum(asks[p] for p in sorted(asks)[:10])
                buy=sum(s for _,s,k in trades if k=="buy")
                sell=sum(s for _,s,k in trades if k=="sell")
                imbalance=(b-a)/(b+a) if b+a else None
                db.execute("INSERT INTO snapshots VALUES(?,?,?,?,?,?)",(now,last_price,buy,sell,imbalance,ask-bid))
                db.commit()
                print(json.dumps({"utc":datetime.now(timezone.utc).isoformat(),"price":last_price,"buy60_btc":buy,"sell60_btc":sell,"book_imbalance":imbalance,"spread":ask-bid}),flush=True)
                last_save=now

async def main():
    while True:
        try: await session()
        except Exception as e:
            db.execute("INSERT INTO gaps VALUES(?,?)",(time.time(),str(e)))
            db.commit()
            print("Reconnect:",e,flush=True)
            await asyncio.sleep(5)

if __name__=="__main__":
    asyncio.run(main())
