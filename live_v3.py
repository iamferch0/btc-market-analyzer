import asyncio, json, time
from datetime import datetime, timezone
from pathlib import Path
import websockets
from analyzer import get, analyze

URL = "wss://ws-feed.exchange.coinbase.com"
FRAMES = {"1m": 60, "5m": 300}

def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat()

async def session():
    async with websockets.connect(URL, ping_interval=20, ping_timeout=20, max_queue=4096) as ws:
        await ws.send(json.dumps({"type":"subscribe","product_ids":["BTC-USD"],"channels":["matches","heartbeat"]}))
        started = int(time.time())
        rows = {}
        for label,g in FRAMES.items():
            history = await asyncio.to_thread(get, f"/products/BTC-USD/candles?granularity={g}")
            rows[label] = {r[0]:r for r in history if r[0]+g<=started}
        # Discard initial partial buckets; refresh REST history after each boundary.
        last_refresh = started
        last_id = None
        last_print = 0
        while True:
            m = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
            if m.get("type") == "error":
                raise RuntimeError(m.get("message"))
            if m.get("type") != "match" or m.get("product_id") != "BTC-USD":
                continue
            tid = int(m["trade_id"])
            if last_id is not None and tid <= last_id:
                continue
            if last_id is not None and tid != last_id+1:
                raise RuntimeError("Trade gap; reconnecting and reseeding")
            last_id = tid
            t = datetime.fromisoformat(m["time"].replace("Z","+00:00")).timestamp()
            now = int(time.time())
            price, size = float(m["price"]), float(m["size"])
            if now-t > 15:
                continue
            if now//60 != last_refresh//60 and now%60>=5:
                for label,g in FRAMES.items():
                    history = await asyncio.to_thread(get, f"/products/BTC-USD/candles?granularity={g}")
                    rows[label].update({r[0]:r for r in history if r[0]+g<=now})
                    rows[label] = dict(sorted(rows[label].items())[-300:])
                last_refresh = now
            report = {"version":"3.0","utc":iso(now),"trade_utc":iso(t),"price":price,"frames":{}}
            for label,g in FRAMES.items():
                bucket = int(t)//g*g
                book = rows[label]
                if bucket not in book:
                    book[bucket] = [bucket,price,price,price,price,0.0]
                r = book[bucket]
                r[1]=min(r[1],price); r[2]=max(r[2],price); r[4]=price; r[5]+=size
                frame = {"forming":{"start_utc":iso(bucket),"open":r[3],"high":r[2],"low":r[1],"close":r[4],"volume":r[5],"partial":bucket<started}}
                try:
                    frame["closed_indicators"]=analyze(list(book.values()),g,now)
                except ValueError as e:
                    frame["warning"]=str(e)
                report["frames"][label]=frame
            if now-last_print>=1:
                p=Path("live_latest.json")
                tmp=p.with_suffix(".tmp")
                tmp.write_text(json.dumps(report,indent=2))
                tmp.replace(p)
                print(json.dumps(report),flush=True)
                last_print=now

async def main():
    while True:
        try:
            await session()
        except Exception as e:
            print("Disconnected:",str(e),flush=True)
            await asyncio.sleep(5)

if __name__=="__main__":
    asyncio.run(main())
