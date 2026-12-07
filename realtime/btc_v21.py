"""BTC Realtime V2.1: public market data only; no orders."""
import csv
import json
import logging
import time
import sqlite3
import threading
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import websocket

NY = ZoneInfo("America/New_York")
FRAMES = (60, 300)
ROOT = Path(__file__).resolve().parent
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(ROOT / "btc_v21.log")])
log = logging.getLogger("btc")
def ema(values, n):
    result = values[0]
    for v in values[1:]:
        result += (v-result)*2/(n+1)
    return result

def rsi(values):
    changes = [b-a for a,b in zip(values, values[1:])]
    gains = [max(x,0) for x in changes]
    losses = [max(-x,0) for x in changes]
    g = sum(gains[:14])/14
    l = sum(losses[:14])/14
    for a,b in zip(gains[14:], losses[14:]):
        g = (g*13+a)/14
        l = (l*13+b)/14
    if l == 0:
        return 100 if g else 50
    return 100-100/(1+g/l)


def recover(f, limit):
    url = "https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=" + str(f)
    req = urllib.request.Request(url, headers={"User-Agent":"BTC-V21"})
    with urllib.request.urlopen(req, timeout=8) as response:
        rows = json.load(response)
    return {int(x[0]): float(x[4]) for x in rows if int(x[0])+f <= limit}

def contiguous(data, end, f):
    out = []
    t = end
    while t in data and len(out) < 200:
        out.append(data[t])
        t -= f
    return list(reversed(out))

def main():
    db = sqlite3.connect(ROOT / "velas_v21.sqlite")
    db.execute("CREATE TABLE IF NOT EXISTS candles (frame INTEGER, t INTEGER, o REAL,h REAL,l REAL,c REAL,v REAL,buy REAL,sell REAL, PRIMARY KEY(frame,t))")
    db.commit()
    pool = ThreadPoolExecutor(max_workers=2)
    history = {f:{} for f in FRAMES}
    candles = {}
    pending = {}
    retry = {f:0 for f in FRAMES}
    last_id = -1
    sequence = None
    def collect(f, bucket):
        job = pending.get(f)
        if job and job.done():
            del pending[f]
            try:
                rows = job.result()
                history[f].update(rows)
                log.info("REST %sm: %s cierres recibidos",f//60,len(rows))
            except Exception as e:
                log.warning("REST %sm pendiente: %s",f//60,e)
            retry[f] = time.monotonic()+5
        if len(contiguous(history[f],bucket-f,f)) < 100 and f not in pending and time.monotonic() >= retry[f]:
            pending[f] = pool.submit(recover,f,bucket)
        for t in sorted(history[f])[:-400]:
            del history[f][t]
    def close(f,c):
        t = c["t"]
        history[f][t] = c["c"]
        cur = db.execute("INSERT OR IGNORE INTO candles VALUES (?,?,?,?,?,?,?,?,?)",
            (f,t,c["o"],c["h"],c["l"],c["c"],c["v"],c["buy"],c["sell"]))
        db.commit()
        if not cur.rowcount:
            return
        vals = contiguous(history[f],t,f)
        stamp = datetime.fromtimestamp(t+f,NY).isoformat()
        signal = "AMARILLO: HISTORIAL INCOMPLETO"
        log.info("NY %s | VELA %sm CERRADA | BTC $%.2f | Compra %.5f | Venta %.5f",stamp,f//60,c["c"],c["buy"],c["sell"])
        if len(vals)>=100:
            e9,e21,r = ema(vals,9),ema(vals,21),rsi(vals)
            signal = "AMARILLO: SIN CONFIRMACION"
            if e9>e21 and c["buy"]>c["sell"] and r>50:
                signal="VERDE: PRESION ALCISTA"
            elif e9<e21 and c["sell"]>c["buy"] and r<50:
                signal="ROJO: PRESION BAJISTA"
            log.info("RSI %.2f EMA9 %.2f EMA21 %.2f",r,e9,e21)
        log.info("%s | historial continuo %s",signal,len(vals))
    def trade(t,p,v,side):
        for f in FRAMES:
            bucket=int(t)//f*f
            collect(f,bucket)
            c=candles.get(f)
            if c and bucket<c["t"]:
                continue
            if not c or bucket>c["t"]:
                if c and c["valid"] and bucket==c["t"]+f:
                    close(f,c)
                valid=bool(c and bucket==c["t"]+f)
                c=candles[f]={"t":bucket,"o":p,"h":p,"l":p,"c":p,"v":0,"buy":0,"sell":0,"valid":valid}
            c["h"]=max(c["h"],p)
            c["l"]=min(c["l"],p)
            c["c"]=p
            c["v"]+=v
            if side=="SELL": c["buy"]+=v
            elif side=="BUY": c["sell"]+=v
            else: c["valid"]=False
    def on_open(ws):
        for channel in ("market_trades","heartbeats"):
            ws.send(json.dumps({"type":"subscribe","product_ids":["BTC-USD"],"channel":channel}))
        log.info("BTC REALTIME V2.1 | CONECTADO")
    def on_message(ws,message):
        nonlocal last_id,sequence
        data=json.loads(message)
        if data.get("channel")!="market_trades": return
        seq=data.get("sequence_num")
        if isinstance(seq,int):
            if sequence is not None and seq<=sequence: return
            if sequence is not None and seq!=sequence+1:
                log.warning("Salto de secuencia: %s -> %s",sequence,seq)
                candles.clear()
            sequence=seq
        for event in data.get("events",[]):
            if event.get("type")!="update": continue
            for x in sorted(event.get("trades",[]),key=lambda x:int(x["trade_id"])):
                if x["product_id"]!="BTC-USD": continue
                tid=int(x["trade_id"])
                if tid<=last_id: continue
                last_id=tid
                t=datetime.fromisoformat(x["time"].replace("Z","+00:00")).timestamp()
                trade(t,float(x["price"]),float(x["size"]),x["side"])
    def on_error(ws,error):
        log.warning("WebSocket: %s",error)
        ws.close()
    try:
        while True:
            candles.clear()
            sequence=None
            last_id=-1
            ws=websocket.WebSocketApp("wss://advanced-trade-ws.coinbase.com",on_open=on_open,on_message=on_message,on_error=on_error)
            ws.run_forever(ping_interval=20,ping_timeout=10)
            log.warning("Reconectando en 5 segundos")
            time.sleep(5)
    except KeyboardInterrupt:
        log.info("Detenido por usuario")
    finally:
        pool.shutdown(wait=True,cancel_futures=True)
        db.close()

if __name__=="__main__":
    main()
