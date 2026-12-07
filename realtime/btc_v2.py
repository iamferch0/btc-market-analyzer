import websocket
import json
import csv
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import deque

NY = ZoneInfo("America/New_York")
frames = [60, 300]
candles = {}
history = {f: deque(maxlen=200) for f in frames}
last_id = -1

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

def save(f, c):
    filename = f"velas_v2_{f//60}m.csv"
    exists = os.path.exists(filename)
    with open(filename, "a", newline="") as file:
        w = csv.writer(file)
        if not exists:
            w.writerow(["hora_NY","open","high","low",
                        "close","volumen","compra","venta"])
        w.writerow([
            datetime.fromtimestamp(c["t"],NY).isoformat(),
            c["o"],c["h"],c["l"],c["c"],
            c["v"],c["buy"],c["sell"]
        ])

def analyze(f,c):
    history[f].append(c["c"])
    save(f,c)
    values = list(history[f])
    hora = datetime.now(NY).strftime("%H:%M:%S")
    print(f"\nNY {hora} | VELA {f//60}m CERRADA")
    print(f"BTC: ${c['c']:,.2f}")
    print(f"Max: {c['h']:.2f} Min: {c['l']:.2f}")
    print(f"Volumen: {c['v']:.5f} BTC")
    print(f"Compra: {c['buy']:.5f}")
    print(f"Venta: {c['sell']:.5f}")

    if len(values) < 21:
        print(f"Recopilando: {len(values)}/21 velas")
        return

    e9 = ema(values,9)
    e21 = ema(values,21)
    r = rsi(values)
    print(f"RSI: {r:.2f}")
    print(f"EMA9: {e9:.2f} EMA21: {e21:.2f}")

    if e9 > e21 and c["buy"] > c["sell"] and r > 50:
        print("VERDE: PRESION ALCISTA")
    elif e9 < e21 and c["sell"] > c["buy"] and r < 50:
        print("ROJO: PRESION BAJISTA")
    else:
        print("AMARILLO: SIN CONFIRMACION")


def recuperar(f, limite):
    import urllib.request

    url = (
        "https://api.exchange.coinbase.com"
        "/products/BTC-USD/candles"
        f"?granularity={f}"
    )

    req = urllib.request.Request(
        url, headers={"User-Agent": "BTC-V2"}
    )

    with urllib.request.urlopen(req, timeout=15) as r:
        rows = json.load(r)

    datos = {
        int(x[0]): float(x[4])
        for x in rows
        if int(x[0]) + f <= limite
    }

    valores = []
    t = limite - f

    while t in datos and len(valores) < 200:
        valores.append(datos[t])
        t -= f

    if len(valores) < 21:
        raise ValueError("Historial insuficiente")

    history[f].clear()
    history[f].extend(reversed(valores))

    print(
        f"REST {f//60}m: "
        f"{len(valores)} velas recuperadas",
        flush=True
    )

def trade(t,p,v,side):
    for f in frames:
        bucket = int(t)//f*f
        c = candles.get(f)

        if c and bucket < c["t"]:
            continue

        if not c or bucket > c["t"]:
            if c and c["valid"]:
                analyze(f,c)
            elif c:
                try:
                    recuperar(f, bucket)
                except Exception as e:
                    history[f].clear()
                    print("REST pendiente:", e)
            valid = bool(c and bucket == c["t"]+f)
            if not valid:
                history[f].clear()
                try:
                    recuperar(f, bucket)
                except Exception as e:
                    print("REST pendiente:", e)
            candles[f] = {
                "t":bucket,"o":p,"h":p,"l":p,
                "c":p,"v":0,"buy":0,"sell":0,
                "valid":valid
            }

        c = candles[f]
        c["h"] = max(c["h"],p)
        c["l"] = min(c["l"],p)
        c["c"] = p
        c["v"] += v

        # Coinbase informa el lado maker.
        if side == "SELL":
            c["buy"] += v
        elif side == "BUY":
            c["sell"] += v

def on_open(ws):
    for channel in ["market_trades","heartbeats"]:
        ws.send(json.dumps({
            "type":"subscribe",
            "product_ids":["BTC-USD"],
            "channel":channel
        }))
    print("BTC REALTIME V2 | CONECTADO",flush=True)

def on_message(ws,message):
    global last_id
    data = json.loads(message)
    if data.get("channel") != "market_trades":
        return
    trades = []
    for event in data.get("events",[]):
        trades.extend(event.get("trades",[]))
    for x in sorted(trades,key=lambda x:int(x["trade_id"])):
        if x["product_id"] != "BTC-USD":
            continue
        tid = int(x["trade_id"])
        if tid <= last_id:
            continue
        last_id = tid
        t = datetime.fromisoformat(
            x["time"].replace("Z","+00:00")
        ).timestamp()
        trade(t,float(x["price"]),
              float(x["size"]),x["side"])

def on_error(ws,error):
    print("Error:",error,flush=True)
    ws.close()

while True:
    candles.clear()
    ws = websocket.WebSocketApp(
        "wss://advanced-trade-ws.coinbase.com",
        on_open=on_open,
        on_message=on_message,
        on_error=on_error
    )
    try:
        ws.run_forever(ping_interval=20,ping_timeout=10)
    except KeyboardInterrupt:
        break
    print("Reconectando en 5 segundos...")
    time.sleep(5)
