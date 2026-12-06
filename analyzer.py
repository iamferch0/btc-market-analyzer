import json, csv, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path

def get(path):
    for attempt in range(3):
        try:
            req=urllib.request.Request("https://api.exchange.coinbase.com"+path,headers={"User-Agent":"BTC-Market-Analyzer/2.0"})
            with urllib.request.urlopen(req,timeout=25) as r:
                return json.load(r)
        except Exception:
            if attempt==2: raise
            time.sleep(2**attempt)

def ema(xs,n):
    out=[sum(xs[:n])/n]
    for x in xs[n:]: out.append(out[-1]+2/(n+1)*(x-out[-1]))
    return out

def analyze(rows,g,now):
    rows=sorted({r[0]:r for r in rows if r[0]+g<=now}.values())
    if len(rows)<60 or now-rows[-1][0]-g>2*g: raise ValueError("Insufficient or stale candles")
    if any(b[0]-a[0]!=g for a,b in zip(rows,rows[1:])): raise ValueError("Missing candles")
    c=[r[4] for r in rows]; v=[r[5] for r in rows]
    d=[b-a for a,b in zip(c,c[1:])]
    gain=sum(max(x,0) for x in d[:14])/14; loss=sum(max(-x,0) for x in d[:14])/14
    for x in d[14:]:
        gain=(13*gain+max(x,0))/14; loss=(13*loss+max(-x,0))/14
    rsi=100-100/(1+gain/loss) if loss else (100 if gain else 50)
    a,b=ema(c,12),ema(c,26)
    macd=[x-y for x,y in zip(a[-len(b):],b)]
    signal=ema(macd,9)[-1]
    e20,e50=ema(c,20)[-1],ema(c,50)[-1]
    return {"last_closed_utc":datetime.fromtimestamp(rows[-1][0]+g,timezone.utc).isoformat(),"close":c[-1],"rsi14":rsi,"ema20":e20,"ema50":e50,"macd":macd[-1],"macd_signal":signal,"support_20":min(r[1] for r in rows[-21:-1]),"resistance_20":max(r[2] for r in rows[-21:-1]),"volume_ratio":v[-1]/(sum(v[-21:-1])/20) if sum(v[-21:-1]) else None,"trend":"bullish" if c[-1]>e20>e50 else "bearish" if c[-1]<e20<e50 else "neutral"}

def main():
    now=int(time.time()); report={"source":"Coinbase Exchange BTC-USD","utc":datetime.fromtimestamp(now,timezone.utc).isoformat(),"frames":{}}
    report["version"]="2.0"
    candles={}
    for label,g in [("1m",60),("5m",300),("15m",900),("1h",3600),("4h",14400)]:
        if g==14400:
            hourly=get("/products/BTC-USD/candles?granularity=3600")
            groups={}
            for r in hourly:
                if r[0]+3600<=now: groups.setdefault(r[0]//g*g,[]).append(r)
            rows=[]
            for t,rs in groups.items():
                rs.sort()
                if [r[0] for r in rs]==[t+i*3600 for i in range(4)]:
                    rows.append([t,min(r[1] for r in rs),max(r[2] for r in rs),rs[0][3],rs[-1][4],sum(r[5] for r in rs)])
        else: rows=get(f"/products/BTC-USD/candles?granularity={g}")
        report["frames"][label]=analyze(rows,g,now)
        if label in ("1m","5m"):
            candles[label]=[{"start_utc":datetime.fromtimestamp(r[0],timezone.utc).isoformat(),"open":r[3],"high":r[2],"low":r[1],"close":r[4],"volume":r[5]} for r in sorted({r[0]:r for r in rows if r[0]+g<=now}.values())]
        time.sleep(.4)
    report["ticker"]=get("/products/BTC-USD/ticker")
    p=Path("data"); p.mkdir(exist_ok=True)
    for label,records in candles.items():
        dest=p/f"candles_{label}.csv"
        merged={}
        if dest.exists():
            with dest.open() as f:
                merged={r["start_utc"]:r for r in csv.DictReader(f)}
        merged.update({r["start_utc"]:r for r in records})
        with dest.open("w",newline="") as f:
            w=csv.DictWriter(f,fieldnames=["start_utc","open","high","low","close","volume"])
            w.writeheader()
            w.writerows(merged[k] for k in sorted(merged))
        report["frames"][label]["last_candle"]=records[-1]
    (p/"latest.json").write_text(json.dumps(report,indent=2))
    with (p/"history.csv").open("a",newline="") as f:
        w=csv.writer(f)
        if f.tell()==0: w.writerow(["utc","price","frame","close","rsi14","ema20","ema50","macd","macd_signal","support","resistance","volume_ratio","trend"])
        for label,r in report["frames"].items(): w.writerow([report["utc"],report["ticker"]["price"],label,*[r[k] for k in ["close","rsi14","ema20","ema50","macd","macd_signal","support_20","resistance_20","volume_ratio","trend"]]])
    print(json.dumps(report,indent=2))

if __name__=="__main__": main()
