import json, time, subprocess, tempfile
from pathlib import Path
from datetime import datetime, timezone

source = Path(__file__).resolve().parent / "live_latest.json"
url = "https://github.com/iamferch0/btc-market-analyzer.git"
with tempfile.TemporaryDirectory(prefix="btc-publish-") as directory:
    def git(*args):
        subprocess.run(["git", "-C", directory, *args], check=True)
    git("clone", "--depth", "1", url, ".")
    git("config", "user.name", "BTC Live Publisher")
    git("config", "user.email", "btc-live@users.noreply.github.com")
    while True:
        try:
            report = json.loads(source.read_text())
            age = (datetime.now(timezone.utc)-datetime.fromisoformat(report["trade_utc"])).total_seconds()
            if not 0 <= age <= 15:
                print("Stale feed; skipping publication", flush=True)
            else:
                git("fetch", "--depth", "1", "origin", "main")
                git("reset", "--hard", "origin/main")
                dest = Path(directory)/"data"/"live_latest.json"
                dest.parent.mkdir(exist_ok=True)
                dest.write_text(json.dumps(report, indent=2))
                git("add", "data/live_latest.json")
                if subprocess.run(["git","-C",directory,"diff","--cached","--quiet"]).returncode == 1:
                    git("commit","-m","Update live BTC snapshot")
                    git("push","origin","HEAD:main")
                    print("Published", report["trade_utc"], flush=True)
        except Exception as e:
            print("Publication error:", e, flush=True)
        time.sleep(60)
