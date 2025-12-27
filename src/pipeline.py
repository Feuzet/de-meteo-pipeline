from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API_BASE = "https://api.open-meteo.com/v1/forecast"

def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def make_run_id() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:8]}"

def log_event(log_file: Path, **fields) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    fields.setdefault("ts_utc", utc_now_iso())
    with log_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(fields, ensure_ascii=False) + "\n")

def fetch_json(url: str, timeout_s: int = 20):
    req = Request(url, headers={"User-Agent": "de-meteo-pipeline/0.1"})
    with urlopen(req, timeout=timeout_s) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body), resp.status

def build_url(lat: float, lon: float, hourly: str, forecast_days: int, timezone_name: str) -> str:
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": hourly,
        "forecast_days": forecast_days,
        "timezone": timezone_name,
    }
    return f"{API_BASE}?{urlencode(params)}"

def main() -> int:
    p = argparse.ArgumentParser(description="Minimal Meteo ETL: extract -> raw JSON + logs")
    p.add_argument("--city", default=os.getenv("CITY", "Bordeaux"))
    p.add_argument("--lat", type=float, default=float(os.getenv("LAT", "44.8378")))
    p.add_argument("--lon", type=float, default=float(os.getenv("LON", "-0.5792")))
    p.add_argument("--days", type=int, default=int(os.getenv("FORECAST_DAYS", "3")))
    p.add_argument("--hourly", default=os.getenv("HOURLY", "temperature_2m,precipitation,wind_speed_10m"))
    p.add_argument("--timezone", default=os.getenv("TIMEZONE", "auto"))
    args = p.parse_args()

    run_id = make_run_id()
    raw_dir = Path("data/raw")
    log_file = Path("logs/pipeline.log")

    url = build_url(args.lat, args.lon, args.hourly, args.days, args.timezone)

    log_event(log_file, event="run_start", run_id=run_id, city=args.city, url=url)

    t0 = time.time()
    try:
        payload, status_code = fetch_json(url)
        duration_ms = int((time.time() - t0) * 1000)

        raw_dir.mkdir(parents=True, exist_ok=True)
        raw_path = raw_dir / f"{run_id}.json"

        wrapped = {
            "run_id": run_id,
            "requested_at_utc": utc_now_iso(),
            "city": args.city,
            "request_url": url,
            "status_code": status_code,
            "duration_ms": duration_ms,
            "data": payload,
        }

        raw_path.write_text(json.dumps(wrapped, ensure_ascii=False, indent=2), encoding="utf-8")

        log_event(log_file, event="extract_success", run_id=run_id, status_code=status_code,
                  duration_ms=duration_ms, raw_path=str(raw_path))

        print(f"OK run_id={run_id} status={status_code} duration_ms={duration_ms}")
        print(f"Saved raw payload -> {raw_path}")
        return 0

    except Exception as e:
        duration_ms = int((time.time() - t0) * 1000)
        log_event(log_file, event="extract_fail", run_id=run_id, duration_ms=duration_ms, error=str(e))
        print(f"ERROR run_id={run_id} duration_ms={duration_ms} error={e}")
        return 2

if __name__ == "__main__":
    raise SystemExit(main())
