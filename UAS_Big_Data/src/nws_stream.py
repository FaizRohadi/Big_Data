"""
nws_stream.py – ingestion streaming (micro-batch) peringatan cuaca NWS ke data warehouse (schema dw).

Setiap INTERVAL_SECONDS (default 300 dtk):
  1. Extract  : GET NWS API alerts/active; respons mentah disimpan ke data_lake/raw/stream/ (24 snapshot terakhir).
  2. Transform: memakai transform_source2() yang sama dengan pipeline ETL (UTC, standardisasi, state dari UGC).
  3. Load     : dalam satu transaksi
       - menambahkan nilai dimensi baru (dim_date, dim_state, dim_event_type, dim_severity) bila belum ada,
       - UPSERT dw.fact_nws_alert (alert baru di-insert, alert yang berubah di-update),
       - menandai alert yang tidak lagi ada di feed / sudah berakhir sebagai is_active = false,
       - memperbarui ringkasan nws_* di dim_state,
       - mencatat proses ke dw.etl_load_log (step = 'stream').

Jalankan: python src/nws_stream.py          (loop terus)
          python src/nws_stream.py --once   (satu kali)
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from psycopg2.extras import execute_values

sys.path.insert(0, str(Path(__file__).resolve().parent))
import etl_pipeline as etl  # noqa: E402  (fungsi transform & koneksi yang sama dengan ETL)

ROOT = etl.ROOT
STREAM_LAKE = ROOT / "data_lake" / "raw" / "stream"
INTERVAL = int(os.getenv("INTERVAL_SECONDS", "300"))
KEEP_SNAPSHOTS = 24

log = logging.getLogger("nws_stream")
_stop = False


def _handle_stop(signum, _frame):
    global _stop
    _stop = True
    log.info("sinyal %s diterima, berhenti setelah siklus ini", signum)


def fetch() -> tuple[pd.DataFrame, int]:
    for n in range(1, 5):
        try:
            r = requests.get(etl.NWS_URL, params=etl.NWS_PARAMS, headers=etl.NWS_HEADERS, timeout=30)
            r.raise_for_status()
            break
        except Exception as exc:
            if n == 4:
                raise
            log.warning("percobaan %d/4 gagal (%s), ulangi %d dtk", n, exc, 2 ** n)
            time.sleep(2 ** n)
    STREAM_LAKE.mkdir(parents=True, exist_ok=True)
    (STREAM_LAKE / f"nws_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json").write_bytes(r.content)
    for old in sorted(STREAM_LAKE.glob("nws_*.json"))[:-KEEP_SNAPSHOTS]:
        old.unlink()
    return pd.json_normalize(r.json().get("features", [])), len(r.content)


def _date_row(d: pd.Timestamp) -> tuple:
    return (int(d.strftime("%Y%m%d")), d.date(), d.year, d.quarter, d.month, d.month_name(), d.day,
            d.dayofweek + 1, d.day_name(), d.dayofweek >= 5, etl.SEASON[d.month])


def _event_group(e: str) -> str:
    for g in ("Warning", "Watch", "Advisory", "Statement"):
        if g in e:
            return g
    return "Other"


def ensure_dims(cur, alerts: pd.DataFrame) -> tuple[dict, dict, dict]:
    """Tambahkan nilai dimensi yang belum ada; kembalikan peta natural key -> surrogate key."""
    # dim_date
    cur.execute("SELECT date_key FROM dw.dim_date")
    have = {r[0] for r in cur.fetchall()}
    days = alerts["onset_utc"].dt.tz_localize(None).dt.normalize().drop_duplicates()
    new = [_date_row(d) for d in days if int(d.strftime("%Y%m%d")) not in have]
    if new:
        execute_values(cur, """INSERT INTO dw.dim_date (date_key, full_date, year, quarter, month, month_name, day,
                               day_of_week, day_name, is_weekend, season) VALUES %s ON CONFLICT DO NOTHING""", new)

    def upsert_dim(table, key_col, nat_col, values, extra):
        cur.execute(f"SELECT {nat_col}, {key_col} FROM dw.{table}")
        mapping = dict(cur.fetchall())
        missing = [v for v in sorted(set(values)) if v not in mapping]
        if missing:
            cur.execute(f"SELECT coalesce(max({key_col}), 0) FROM dw.{table}")
            nxt = cur.fetchone()[0] + 1
            rows = [(nxt + i, v, *extra(v)) for i, v in enumerate(missing)]
            cols = {"dim_state": "state_key, state_code, region, is_marine_zone, nws_total_alerts, nws_active_alerts, "
                                 "nws_severe_alerts, nws_snapshot_at",
                    "dim_event_type": "event_type_key, event_type, event_group, origin",
                    "dim_severity": "severity_key, severity, severity_level, scale"}[table]
            execute_values(cur, f"INSERT INTO dw.{table} ({cols}) VALUES %s", rows)
            mapping.update({r[1]: r[0] for r in rows})
            log.info("dimensi %s: %d nilai baru %s", table, len(missing), missing[:5])
        return mapping

    state = upsert_dim("dim_state", "state_key", "state_code", alerts["state_code"],
                       lambda s: (etl.STATE_REGION.get(s, "Marine"), s not in etl.STATE_REGION, 0, 0, 0, None))
    etype = upsert_dim("dim_event_type", "event_type_key", "event_type", alerts["event_type"],
                       lambda e: (_event_group(e), "nws"))
    sev = upsert_dim("dim_severity", "severity_key", "severity", alerts["severity"],
                     lambda s: (etl.SEVERITY_LEVEL.get(s, (0, "CAP"))[0], etl.SEVERITY_LEVEL.get(s, (0, "CAP"))[1]))
    return state, etype, sev


def load(alerts: pd.DataFrame, snapshot_at: pd.Timestamp) -> dict:
    conn = etl.connect()
    started, t = datetime.now(timezone.utc), time.time()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('dw_nws_stream'))")
            state, etype, sev = ensure_dims(cur, alerts)
            rows = [(a.alert_id, int(a.onset_utc.strftime("%Y%m%d")), state[a.state_code], etype[a.event_type],
                     sev[a.severity], a.onset_utc.to_pydatetime(),
                     None if pd.isna(a.ends_utc) else a.ends_utc.to_pydatetime(),
                     None if pd.isna(a.sent_utc) else a.sent_utc.to_pydatetime(),
                     None if pd.isna(a.duration_hours) else float(a.duration_hours),
                     a.urgency, a.certainty, a.area_desc, bool(a.is_active), snapshot_at.to_pydatetime())
                    for a in alerts.itertuples()]
            cur.execute("SELECT count(*) FROM dw.fact_nws_alert")
            before = cur.fetchone()[0]
            execute_values(cur, """
                INSERT INTO dw.fact_nws_alert (alert_id, date_key, state_key, event_type_key, severity_key, onset_utc,
                    ends_utc, sent_utc, duration_hours, urgency, certainty, area_desc, is_active, snapshot_at)
                VALUES %s
                ON CONFLICT (alert_id) DO UPDATE SET
                    date_key = EXCLUDED.date_key, state_key = EXCLUDED.state_key,
                    event_type_key = EXCLUDED.event_type_key, severity_key = EXCLUDED.severity_key,
                    onset_utc = EXCLUDED.onset_utc, ends_utc = EXCLUDED.ends_utc, sent_utc = EXCLUDED.sent_utc,
                    duration_hours = EXCLUDED.duration_hours, urgency = EXCLUDED.urgency,
                    certainty = EXCLUDED.certainty, area_desc = EXCLUDED.area_desc,
                    is_active = EXCLUDED.is_active, snapshot_at = EXCLUDED.snapshot_at""", rows, page_size=500)
            cur.execute("SELECT count(*) FROM dw.fact_nws_alert")
            after = cur.fetchone()[0]
            # alert yang tidak ada lagi di feed, atau sudah lewat waktu berakhirnya -> tidak aktif
            cur.execute("""UPDATE dw.fact_nws_alert SET is_active = false
                           WHERE is_active AND (alert_id <> ALL(%s) OR ends_utc < now())""",
                        (list(alerts["alert_id"]),))
            expired = cur.rowcount
            cur.execute("""
                UPDATE dw.dim_state s SET
                    nws_total_alerts  = coalesce(a.total, 0),
                    nws_active_alerts = coalesce(a.active, 0),
                    nws_severe_alerts = coalesce(a.severe, 0),
                    nws_snapshot_at   = %s
                FROM dw.dim_state s2
                LEFT JOIN (SELECT f.state_key, count(*) AS total, count(*) FILTER (WHERE f.is_active) AS active,
                                  count(*) FILTER (WHERE f.is_active AND sv.severity_level >= 3) AS severe
                           FROM dw.fact_nws_alert f JOIN dw.dim_severity sv USING (severity_key)
                           GROUP BY f.state_key) a ON a.state_key = s2.state_key
                WHERE s.state_key = s2.state_key""", (snapshot_at.to_pydatetime(),))
            res = {"alert_feed": len(rows), "baru": after - before, "diperbarui": len(rows) - (after - before),
                   "dinonaktifkan": expired, "total_tabel": after}
            etl._load_log(cur, f"stream-{snapshot_at:%Y%m%dT%H%M%SZ}", "stream", "dw.fact_nws_alert", len(rows),
                          "SUCCESS", started, time.time() - t, json.dumps(res))
        conn.commit()
        return res
    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            etl._load_log(cur, f"stream-{snapshot_at:%Y%m%dT%H%M%SZ}", "stream", "dw.fact_nws_alert", None,
                          "FAILED", started, time.time() - t, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


def cycle():
    snapshot_at = pd.Timestamp.now(tz="UTC").floor("s")
    raw, size = fetch()
    alerts = etl.transform_source2(raw, snapshot_at, [])
    res = load(alerts, snapshot_at)
    log.info("siklus selesai: %d alert di feed (%.1f MB), %d baru, %d diperbarui, %d dinonaktifkan, total %d",
             res["alert_feed"], size / 1e6, res["baru"], res["diperbarui"], res["dinonaktifkan"], res["total_tabel"])


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")
    etl.log.setLevel(logging.WARNING)
    once = "--once" in sys.argv
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    log.info("NWS streaming dimulai; interval %d dtk", INTERVAL)
    while not _stop:
        t = time.time()
        try:
            cycle()
        except Exception as exc:  # satu siklus gagal tidak menghentikan worker
            log.error("siklus gagal: %s: %s", type(exc).__name__, exc)
        if once:
            break
        while not _stop and time.time() - t < INTERVAL:
            time.sleep(1)
    log.info("NWS streaming berhenti")


if __name__ == "__main__":
    main()
