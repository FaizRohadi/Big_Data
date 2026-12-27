"""
etl_pipeline.py – Bagian I Tugas Besar: pipeline ETL (Extract -> Transform pandas -> Load star schema).

Sumber 1 (CSV)  : data/sources/weather_events_2021_2022.csv  (US Weather Events 2021–2022 + data sintetis)
Sumber 2 (JSON) : NWS API https://api.weather.gov/alerts/active (peringatan cuaca live)
Data lake       : data_lake/raw/etl/<run_id>/  (salinan mentah setiap ekstraksi)
Warehouse       : Supabase PostgreSQL, schema dw (lihat sql/dw_schema.sql)
Log             : logs/extract_log.csv, logs/transform_log.json, logs/load_log.csv, logs/etl_<run_id>.log

Jalankan: python src/etl_pipeline.py   (butuh DB_HOST, DB_USER, DB_PASSWORD; opsional NWS_USER_AGENT)
"""
from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
import requests

ROOT = Path(__file__).resolve().parents[1]
SOURCE1_CSV = ROOT / "data" / "sources" / "weather_events_2021_2022.csv"
LAKE_DIR = ROOT / "data_lake" / "raw" / "etl"
LOG_DIR = ROOT / "logs"
SQL_DIR = ROOT / "sql"
OUT_DIR = ROOT / "data" / "warehouse_etl"          # salinan CSV tabel hasil transform (luaran dataset)

NWS_URL = "https://api.weather.gov/alerts/active"
NWS_PARAMS = {"status": "actual", "message_type": "alert,update"}
NWS_HEADERS = {"User-Agent": os.getenv("NWS_USER_AGENT", "weather-uas-student-project"),
               "Accept": "application/geo+json"}

US_STATES = {
    "Northeast": "CT ME MA NH RI VT NJ NY PA",
    "Midwest": "IL IN MI OH WI IA KS MN MO NE ND SD",
    "South": "DE FL GA MD NC SC VA DC WV AL KY MS TN AR LA OK TX",
    "West": "AZ CO ID MT NV NM UT WY AK CA HI OR WA",
}
STATE_REGION = {s: r for r, states in US_STATES.items() for s in states.split()}
SEVERITY_LEVEL = {  # ordinal encoding
    "Unknown": (0, "historical"), "Other": (0, "historical"), "Light": (1, "historical"),
    "Moderate": (2, "historical"), "Heavy": (3, "historical"), "Severe": (4, "historical"),
    "Minor": (1, "CAP"), "Extreme": (4, "CAP"),
}
SEASON = {12: "Winter", 1: "Winter", 2: "Winter", 3: "Spring", 4: "Spring", 5: "Spring",
          6: "Summer", 7: "Summer", 8: "Summer", 9: "Fall", 10: "Fall", 11: "Fall"}
RUSH_HOURS = {7, 8, 9, 16, 17, 18, 19}

log = logging.getLogger("etl")


def setup_logging(run_id: str):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
    log.handlers.clear()
    log.setLevel(logging.INFO)
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(LOG_DIR / f"etl_{run_id}.log", encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)
    log.propagate = False


def _append_csv(path: Path, row: dict):
    new = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


# =================================================================== EXTRACT
def _log_extract(run_id: str, source: str, df: pd.DataFrame, size_bytes: int, seconds: float, raw_path: Path):
    row = {"timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"), "run_id": run_id,
           "sumber": source, "baris": len(df), "kolom": df.shape[1], "ukuran_bytes": size_bytes,
           "ukuran_mb": round(size_bytes / 1e6, 3), "waktu_detik": round(seconds, 3),
           "file_mentah": str(raw_path.relative_to(ROOT))}
    _append_csv(LOG_DIR / "extract_log.csv", row)
    log.info("[EXTRACT] %s: %s baris x %s kolom, %.2f MB, %.2f dtk -> %s", source, f"{len(df):,}", df.shape[1],
             size_bytes / 1e6, seconds, row["file_mentah"])
    return row


def extract_etl_source1(run_id: str, run_dir: Path) -> pd.DataFrame:
    """Sumber 1 (CSV). Dibaca apa adanya sebagai teks, tanpa cleaning; salinan mentah disimpan ke data lake."""
    t = time.time()
    raw_path = run_dir / "source1_weather_events.csv"
    shutil.copy2(SOURCE1_CSV, raw_path)
    df = pd.read_csv(raw_path, dtype=str, keep_default_na=False)
    _log_extract(run_id, "source1_weather_events_csv", df, raw_path.stat().st_size, time.time() - t, raw_path)
    return df


def extract_etl_source2(run_id: str, run_dir: Path, attempts: int = 4) -> pd.DataFrame:
    """Sumber 2 (NWS API, JSON). Respons mentah disimpan utuh ke data lake; DataFrame hanya hasil flatten."""
    t = time.time()
    for n in range(1, attempts + 1):
        try:
            r = requests.get(NWS_URL, params=NWS_PARAMS, headers=NWS_HEADERS, timeout=30)
            r.raise_for_status()
            break
        except Exception as exc:
            if n == attempts:
                raise
            log.warning("[EXTRACT] NWS percobaan %d/%d gagal (%s)", n, attempts, exc)
            time.sleep(2 ** n)
    raw_path = run_dir / "source2_nws_alerts.json"
    raw_path.write_bytes(r.content)
    df = pd.json_normalize(r.json().get("features", []))
    _log_extract(run_id, "source2_nws_alerts_api", df, len(r.content), time.time() - t, raw_path)
    return df


# ================================================================= TRANSFORM
def to_snake(name: str) -> str:
    """'StartTime(UTC)' -> 'start_time_utc', 'properties.areaDesc' -> 'properties_area_desc',
    'properties.@id' -> 'properties_at_id' (agar tidak bentrok dengan 'properties.id')."""
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.replace("@", "at_"))
    return re.sub(r"[^0-9a-zA-Z]+", "_", s).strip("_").lower()


def _blank_to_nan(s: pd.Series) -> pd.Series:
    s = s.astype("string").str.strip()
    return s.mask(s == "").astype(object)


def _tlog(report: list, step: str, **kw):
    report.append({"langkah": step, **kw})
    log.info("[TRANSFORM] %s %s", step, json.dumps(kw, default=str, ensure_ascii=False))


def clean_source1(raw: pd.DataFrame, report: list) -> pd.DataFrame:
    df = raw.copy()
    df.columns = [to_snake(c) for c in df.columns]                                   # snake_case
    _tlog(report, "rename_snake_case", kolom=list(df.columns))

    # --- duplicate removal (berdasarkan primary key event_id)
    n0 = len(df)
    df = df.drop_duplicates()
    n_exact = n0 - len(df)
    anomaly = (sum((df[c] != df[c].str.strip()).astype(int) for c in ["city", "type", "county"])
               + df["county"].str.islower().astype(int) + df["type"].str.strip().str.islower().astype(int))
    df = (df.assign(_anomaly=anomaly).sort_values(["event_id", "_anomaly"])
            .drop_duplicates("event_id", keep="first").drop(columns="_anomaly"))
    _tlog(report, "hapus_duplikat", baris_awal=n0, duplikat_persis=n_exact, duplikat_kunci=n0 - n_exact - len(df),
          baris_akhir=len(df), aturan="drop_duplicates() lalu event_id unik; simpan versi dengan format paling bersih")

    # --- standardisasi teks
    for c in df.columns:
        df[c] = _blank_to_nan(df[c])
    df["type"] = df["type"].str.title()
    df["severity"] = df["severity"].replace({"UNK": "Unknown"})
    df["state"] = df["state"].str.upper()
    _tlog(report, "standardisasi_teks", nilai_type=sorted(df["type"].dropna().unique()),
          nilai_severity=sorted(df["severity"].dropna().unique()))

    # --- konversi tipe data & format waktu
    df["start_time_utc"] = pd.to_datetime(df["start_time_utc"], format="%m/%d/%y %H:%M", errors="coerce", utc=True)
    df["end_time_utc"] = pd.to_datetime(df["end_time_utc"], format="%m/%d/%y %H:%M", errors="coerce", utc=True)
    for c in ["precipitation_in", "location_lat", "location_lng"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    bad_time = int(df["start_time_utc"].isna().sum())
    df = df.dropna(subset=["event_id", "type", "start_time_utc"])
    neg = df["end_time_utc"] < df["start_time_utc"]
    df.loc[neg, "end_time_utc"] = df.loc[neg, "start_time_utc"]
    _tlog(report, "konversi_tipe_waktu", format_waktu="M/D/YY H:MM (UTC) -> datetime64[ns, UTC]",
          waktu_tidak_valid_dibuang=bad_time, end_lebih_awal_diperbaiki=int(neg.sum()))

    # --- missing value
    miss_before = {c: int(df[c].isna().sum()) for c in ["precipitation_in", "severity", "city", "zip_code"]}
    df["precip_imputed"] = df["precipitation_in"].isna()
    df["precipitation_in"] = df["precipitation_in"].fillna(df.groupby("type")["precipitation_in"].transform("median"))
    df["severity_imputed"] = df["severity"].isna()
    mode_by_type = df.dropna(subset=["severity"]).groupby("type")["severity"].agg(lambda s: s.mode().iat[0])
    df["severity"] = df["severity"].fillna(df["type"].map(mode_by_type))
    df["city"] = df["city"].fillna(df["county"]).fillna("Unknown")
    df["zip_code"] = df["zip_code"].fillna("Unknown")
    _tlog(report, "missing_value", sebelum=miss_before,
          strategi={"precipitation_in": "median per tipe (numerik, distribusi miring)",
                    "severity": "modus per tipe (kategorikal)", "city": "isi dari county lalu 'Unknown'",
                    "zip_code": "'Unknown' (kategorikal, tidak bisa ditebak)"},
          sesudah={c: int(df[c].isna().sum()) for c in miss_before})
    return df


def handle_outliers(df: pd.DataFrame, report: list) -> pd.DataFrame:
    """Durasi: IQR (Q1-1,5IQR .. Q3+1,5IQR). Presipitasi (sangat miring): Z-score > 3 pada log1p."""
    df["duration_hours"] = (df["end_time_utc"] - df["start_time_utc"]).dt.total_seconds() / 3600
    q1, q3 = df["duration_hours"].quantile([0.25, 0.75])
    iqr = q3 - q1
    lo, hi = max(0.0, q1 - 1.5 * iqr), q3 + 1.5 * iqr
    df["is_duration_outlier"] = ~df["duration_hours"].between(lo, hi)
    df["duration_hours_capped"] = df["duration_hours"].clip(lo, hi)

    lp = np.log1p(df["precipitation_in"])
    mu, sd = lp.mean(), lp.std()
    z = (lp - mu) / sd
    cap = float(np.expm1(mu + 3 * sd))
    df["is_precip_outlier"] = z > 3
    df["precipitation_capped"] = df["precipitation_in"].clip(0, cap)
    _tlog(report, "outlier", durasi={"metode": "IQR", "q1": round(q1, 3), "q3": round(q3, 3),
                                     "batas_bawah": round(lo, 3), "batas_atas": round(hi, 3),
                                     "jumlah_outlier": int(df["is_duration_outlier"].sum()), "tindakan": "capping (winsorize)"},
          presipitasi={"metode": "Z-score > 3 pada log1p(presipitasi)", "batas_atas_in": round(cap, 3),
                       "jumlah_outlier": int(df["is_precip_outlier"].sum()), "tindakan": "capping"})
    return df


def normalize_encode(df: pd.DataFrame, report: list) -> pd.DataFrame:
    for src, dst in [("duration_hours_capped", "duration_norm"), ("precipitation_capped", "precipitation_norm")]:
        mn, mx = df[src].min(), df[src].max()
        df[dst] = (df[src] - mn) / (mx - mn) if mx > mn else 0.0
    df["severity_level"] = df["severity"].map(lambda s: SEVERITY_LEVEL.get(s, (0, ""))[0]).astype("int16")
    _tlog(report, "normalisasi_encoding", normalisasi="min-max [0,1]: duration_hours_capped, precipitation_capped",
          encoding={"severity": "ordinal (Unknown/Other=0, Light=1, Moderate=2, Heavy=3, Severe=4)",
                    "event_type": "label encoding -> event_type_key (dim_event_type)",
                    "state/lokasi": "surrogate key -> dim_state / dim_location"})
    return df


def transform_source2(raw: pd.DataFrame, snapshot_at: pd.Timestamp, report: list) -> pd.DataFrame:
    df = raw.copy()
    df.columns = [to_snake(c) for c in df.columns]
    n0 = len(df)
    p = lambda c: df.get(f"properties_{c}")  # noqa: E731
    out = pd.DataFrame({
        "alert_id": p("id"), "event_type": p("event"), "severity": p("severity"),
        "onset_txt": p("onset").fillna(p("effective")).fillna(p("sent")),
        "ends_txt": p("ends").fillna(p("expires")), "sent_txt": p("sent"),
        "urgency": p("urgency"), "certainty": p("certainty"), "area_desc": p("area_desc"),
        "ugc": p("geocode_ugc"),
    })
    out = out.dropna(subset=["alert_id", "event_type", "onset_txt"]).drop_duplicates("alert_id")
    out["onset_utc"] = pd.to_datetime(out["onset_txt"], utc=True, errors="coerce", format="ISO8601")
    out["ends_utc"] = pd.to_datetime(out["ends_txt"], utc=True, errors="coerce", format="ISO8601")
    out["sent_utc"] = pd.to_datetime(out["sent_txt"], utc=True, errors="coerce", format="ISO8601")
    out = out.dropna(subset=["onset_utc"])
    out.loc[out["ends_utc"] < out["onset_utc"], "ends_utc"] = pd.NaT
    out["severity"] = out["severity"].fillna("Unknown").replace({"": "Unknown"})
    out["urgency"] = out["urgency"].fillna("Unknown")
    out["certainty"] = out["certainty"].fillna("Unknown")
    out["area_desc"] = out["area_desc"].fillna("Unknown").str.strip().str.slice(0, 200).str.strip()
    out["state_code"] = out["ugc"].map(lambda v: v[0][:2].upper() if isinstance(v, list) and v else "XX")
    out["duration_hours"] = (out["ends_utc"] - out["onset_utc"]).dt.total_seconds() / 3600
    out["is_active"] = (out["onset_utc"] <= snapshot_at) & (out["ends_utc"].isna() | (out["ends_utc"] >= snapshot_at))
    out["snapshot_at"] = snapshot_at
    _tlog(report, "transform_nws", baris_awal=n0, baris_akhir=len(out),
          aturan="kolom wajib terisi, alert_id unik, waktu ISO -> UTC, state dari kode zona UGC")
    return out.drop(columns=["onset_txt", "ends_txt", "sent_txt", "ugc"])


def enrich_features(hist: pd.DataFrame, nws: pd.DataFrame, report: list) -> tuple[pd.DataFrame, pd.DataFrame]:
    # waktu lokal per zona waktu stasiun
    local = pd.Series(pd.NaT, index=hist.index, dtype="datetime64[ns]")
    for tz, idx in hist.groupby("time_zone").groups.items():
        local.loc[idx] = hist.loc[idx, "start_time_utc"].dt.tz_convert(tz).dt.tz_localize(None)
    hist["start_time_local"] = local
    hist["start_hour_local"] = hist["start_time_local"].dt.hour.astype("int16")
    weekday = hist["start_time_local"].dt.dayofweek < 5
    hist["is_rush_hour"] = weekday & hist["start_hour_local"].isin(RUSH_HOURS)
    hist["precip_rate_in_per_hour"] = hist["precipitation_capped"] / hist["duration_hours_capped"].clip(lower=1 / 60)
    ym = hist["start_time_local"].dt.to_period("M")
    hist["events_same_location_month"] = hist.groupby(["airport_code", ym])["event_id"].transform("size").astype("int32")
    hist = hist.sort_values(["airport_code", "start_time_utc"])
    hist["hours_since_prev_event_location"] = (hist.groupby("airport_code")["start_time_utc"].diff()
                                               .dt.total_seconds() / 3600)

    # join/merge dengan sumber 2: agregat alert NWS per negara bagian
    agg = (nws.groupby("state_code")
              .agg(nws_total_alerts=("alert_id", "size"), nws_active_alerts=("is_active", "sum"),
                   nws_severe_alerts=("severity", lambda s: s.isin(["Severe", "Extreme"]).sum()))
              .reset_index())
    hist = hist.merge(agg[["state_code", "nws_active_alerts"]], how="left", left_on="state", right_on="state_code")
    hist["state_nws_active_alerts"] = hist["nws_active_alerts"].fillna(0).astype("int32")
    hist = hist.drop(columns=["state_code", "nws_active_alerts"])
    _tlog(report, "feature_engineering_join",
          fitur_baru=["duration_hours", "start_time_local", "start_hour_local", "is_rush_hour",
                      "precip_rate_in_per_hour", "events_same_location_month", "hours_since_prev_event_location",
                      "state_nws_active_alerts (join sumber 2)", "is_weekend & season (dim_date)",
                      "region (dim_state)"],
          join="LEFT JOIN historis x agregat NWS per state", state_dengan_alert=int((agg["nws_active_alerts"] > 0).sum()))
    return hist, agg


def build_star_schema(hist: pd.DataFrame, nws: pd.DataFrame, agg: pd.DataFrame, snapshot_at) -> dict:
    # dim_state (snowflake: induk dim_location)
    codes = sorted(set(hist["state"]) | set(nws["state_code"]))
    dim_state = pd.DataFrame({"state_code": codes})
    dim_state["region"] = dim_state["state_code"].map(STATE_REGION).fillna("Marine")
    dim_state["is_marine_zone"] = ~dim_state["state_code"].isin(STATE_REGION)
    dim_state = dim_state.merge(agg, on="state_code", how="left")
    for c in ["nws_total_alerts", "nws_active_alerts", "nws_severe_alerts"]:
        dim_state[c] = dim_state[c].fillna(0).astype("int32")
    dim_state["nws_snapshot_at"] = snapshot_at
    dim_state.insert(0, "state_key", np.arange(1, len(dim_state) + 1, dtype="int16"))
    state_key = dict(zip(dim_state.state_code, dim_state.state_key))

    # dim_location
    loc = (hist.sort_values("start_time_utc")
               .groupby("airport_code")
               .agg(city=("city", "first"), county=("county", "first"), zip_code=("zip_code", "first"),
                    time_zone=("time_zone", "first"), latitude=("location_lat", "first"),
                    longitude=("location_lng", "first"), state=("state", "first"))
               .reset_index())
    loc["state_key"] = loc["state"].map(state_key).astype("int16")
    loc.insert(0, "location_key", np.arange(1, len(loc) + 1, dtype="int32"))
    dim_location = loc.drop(columns="state")

    # dim_event_type
    def group(e: str) -> str:
        for g in ("Warning", "Watch", "Advisory", "Statement"):
            if g in e:
                return g
        return "Other"
    et = pd.concat([pd.DataFrame({"event_type": sorted(hist["type"].unique()), "event_group": "Historical event",
                                  "origin": "historical"}),
                    pd.DataFrame({"event_type": sorted(set(nws["event_type"]) - set(hist["type"])), "origin": "nws"})])
    et["event_group"] = et["event_group"].fillna(et["event_type"].map(group))
    et.insert(0, "event_type_key", np.arange(1, len(et) + 1, dtype="int16"))
    dim_event_type = et.reset_index(drop=True)
    et_key = dict(zip(dim_event_type.event_type, dim_event_type.event_type_key))

    # dim_severity
    sev = sorted(set(hist["severity"]) | set(nws["severity"]), key=lambda s: (SEVERITY_LEVEL.get(s, (0,))[0], s))
    dim_severity = pd.DataFrame({"severity": sev})
    dim_severity["severity_level"] = dim_severity["severity"].map(lambda s: SEVERITY_LEVEL.get(s, (0, ""))[0]).astype("int16")
    dim_severity["scale"] = dim_severity["severity"].map(lambda s: SEVERITY_LEVEL.get(s, (0, "CAP"))[1])
    dim_severity.insert(0, "severity_key", np.arange(1, len(dim_severity) + 1, dtype="int16"))
    sev_key = dict(zip(dim_severity.severity, dim_severity.severity_key))

    # dim_date (tanggal lokal event historis + tanggal onset alert NWS)
    dates = pd.concat([hist["start_time_local"].dt.normalize(), nws["onset_utc"].dt.tz_localize(None).dt.normalize()])
    rng = pd.date_range(dates.min(), dates.max(), freq="D")
    dim_date = pd.DataFrame({"full_date": rng})
    dim_date["date_key"] = dim_date["full_date"].dt.strftime("%Y%m%d").astype("int32")
    dim_date["year"] = dim_date["full_date"].dt.year.astype("int16")
    dim_date["quarter"] = dim_date["full_date"].dt.quarter.astype("int16")
    dim_date["month"] = dim_date["full_date"].dt.month.astype("int16")
    dim_date["month_name"] = dim_date["full_date"].dt.month_name()
    dim_date["day"] = dim_date["full_date"].dt.day.astype("int16")
    dim_date["day_of_week"] = (dim_date["full_date"].dt.dayofweek + 1).astype("int16")
    dim_date["day_name"] = dim_date["full_date"].dt.day_name()
    dim_date["is_weekend"] = dim_date["day_of_week"] >= 6
    dim_date["season"] = dim_date["month"].map(SEASON)
    dim_date["full_date"] = dim_date["full_date"].dt.date
    dim_date = dim_date[["date_key", "full_date", "year", "quarter", "month", "month_name", "day", "day_of_week",
                         "day_name", "is_weekend", "season"]]

    # fact_weather_event
    f = hist.copy()
    f["date_key"] = f["start_time_local"].dt.strftime("%Y%m%d").astype("int32")
    f["location_key"] = f["airport_code"].map(dict(zip(dim_location.airport_code, dim_location.location_key))).astype("int32")
    f["event_type_key"] = f["type"].map(et_key).astype("int16")
    f["severity_key"] = f["severity"].map(sev_key).astype("int16")
    fact_weather_event = f[[
        "event_id", "date_key", "location_key", "event_type_key", "severity_key", "start_time_utc", "end_time_utc",
        "start_time_local", "start_hour_local", "is_rush_hour", "duration_hours", "duration_hours_capped",
        "duration_norm", "is_duration_outlier", "precipitation_in", "precipitation_capped", "precipitation_norm",
        "is_precip_outlier", "precip_rate_in_per_hour", "precip_imputed", "severity_imputed",
        "events_same_location_month", "hours_since_prev_event_location", "state_nws_active_alerts"]].copy()
    fact_weather_event = fact_weather_event.sort_values("event_id").reset_index(drop=True)

    # fact_nws_alert
    a = nws.copy()
    a["date_key"] = a["onset_utc"].dt.strftime("%Y%m%d").astype("int32")
    a["state_key"] = a["state_code"].map(state_key).astype("int16")
    a["event_type_key"] = a["event_type"].map(et_key).astype("int16")
    a["severity_key"] = a["severity"].map(sev_key).astype("int16")
    fact_nws_alert = a[["alert_id", "date_key", "state_key", "event_type_key", "severity_key", "onset_utc",
                        "ends_utc", "sent_utc", "duration_hours", "urgency", "certainty", "area_desc",
                        "is_active", "snapshot_at"]].reset_index(drop=True)

    dim_state = dim_state[["state_key", "state_code", "region", "is_marine_zone", "nws_total_alerts",
                           "nws_active_alerts", "nws_severe_alerts", "nws_snapshot_at"]]
    return {"dim_date": dim_date, "dim_state": dim_state, "dim_location": dim_location,
            "dim_event_type": dim_event_type, "dim_severity": dim_severity,
            "fact_weather_event": fact_weather_event, "fact_nws_alert": fact_nws_alert}


# ---------------------------------------------------------------- VALIDASI
FACT_DTYPES = {
    "event_id": "object", "date_key": "int32", "location_key": "int32", "event_type_key": "int16",
    "severity_key": "int16", "start_time_utc": "datetime64[ns, UTC]", "end_time_utc": "datetime64[ns, UTC]",
    "start_hour_local": "int16", "is_rush_hour": "bool", "duration_norm": "float64", "precipitation_norm": "float64",
    "is_duration_outlier": "bool", "is_precip_outlier": "bool", "events_same_location_month": "int32",
    "state_nws_active_alerts": "int32",
}


def validate(t: dict, raw_hist: pd.DataFrame) -> pd.DataFrame:
    """Minimal 6 aturan: uniqueness, null, range, datatype, referential integrity, distribusi."""
    f, d = t["fact_weather_event"], t
    rows = []

    def add(rule, kategori, expected, actual, ok):
        rows.append({"aturan": rule, "kategori": kategori, "diharapkan": expected, "aktual": actual,
                     "status": "Berhasil" if ok else "Gagal"})

    dup = int(f["event_id"].duplicated().sum())
    add("event_id unik di fact_weather_event", "uniqueness", 0, dup, dup == 0)
    dupk = sum(int(d[k][c].duplicated().sum()) for k, c in [("dim_location", "airport_code"), ("dim_state", "state_code"),
                                                           ("dim_event_type", "event_type"), ("fact_nws_alert", "alert_id")])
    add("natural key dimensi & alert_id unik", "uniqueness", 0, dupk, dupk == 0)
    req = ["event_id", "date_key", "location_key", "event_type_key", "severity_key", "start_time_utc",
           "end_time_utc", "duration_hours", "precipitation_in"]
    nn = int(f[req].isna().sum().sum())
    add("kolom wajib fakta tanpa NULL", "null", 0, nn, nn == 0)
    nd = int(d["dim_location"].isna().sum().sum())
    add("dim_location tanpa NULL", "null", 0, nd, nd == 0)
    loc = d["dim_location"]
    bad_coord = int((~loc.latitude.between(-90, 90) | ~loc.longitude.between(-180, 180)).sum())
    add("koordinat dalam rentang", "range", 0, bad_coord, bad_coord == 0)
    bad_norm = int((~f.duration_norm.between(0, 1) | ~f.precipitation_norm.between(0, 1)).sum())
    add("nilai normalisasi di [0, 1]", "range", 0, bad_norm, bad_norm == 0)
    bad_val = int(((f.duration_hours < 0) | (f.precipitation_in < 0) | ~f.start_hour_local.between(0, 23)).sum())
    add("durasi & presipitasi >= 0, jam 0–23", "range", 0, bad_val, bad_val == 0)
    wrong = [c for c, dt in FACT_DTYPES.items() if str(f[c].dtype) != dt]
    add("tipe data kolom fakta sesuai skema", "datatype", "[]", str(wrong), not wrong)
    ri = (int((~f.date_key.isin(d["dim_date"].date_key)).sum())
          + int((~f.location_key.isin(loc.location_key)).sum())
          + int((~f.event_type_key.isin(d["dim_event_type"].event_type_key)).sum())
          + int((~f.severity_key.isin(d["dim_severity"].severity_key)).sum())
          + int((~loc.state_key.isin(d["dim_state"].state_key)).sum())
          + int((~d["fact_nws_alert"].state_key.isin(d["dim_state"].state_key)).sum()))
    add("semua foreign key ada di dimensi", "referential integrity", 0, ri, ri == 0)
    # distribusi: proporsi tipe cuaca setelah transform vs data mentah (event_id unik, tipe diseragamkan)
    raw_types = (raw_hist.drop_duplicates("EventId")["Type"].str.strip().str.title().value_counts(normalize=True))
    names = d["dim_event_type"].set_index("event_type_key")["event_type"]
    new_types = f["event_type_key"].map(names).value_counts(normalize=True)
    diff = float((raw_types - new_types).abs().max() * 100)
    add("proporsi tipe cuaca bergeser < 0,5 poin %", "distribusi", "< 0.5", round(diff, 4), diff < 0.5)
    out_share = float(max(f.is_duration_outlier.mean(), f.is_precip_outlier.mean()) * 100)
    add("porsi outlier yang di-cap < 15%", "distribusi", "< 15", round(out_share, 2), out_share < 15)
    return pd.DataFrame(rows)


def validate_raw(raw: pd.DataFrame) -> pd.DataFrame:
    """Aturan yang sama diterapkan pada data mentah (sebelum perbaikan) untuk menunjukkan masalah yang diperbaiki."""
    r = raw.copy()
    st = pd.to_datetime(r["StartTime(UTC)"], format="%m/%d/%y %H:%M", errors="coerce")
    rows = [
        ("EventId unik", "uniqueness", 0, int(r["EventId"].duplicated().sum())),
        ("Severity/Precipitation tanpa nilai kosong", "null", 0,
         int((r["Severity"] == "").sum() + (r["Precipitation(in)"] == "").sum())),
        ("nilai Type baku (7 kategori)", "distribusi", 7, int(r["Type"].nunique())),
        ("waktu bertipe datetime", "datatype", "datetime", str(r["StartTime(UTC)"].dtype)),
        ("StartTime dapat di-parse", "range", 0, int(st.isna().sum())),
    ]
    out = pd.DataFrame(rows, columns=["aturan", "kategori", "diharapkan", "aktual"])
    out["status"] = np.where(out["diharapkan"].astype(str) == out["aktual"].astype(str), "Berhasil", "Gagal")
    return out


def transform(raw1: pd.DataFrame, raw2: pd.DataFrame, run_id: str) -> tuple[dict, dict]:
    report: list = []
    snapshot_at = pd.Timestamp.now(tz="UTC").floor("s")
    pre = validate_raw(raw1)
    log.info("[TRANSFORM] validasi sebelum perbaikan: %d aturan gagal", int((pre.status == "Gagal").sum()))
    hist = clean_source1(raw1, report)
    hist = handle_outliers(hist, report)
    hist = normalize_encode(hist, report)
    nws = transform_source2(raw2, snapshot_at, report)
    hist, agg = enrich_features(hist, nws, report)
    tables = build_star_schema(hist, nws, agg, snapshot_at)
    post = validate(tables, raw1)
    log.info("[TRANSFORM] validasi sesudah perbaikan: %d/%d aturan berhasil",
             int((post.status == "Berhasil").sum()), len(post))
    summary = {"run_id": run_id, "langkah": report, "validasi_sebelum": pre.to_dict("records"),
               "validasi_sesudah": post.to_dict("records"),
               "tabel": {k: {"baris": len(v), "kolom": v.shape[1]} for k, v in tables.items()}}
    (LOG_DIR / "transform_log.json").write_text(json.dumps(summary, indent=2, default=str, ensure_ascii=False),
                                                encoding="utf-8")
    if (post.status != "Berhasil").any():
        raise ValueError("validasi gagal: " + "; ".join(post.loc[post.status != "Berhasil", "aturan"]))
    return tables, summary


# ===================================================================== LOAD
LOAD_ORDER = ["dim_date", "dim_state", "dim_location", "dim_event_type", "dim_severity",
              "fact_weather_event", "fact_nws_alert"]


def connect():
    conn = psycopg2.connect(host=os.environ["DB_HOST"], port=int(os.getenv("DB_PORT", "5432")),
                            dbname=os.getenv("DB_NAME", "postgres"), user=os.environ["DB_USER"],
                            password=os.environ["DB_PASSWORD"], sslmode="require", connect_timeout=30)
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = 0")
    conn.commit()
    return conn


def _load_log(cur, run_id, step, obj, rows, status, started, seconds, msg=""):
    finished = datetime.now(timezone.utc)
    if cur is not None:
        cur.execute("""INSERT INTO dw.etl_load_log (run_id, step, object_name, rows, status, started_at, finished_at,
                       seconds, message) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id, step, obj, rows, status, started, finished, round(seconds, 3), msg[:500]))
    _append_csv(LOG_DIR / "load_log.csv", {"run_id": run_id, "step": step, "objek": obj, "baris": rows,
                                          "status": status, "mulai": started.isoformat(timespec="seconds"),
                                          "selesai": finished.isoformat(timespec="seconds"),
                                          "waktu_detik": round(seconds, 3), "pesan": msg[:200]})


def load(tables: dict, run_id: str) -> dict:
    """Full refresh dalam satu transaksi: TRUNCATE lalu COPY dimensi -> fakta. Gagal = rollback semua."""
    conn = connect()
    result = {}
    try:
        with conn.cursor() as cur:
            cur.execute((SQL_DIR / "dw_schema.sql").read_text(encoding="utf-8"))
            conn.commit()
            log.info("[LOAD] koneksi ke Supabase OK, schema dw siap")
            cur.execute("TRUNCATE " + ", ".join(f"dw.{t}" for t in reversed(LOAD_ORDER)))
            for name in LOAD_ORDER:
                df = tables[name]
                started, t = datetime.now(timezone.utc), time.time()
                buf = io.StringIO()
                df.to_csv(buf, index=False, header=False, date_format="%Y-%m-%d %H:%M:%S%z")
                buf.seek(0)
                cur.copy_expert(f"COPY dw.{name} ({', '.join(df.columns)}) FROM STDIN WITH (FORMAT csv)", buf)
                result[name] = len(df)
                _load_log(cur, run_id, "load", f"dw.{name}", len(df), "SUCCESS", started, time.time() - t)
                log.info("[LOAD] dw.%s: %s baris (%.1f dtk)", name, f"{len(df):,}", time.time() - t)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            _load_log(cur, run_id, "load", "dw.*", None, "FAILED", datetime.now(timezone.utc), 0, str(exc))
        conn.commit()
        conn.close()
        raise
    # verifikasi: baca ulang jumlah baris dari warehouse
    with conn.cursor() as cur:
        for name in LOAD_ORDER:
            started, t = datetime.now(timezone.utc), time.time()
            cur.execute(f"SELECT count(*) FROM dw.{name}")
            n = cur.fetchone()[0]
            ok = n == result[name]
            _load_log(cur, run_id, "verify", f"dw.{name}", n, "SUCCESS" if ok else "FAILED", started, time.time() - t,
                      f"diharapkan {result[name]}")
            if not ok:
                raise ValueError(f"dw.{name}: {n} baris di database, diharapkan {result[name]}")
    conn.commit()
    conn.close()
    return result


def run_analytics(run_id: str) -> list[dict]:
    """Jalankan 10 query analitik; hasil disimpan ke logs/query_results/, waktu dicatat di load log."""
    text = (SQL_DIR / "analytics_queries.sql").read_text(encoding="utf-8")
    queries = re.findall(r"-- name: (\w+)\n(.*?)(?=\n-- name: |\Z)", text, flags=re.S)
    out_dir = LOG_DIR / "query_results"
    out_dir.mkdir(exist_ok=True)
    conn, summary = connect(), []
    with conn.cursor() as cur:
        for name, sql in queries:
            started, t = datetime.now(timezone.utc), time.time()
            cur.execute(sql)
            cols = [c.name for c in cur.description]
            rows = cur.fetchall()
            pd.DataFrame(rows, columns=cols).to_csv(out_dir / f"{name}.csv", index=False)
            _load_log(cur, run_id, "query", name, len(rows), "SUCCESS", started, time.time() - t)
            summary.append({"query": name, "baris_hasil": len(rows), "waktu_detik": round(time.time() - t, 3)})
            log.info("[QUERY] %s: %d baris (%.2f dtk)", name, len(rows), time.time() - t)
    conn.commit()
    conn.close()
    return summary


# ============================================================== PIPELINE
class PipelineError(RuntimeError):
    pass


def run_stage(name, fn, *args):
    log.info("Proses %s dimulai", name)
    t = time.time()
    try:
        out = fn(*args)
    except Exception as exc:
        log.error("Proses %s GAGAL: %s: %s", name, type(exc).__name__, exc)
        raise PipelineError(f"Pipeline ETL berhenti pada tahap {name}: {exc}") from exc
    log.info("Proses %s berhasil (%.1f dtk)", name, time.time() - t)
    return out


def run_etl() -> dict:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    setup_logging(run_id)
    run_dir = LAKE_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    log.info("========== ETL Pipeline dimulai (run %s) ==========", run_id)
    raw1 = run_stage("Extract sumber 1 (CSV)", extract_etl_source1, run_id, run_dir)
    raw2 = run_stage("Extract sumber 2 (NWS API)", extract_etl_source2, run_id, run_dir)
    tables, tsum = run_stage("Transform", transform, raw1, raw2, run_id)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(OUT_DIR / f"{name}.csv", index=False, date_format="%Y-%m-%d %H:%M:%S%z")
    loaded = run_stage("Load", load, tables, run_id)
    queries = run_stage("Query analitik", run_analytics, run_id)
    total = round(time.time() - t0, 1)
    log.info("========== ETL Pipeline selesai (%.1f dtk) ==========", total)
    summary = {"run_id": run_id, "durasi_total_detik": total, "extract": {"source1": len(raw1), "source2": len(raw2)},
               "transform": tsum["tabel"], "load": loaded, "queries": queries}
    (LOG_DIR / f"etl_summary_{run_id}.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False),
                                                        encoding="utf-8")
    return summary


if __name__ == "__main__":
    try:
        print(json.dumps(run_etl(), indent=2, ensure_ascii=False))
    except PipelineError as e:
        print(e, file=sys.stderr)
        sys.exit(1)
