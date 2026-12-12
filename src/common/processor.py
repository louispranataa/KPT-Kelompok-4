"""Modul pemrosesan data kualitas udara (validasi, filtering, agregasi, klasifikasi).

Modul ini dipakai bersama oleh Edge Node (mode distributed) dan Central Server
(mode centralized) untuk menjamin perbandingan algoritma yang 100% identik.
"""

from datetime import datetime, timezone
import math
import time
import uuid
import numpy as np

from src.common.config import (
    CATEGORY_SEVERITY,
    PHYSICAL_BOUNDS,
    PM10_THRESHOLDS,
    PM25_THRESHOLDS,
)


def _normalize_record(payload: dict) -> dict | None:
    """Normalisasi field alias (mis. temperature -> temp) tanpa mengubah input asli."""
    if not isinstance(payload, dict):
        return None
    normalized = dict(payload)
    if "temp" not in normalized and "temperature" in normalized:
        normalized["temp"] = normalized["temperature"]
    return normalized


def _is_valid_number(value: object) -> bool:
    """Pastikan nilai bertipe numerik valid (bukan bool, None, NaN, atau Inf)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(float(value))


def validate_reading(payload: dict) -> tuple[bool, str | None]:
    """Validasi kelengkapan field dan batas fisik wajar dari satu pesan sensor."""
    normalized = _normalize_record(payload)
    if normalized is None:
        return False, "payload_bukan_dict"

    base_required = ("sensor_id", "zone_id", "seq", "ts_created_ns", "pm25", "pm10", "temp", "humidity")
    for field in base_required:
        if field not in normalized or normalized[field] is None:
            return False, f"field_hilang:{field}"

    if ("msg_id" not in normalized or normalized["msg_id"] is None) and (
        "timestamp" not in normalized or normalized["timestamp"] is None
    ):
        return False, "field_hilang:msg_id_atau_timestamp"

    for metric, (low, high) in PHYSICAL_BOUNDS.items():
        val = normalized[metric]
        if not _is_valid_number(val):
            return False, f"bukan_angka:{metric}"
        fval = float(val)
        if fval < low or fval > high:
            return False, f"diluar_batas:{metric}"

    return True, None


def _iqr_inlier_mask(values: list[float], factor: float = 1.5) -> np.ndarray:
    """Hitung mask boolean untuk nilai yang lolos filter Interquartile Range (IQR)."""
    arr = np.asarray(values, dtype=float)
    n = len(arr)
    if n < 4:
        return np.ones(n, dtype=bool)

    q1, q3 = np.percentile(arr, [25, 75])
    iqr = q3 - q1
    if iqr <= 0.0:
        # Jika variasi data sangat seragam, tidak ada outlier yang dibuang oleh IQR
        return np.ones(n, dtype=bool)

    lower_bound = q1 - factor * iqr
    upper_bound = q3 + factor * iqr
    return (arr >= lower_bound) & (arr <= upper_bound)


def filter_outliers(records: list[dict], factor: float = 1.5) -> tuple[list[dict], int]:
    """Buang rekaman yang mengandung spike/outlier pada PM2.5 atau PM10 menggunakan IQR."""
    if len(records) < 4:
        return records, 0

    pm25_mask = _iqr_inlier_mask([float(r["pm25"]) for r in records], factor=factor)
    pm10_mask = _iqr_inlier_mask([float(r["pm10"]) for r in records], factor=factor)
    combined_mask = pm25_mask & pm10_mask

    clean_records = [rec for rec, keep in zip(records, combined_mask) if keep]
    dropped = len(records) - len(clean_records)
    return clean_records, dropped


def _classify_single_metric(value: float, thresholds: list[tuple[float, str]]) -> str:
    """Petakan nilai numerik ke label kategori berdasarkan tabel ambang batas."""
    for upper_bound, label in thresholds:
        if value <= upper_bound:
            return label
    return thresholds[-1][1]


def classify_air_quality(avg_pm25: float, avg_pm10: float) -> str:
    """Tentukan kategori kualitas udara berdasarkan tingkat keparahan tertinggi PM2.5/PM10."""
    cat_pm25 = _classify_single_metric(avg_pm25, PM25_THRESHOLDS)
    cat_pm10 = _classify_single_metric(avg_pm10, PM10_THRESHOLDS)
    if CATEGORY_SEVERITY[cat_pm25] >= CATEGORY_SEVERITY[cat_pm10]:
        return cat_pm25
    return cat_pm10


def process_window(
    records: list[dict],
    processor_id: str,
    zone_id: str,
    window_start_ns: int,
    window_end_ns: int,
) -> dict:
    """Proses sekumpulan data mentah dalam satu tumbling window menjadi ringkasan terstruktur."""
    proc_start_ns = time.perf_counter_ns()

    valid_records: list[dict] = []
    invalid_count = 0
    raw_timestamps: list[int] = []

    for rec in records:
        norm = _normalize_record(rec)
        if norm is not None and isinstance(norm.get("ts_created_ns"), int):
            raw_timestamps.append(norm["ts_created_ns"])
        is_valid, _ = validate_reading(norm)
        if is_valid and norm is not None:
            valid_records.append(norm)
        else:
            invalid_count += 1

    clean_records, outlier_count = filter_outliers(valid_records)
    dropped_count = invalid_count + outlier_count

    first_raw_ts_ns = min(raw_timestamps) if raw_timestamps else window_start_ns
    last_raw_ts_ns = max(raw_timestamps) if raw_timestamps else window_end_ns
    timestamp_processed = datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")

    if not clean_records:
        proc_ms = (time.perf_counter_ns() - proc_start_ns) / 1_000_000.0
        return {
            "batch_id": str(uuid.uuid4()),
            "processor_id": processor_id,
            "zone_id": zone_id,
            "sensors_seen": [],
            "window_start_ns": window_start_ns,
            "window_end_ns": window_end_ns,
            "first_raw_ts_ns": first_raw_ts_ns,
            "last_raw_ts_ns": last_raw_ts_ns,
            "raw_count": len(records),
            "valid_count": 0,
            "invalid_count": invalid_count,
            "outlier_count": outlier_count,
            "dropped_count": dropped_count,
            "avg_pm25": None,
            "max_pm25": None,
            "min_pm25": None,
            "avg_pm10": None,
            "avg_temp": None,
            "avg_humidity": None,
            "aqi_status": "NO_VALID_DATA",
            "proc_time_ms": round(proc_ms, 4),
            "timestamp_processed": timestamp_processed,
            "ts_processed_ns": time.time_ns(),
        }

    pm25_vals = np.array([float(r["pm25"]) for r in clean_records], dtype=float)
    pm10_vals = np.array([float(r["pm10"]) for r in clean_records], dtype=float)
    temp_vals = np.array([float(r["temp"]) for r in clean_records], dtype=float)
    hum_vals = np.array([float(r["humidity"]) for r in clean_records], dtype=float)
    sensors_seen = sorted({str(r["sensor_id"]) for r in clean_records})

    avg_pm25 = float(np.mean(pm25_vals))
    avg_pm10 = float(np.mean(pm10_vals))
    aqi_status = classify_air_quality(avg_pm25, avg_pm10)

    proc_ms = (time.perf_counter_ns() - proc_start_ns) / 1_000_000.0

    return {
        "batch_id": str(uuid.uuid4()),
        "processor_id": processor_id,
        "zone_id": zone_id,
        "sensors_seen": sensors_seen,
        "window_start_ns": window_start_ns,
        "window_end_ns": window_end_ns,
        "first_raw_ts_ns": first_raw_ts_ns,
        "last_raw_ts_ns": last_raw_ts_ns,
        "raw_count": len(records),
        "valid_count": len(clean_records),
        "invalid_count": invalid_count,
        "outlier_count": outlier_count,
        "dropped_count": dropped_count,
        "avg_pm25": round(avg_pm25, 2),
        "max_pm25": round(float(np.max(pm25_vals)), 2),
        "min_pm25": round(float(np.min(pm25_vals)), 2),
        "avg_pm10": round(avg_pm10, 2),
        "avg_temp": round(float(np.mean(temp_vals)), 2),
        "avg_humidity": round(float(np.mean(hum_vals)), 2),
        "aqi_status": aqi_status,
        "proc_time_ms": round(proc_ms, 4),
        "timestamp_processed": timestamp_processed,
        "ts_processed_ns": time.time_ns(),
    }
