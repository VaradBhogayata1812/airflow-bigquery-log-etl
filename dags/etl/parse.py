"""Parse IIS / W3C extended log files into a clean, BigQuery-ready DataFrame.

The raw W3SVC1 logs come in two layouts (14 and 18 fields), with space or tab
separators. Both are normalised to the same 18-column schema here.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

COLUMNS_18 = [
    "date", "time", "s_ip", "cs_method", "cs_uri_stem", "cs_uri_query",
    "s_port", "cs_username", "c_ip", "cs_user_agent", "cs_cookie", "cs_referer",
    "sc_status", "sc_substatus", "sc_win32_status", "sc_bytes", "cs_bytes", "time_taken",
]
COLUMNS_14 = [
    "date", "time", "s_ip", "cs_method", "cs_uri_stem", "cs_uri_query",
    "s_port", "cs_username", "c_ip", "cs_user_agent",
    "sc_status", "sc_substatus", "sc_win32_status", "time_taken",
]
INT_COLUMNS = ["s_port", "sc_status", "sc_substatus", "sc_win32_status", "sc_bytes", "cs_bytes", "time_taken"]


def _read_rows(path: Path, sep: str | None) -> list[list[str]]:
    with open(path, encoding="utf-8", errors="replace") as fh:
        return [line.rstrip("\n").split(sep) for line in fh if line.strip() and not line.startswith("#")]


def read_log(path: str | Path) -> pd.DataFrame:
    """Read one log file, auto-detecting tab vs space separators and 14 vs 18 fields."""
    path = Path(path)
    for sep in ("\t", None):  # None = split on any whitespace
        rows = _read_rows(path, sep)
        width = len(rows[0]) if rows else 0
        if width in (14, 18):
            break
    else:
        raise ValueError(f"{path.name}: expected 14 or 18 fields, found {width}")

    df = pd.DataFrame([r for r in rows if len(r) == width])
    df.columns = COLUMNS_18 if width == 18 else COLUMNS_14
    return df.reindex(columns=COLUMNS_18)  # 14-field files get empty cookie/referer/bytes


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Type conversion and W3C null handling ('-' means empty)."""
    df = df.replace("-", pd.NA)
    df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    df["time"] = pd.to_datetime(df["time"], format="%H:%M:%S").dt.strftime("%H:%M:%S")
    for col in INT_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    return df


def flag_crawlers(df: pd.DataFrame) -> pd.DataFrame:
    """Mark every request from an IP that ever fetched /robots.txt as a crawler."""
    crawler_ips = set(df.loc[df["cs_uri_stem"].str.lower() == "/robots.txt", "c_ip"])
    df["is_crawler"] = df["c_ip"].isin(crawler_ips)
    return df
