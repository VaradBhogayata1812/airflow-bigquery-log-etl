"""IP geolocation enrichment via ipinfo.io.

Each unique IP is looked up once (not once per row), and failures degrade to
empty values instead of failing the whole task.
"""
from __future__ import annotations

import logging
import os
from typing import Callable

import pandas as pd
import requests

log = logging.getLogger(__name__)
GEO_COLUMNS = ["postal_code", "geo_city", "geo_state", "geo_country"]


def ipinfo_lookup(ip: str, token: str | None = None, timeout: float = 5.0) -> dict[str, str]:
    token = token or os.environ.get("IPINFO_TOKEN", "")
    try:
        r = requests.get(f"https://ipinfo.io/{ip}", params={"token": token} if token else None, timeout=timeout)
        r.raise_for_status()
        d = r.json()
    except (requests.RequestException, ValueError) as exc:
        log.warning("Geolocation failed for %s: %s", ip, exc)
        d = {}
    return {
        "postal_code": d.get("postal", ""),
        "geo_city": d.get("city", ""),
        "geo_state": d.get("region", ""),
        "geo_country": d.get("country", ""),
    }


def add_geolocation(df: pd.DataFrame, lookup: Callable[[str], dict] = ipinfo_lookup) -> pd.DataFrame:
    unique_ips = df["c_ip"].dropna().unique()
    geo = pd.DataFrame([{"c_ip": ip, **lookup(ip)} for ip in unique_ips], columns=["c_ip", *GEO_COLUMNS])
    return df.merge(geo, on="c_ip", how="left")
