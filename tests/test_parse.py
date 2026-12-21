"""Unit tests for parsing and enrichment. Runs offline: no GCP, no Airflow."""
from pathlib import Path

import pandas as pd

from etl.geo import add_geolocation
from etl.parse import COLUMNS_18, clean, flag_crawlers, read_log

LOG_18 = """#Software: Microsoft Internet Information Services 6.0
#Fields: date time s-ip cs-method cs-uri-stem cs-uri-query s-port cs-username c-ip cs(User-Agent) cs(Cookie) cs(Referer) sc-status sc-substatus sc-win32-status sc-bytes cs-bytes time-taken
2010-01-12 10:15:02 10.0.0.1 GET /index.aspx - 80 - 1.2.3.4 Mozilla/5.0+(Windows;+Firefox/3.5) - - 200 0 0 5120 310 156
2010-01-12 10:15:09 10.0.0.1 GET /robots.txt - 80 - 5.6.7.8 Googlebot/2.1 - - 404 0 2 1630 220 15
2010-01-12 11:01:44 10.0.0.1 GET /img/logo.gif - 80 - 5.6.7.8 Googlebot/2.1 - - 200 0 0 900 200 0
"""

LOG_14 = (
    "#Fields: date time s-ip cs-method cs-uri-stem cs-uri-query s-port cs-username c-ip cs(User-Agent) "
    "sc-status sc-substatus sc-win32-status time-taken\n"
    "2009-11-02\t08:00:00\t10.0.0.1\tGET\t/\t-\t80\t-\t9.9.9.9\tMozilla/4.0+(MSIE+8.0)\t304\t0\t0\t31\n"
)


def _write(tmp_path: Path, name: str, text: str) -> Path:
    p = tmp_path / name
    p.write_text(text)
    return p


def test_read_18_field_space_separated(tmp_path):
    df = read_log(_write(tmp_path, "a.log", LOG_18))
    assert list(df.columns) == COLUMNS_18
    assert len(df) == 3  # comment lines skipped


def test_read_14_field_tab_separated_gets_padded(tmp_path):
    df = read_log(_write(tmp_path, "b.log", LOG_14))
    assert list(df.columns) == COLUMNS_18
    assert df.loc[0, "c_ip"] == "9.9.9.9"
    assert pd.isna(df.loc[0, "sc_bytes"])


def test_clean_types_and_dash_nulls(tmp_path):
    df = clean(read_log(_write(tmp_path, "a.log", LOG_18)))
    assert df.loc[0, "date"] == "2010-01-12" and df.loc[0, "time"] == "10:15:02"
    assert df["sc_status"].dtype == "Int64" and df.loc[0, "sc_status"] == 200
    assert pd.isna(df.loc[0, "cs_uri_query"])


def test_crawler_flag_applies_to_all_requests_from_that_ip(tmp_path):
    df = flag_crawlers(clean(read_log(_write(tmp_path, "a.log", LOG_18))))
    assert df.groupby("c_ip")["is_crawler"].all().to_dict() == {"1.2.3.4": False, "5.6.7.8": True}


def test_geolocation_looks_up_each_ip_once(tmp_path):
    calls = []

    def fake(ip):
        calls.append(ip)
        return {"postal_code": "", "geo_city": "X", "geo_state": "", "geo_country": "GB"}

    df = add_geolocation(clean(read_log(_write(tmp_path, "a.log", LOG_18))), lookup=fake)
    assert sorted(calls) == ["1.2.3.4", "5.6.7.8"]
    assert (df["geo_country"] == "GB").all() and len(df) == 3
