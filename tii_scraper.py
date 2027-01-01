"""
Toronto Infrastructure Intelligence (TII) — Data Scraper v2.10
==============================================================
Fixes vs v1.3:
  1. IESO XML: replaced BeautifulSoup(html.parser) with xml.etree.ElementTree
     (built-in, no external deps, handles XML namespaces correctly)
  2. StatsCan all-items CPI: fixed vector — v41690973 is the confirmed correct
     vector for Canada all-items CPI (not v41693202 which returned FAILED)
  3. StatsCan gas storage: added multi-vector fallback; original v65201762 was
     returning 0.0 — now tries several known Ontario storage vectors
  4. Watermain breaks: removed datastore_active filter — dataset uses file
     download not CKAN datastore; now gets download URL from any resource
  5. TTC ridership: broadened resource format filter; XLSX resources may be
     tagged as "XLSX", "xlsx", or just have .xlsx in URL
  6. data.ontario.ca ER: added direct package ID fallback list since search
     wasn't matching the dataset
  7. OSB insolvency: added graceful handling when openpyxl not installed,
     with clear install instruction

INSTALL
-------
    pip install requests beautifulsoup4 openpyxl
    (lxml optional — not required, xml.etree.ElementTree handles IESO XML now)
"""

import argparse
import os
import csv
import io
import json
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from datetime import datetime, date, timedelta
from pathlib import Path

import requests
from bs4 import BeautifulSoup
import time
import tii_alerts
import tii_checks
import tii_hourly

# Suppress XMLParsedAsHTMLWarning if BeautifulSoup is used on XML
try:
    from bs4 import XMLParsedAsHTMLWarning
    import warnings
    warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)
except ImportError:
    pass


# Cache for per-generator detail — populated by fetch_ieso_generation_mix,
# written to ieso_generators_YYYYMMDD.json by run_all_scrapers.
_IESO_GENERATOR_CACHE: dict = {}

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "TII-Scraper/1.4 Toronto Infrastructure Intelligence",
    "Accept": "application/json, text/html, text/csv, application/xml, */*",
    "Content-Type": "application/json",
})
TIMEOUT = 25


def _ok(indicator, value, unit, source, url, data_date, notes=""):
    return {"indicator": indicator, "value": value, "unit": unit, "source": source,
            "url": url, "retrieved_at": datetime.utcnow().isoformat() + "Z",
            "data_date": str(data_date), "status": "ok", "notes": notes}

def _err(indicator, source, url, error_msg):
    return {"indicator": indicator, "value": None, "unit": None, "source": source,
            "url": url, "retrieved_at": datetime.utcnow().isoformat() + "Z",
            "data_date": None, "status": "error", "notes": f"ERROR: {error_msg}"}

def _manual(indicator, source, notes, sector=None):
    r = {"indicator": indicator, "value": None, "unit": None, "source": source,
         "url": None, "retrieved_at": datetime.utcnow().isoformat() + "Z",
         "data_date": None, "status": "manual", "notes": notes}
    if sector:
        r["sector"] = sector
    return r


# ── Threshold rules ────────────────────────────────────────────────────────
# Each rule: (indicator_substring, warn_condition_fn, alert_condition_fn, warn_note, alert_note)
# Conditions receive the numeric value. Non-numeric values skip threshold checks.
# Status escalates: ok → warn → alert. Manual/error status never downgraded.
THRESHOLDS = [
    # Energy
    ("Brent Crude Price",
        lambda v: v > 95,   lambda v: v > 115,
        "Elevated — above $95/bbl (geopolitical floor, Iran conflict)",
        "Crisis level — above $115/bbl (sustained supply disruption risk)"),
    ("Gas Output (MW)",
        # Judged on the day's highest hour (see "judge_on"). Ontario has about 10,500 MW of gas plants.
        # Watch only: busy gas plants are not an emergency. Red comes from "Grid Operator Notices".
        lambda v: v > 7500, lambda v: False,
        "Gas plants ran above 7,500 MW, about 70% of what they can make", ""),
    ("Grid Operator Notices",       # 0 none, 1 early warning or just ended, 2 emergency in force
        lambda v: v >= 1, lambda v: v >= 2,
        "The grid operator has warned of tight supply or risky conditions, or has just ended an emergency",
        "The grid operator has declared an emergency"),
    ("Peak Demand Index",
        lambda v: v > 85,   lambda v: v > 95,
        "Demand elevated — above 85% of 2026 peak",
        "Demand critical — above 95% of 2026 peak"),
    # Water / Shelter
    ("Shelter Occupancy",
        lambda v: v > 4500, lambda v: v > 4700,
        "Shelter system above 94% of capacity",
        "Shelter system at or above 98% — crisis threshold"),
    ("Watermain Break Rate",
        lambda v: v > 15,   lambda v: v > 25,
        "Elevated break rate — above seasonal average",
        "Critical break rate — infrastructure stress"),
    # Housing market
    ("TRREB Sales-to-New-Listings Ratio",
        lambda v: v > 60,  lambda v: v > 70,
        "Seller's market — SNR above 60%, price pressure building",
        "Strong seller's market — SNR above 70%, significant affordability stress"),
    # Labour market
    ("Toronto Unemployment Rate",
        lambda v: v > 8.0,  lambda v: v > 10.0,
        "Unemployment elevated — above 8% (high vs pre-tariff baseline)",
        "Unemployment at recession level — above 10%"),
    # TTC Subway — direct status (0=normal, 1=partial, 2=major)
    # Note: fetch_ttc_service_status sets status directly on severity detection.
    # The threshold here acts as a numeric safety net for the status value.
    ("TTC Subway Service Status",
        lambda v: v >= 1,  lambda v: v >= 2,
        "Partial TTC subway disruption — segment delay or shuttle operation",
        "Major TTC subway disruption — full or multi-segment suspension (~1.7M weekly riders)"),
    ("TTC Active Service Alerts",
        lambda v: v >= 1,  lambda v: v >= 3,
        "Active TTC service alert(s) — check ttc.ca/service-advisories",
        "Multiple active TTC alerts — significant service disruption likely"),
    # Pearson weather impact (METAR-based, automated)
    # Pearson Airport Operations (NOTAM manual card) never hits thresholds
    ("Pearson Weather Impact",
        lambda v: v >= 1,  lambda v: v >= 2,
        "MVFR or worse at Pearson — weather impacting operations",
        "IFR/LIFR at Pearson — significant weather impact, possible delays"),
    # Pipeline utilization
    ("TCPL Parkway Receipts (GTA supply)",
        lambda v: v > 85,  lambda v: v > 95,
        "Parkway pipeline near capacity — GTA supply stress risk",
        "Parkway pipeline at capacity — GTA supply emergency risk"),
    ("TCPL Northern Ontario Line",
        lambda v: v > 85,  lambda v: v > 95,
        "Northern Ontario Line near capacity — upstream supply stress",
        "Northern Ontario Line at capacity — upstream supply emergency"),
    # Enbridge Dawn system status (0=normal, 1=interruptible, 2=firm)
    ("Enbridge Dawn System Status",
        lambda v: v >= 1,  lambda v: v >= 2,
        "Interruptible gas services potentially impacted — Dawn system constraint",
        "Firm gas services impacted — Dawn system under active constraint"),
    # Dawn storage level (PJ) — unit changed from Bcf to PJ 2026-04-11.
    # Working capacity: 314.8 PJ (Dawn 186.9 + Tecumseh 128.3 PJ).
    # Seasonal thresholds applied in fetch_dawn_storage_level(); this threshold
    # acts as a safety net for the worst-case withdrawal season scenario only.
    # Plausibility guard: 5 < v < 400 PJ. Ignore values outside this range.
    ("Dawn Hub Gas Storage",
        lambda v: 5 < v < 142, lambda v: 5 < v < 94,
        "Storage below 142 PJ (45% capacity) — reduced winter buffer",
        "Storage critically low — below 94 PJ (30% capacity), supply stress risk for Ontario"),
    # Financial
    ("CAD/USD Exchange Rate",
        lambda v: v > 1.40, lambda v: v > 1.50,
        "CAD weakening — above 1.40 (import cost pressure)",
        "CAD under severe stress — above 1.50"),
    ("Fuel Price — Toronto",
        lambda v: v > 150,  lambda v: v > 185,
        "Fuel price elevated — above 150¢/L",
        "Fuel price critical — above 185¢/L"),
    ("Monthly Bankruptcy Filings",
        lambda v: v > 5000, lambda v: v > 7000,
        "Insolvency filings elevated — above 5,000/month (Ontario)",
        "Insolvency filings critical — above 7,000/month"),
    # Health
    ("Ontario ICU Occupancy",
        lambda v: v > 85,   lambda v: v > 95,
        "ICU occupancy elevated — above 85%",
        "ICU occupancy critical — above 95%"),
    # Environment
    ("Air Quality (AQHI)",
        lambda v: v >= 4,   lambda v: v >= 7,
        "Moderate risk — AQHI 4-6",
        "High risk — AQHI 7+"),
    # Boil water advisory — any active advisory is an immediate alert
    ("Boil Water Advisories",
        lambda v: v >= 1,  lambda v: v >= 1,
        "Active boil water advisory — public health signal",
        "Active boil water advisory — significant public health event"),
    # Water outages
    ("Active Water Outages",
        # The City repairs about 700 watermain breaks a year, or two on an average day, and more
        # in winter. One or two at once is normal. fetch_active_water_outages() also marks
        # Watch when 500 or more properties are without water, whatever the count.
        lambda v: v >= 5,  lambda v: v >= 10,
        "Five or more places without water at once",
        "Ten or more places without water at once"),
    # Food
    ("Grocery Prices, Yearly Change",
        lambda v: v > 4,  lambda v: v > 7,
        "Grocery prices up more than 4% in a year",
        "Grocery prices up more than 7% in a year"),
    ("All Prices, Yearly Change",
        lambda v: v > 3,  lambda v: v > 5,
        "Prices up more than 3% in a year, above the Bank of Canada's target range",
        "Prices up more than 5% in a year"),
]

def apply_thresholds(result):
    """
    Evaluate threshold rules against a result dict.
    Upgrades status from 'ok' to 'warn' or 'alert' as appropriate.
    Never downgrades manual/error status.
    Returns the result dict (mutated in place).
    """
    if result.get("status") not in ("ok", "warn"):
        return result
    value = result.get("value")
    if value is None:
        return result
    try:
        v = float(result.get("judge_on") or value)
    except (TypeError, ValueError):
        return result

    indicator = result.get("indicator", "")
    for (substr, warn_fn, alert_fn, warn_note, alert_note) in THRESHOLDS:
        if substr.lower() not in indicator.lower():
            continue
        try:
            if alert_fn(v) and alert_note:
                result["status"] = "alert"
                result["threshold_note"] = alert_note
            elif warn_fn(v) and warn_note:
                if result["status"] != "alert":
                    result["status"] = "warn"
                    result["threshold_note"] = warn_note
        except Exception:
            pass
        break  # first matching rule wins

    return result




# ══════════════════════════════════════════════════════════════════════════════
# TORONTO OPEN DATA (CKAN) HELPERS
# ══════════════════════════════════════════════════════════════════════════════

TORONTO_CKAN_BASE = "https://ckan0.cf.opendata.inter.prod-toronto.ca"

def _ckan_package(package_id):
    """Fetch a Toronto Open Data CKAN package metadata dict, or None on failure."""
    url = f"{TORONTO_CKAN_BASE}/api/3/action/package_show"
    try:
        r = SESSION.get(url, params={"id": package_id}, timeout=TIMEOUT)
        r.raise_for_status()
        result = r.json()
        if result.get("success"):
            return result["result"]
    except Exception:
        pass
    return None

def _ckan_datastore(resource_id, limit=100, sort=""):
    """Fetch records from a Toronto Open Data CKAN datastore resource."""
    url = f"{TORONTO_CKAN_BASE}/api/3/action/datastore_search"
    params = {"resource_id": resource_id, "limit": limit}
    if sort:
        params["sort"] = sort
    try:
        r = SESSION.get(url, params=params, timeout=TIMEOUT)
        r.raise_for_status()
        result = r.json()
        if result.get("success"):
            return result["result"].get("records", [])
    except Exception:
        pass
    return []


# ══════════════════════════════════════════════════════════════════════════════
# SECTOR: ENERGY
# ══════════════════════════════════════════════════════════════════════════════

def fetch_ieso_generation_mix(now=None):
    """
    Power by source, from the IESO's file for the year.

    Each new year's file appears a day or two late, and GitHub's clock (UTC) reaches the new year
    five hours before Ontario does. On December 31, 2026 the scraper asked for a 2027 file that did
    not exist, and every generation reading vanished. Early in January last year's file is the backup.
    """
    now = now or datetime.utcnow() - timedelta(hours=5)         # IESO runs on Eastern Standard Time
    first = None
    for year in ([now.year, now.year - 1] if now.timetuple().tm_yday < 12 else [now.year]):
        out = _generation_mix(year)
        if out[0]["status"] != "error":
            return out
        first = first or out
    return first


def _generation_mix(year):
    """
    IESO GenOutputbyFuelHourly — annual XML.

    v1.7: Confirmed schema from live document inspection:
      Document > DocBody > DailyData > Day
                                     > HourlyData > Hour
                                                  > FuelTotal > Fuel        (= "NUCLEAR" etc.)
                                                              > EnergyValue  (MWh as float)

    This file is fuel-aggregated by hour — no individual generator names.
    Per-generator detail lives in PUB_GenOutputCapability (separate endpoint).

    _IESO_GENERATOR_CACHE is populated with fuel-level records here;
    true per-generator breakdown can be added from GenOutputCapability later.
    """
    url = f"https://reports-public.ieso.ca/public/GenOutputbyFuelHourly/PUB_GenOutputbyFuelHourly_{year}.xml"

    try:
        r = SESSION.get(url, timeout=30)
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err("IESO Generation Mix", "IESO GenOutputbyFuelHourly", url, str(e))]

    try:
        root = ET.fromstring(r.content)
    except ET.ParseError as e:
        return [_err("IESO Generation Mix", "IESO GenOutputbyFuelHourly", url,
                     f"XML parse error: {e}")]

    ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""

    # Walk DailyData blocks — take the last one (most recent day)
    daily_blocks = root.findall(f".//{ns}DailyData") or root.findall(".//DailyData")
    if not daily_blocks:
        tags = sorted({el.tag.split("}")[-1] for el in root.iter()})
        return [_err("IESO Generation Mix", "IESO GenOutputbyFuelHourly", url,
                     f"No DailyData elements. Root: {root.tag}. Tags: {tags}")]

    # Annual file has DailyData for every day of the year including future placeholders.
    # Must search backwards through DailyData blocks to find the last one with real data.
    fuel_totals = {}
    latest_hour = None
    day_str = ""

    for last_day in reversed(daily_blocks):
        d_el = last_day.find(f"{ns}Day")
        if d_el is None:   # not "or": an element with no children is falsy
            d_el = last_day.find("Day")
        candidate_day = (d_el.text or "").strip() if d_el is not None else ""

        hourly_blocks = (last_day.findall(f".//{ns}HourlyData") or
                         last_day.findall(".//HourlyData"))

        gas_hours = {}   # every hour of this day, to find the highest

        # Search backwards through hours in this day for populated data.
        # Use local-name matching to bypass namespace prefix issues entirely.
        for hourly in reversed(hourly_blocks):
            # Index all direct and grandchild elements by local tag name
            by_tag = {}
            for child in hourly:
                local = child.tag.split("}")[-1]
                by_tag.setdefault(local, []).append(child)

            h_list = by_tag.get("Hour", [])
            if not h_list or not h_list[0].text:
                continue
            try:
                hour_num = int(h_list[0].text.strip())
            except ValueError:
                continue

            candidate = {}
            for ft in by_tag.get("FuelTotal", []):
                # Index FuelTotal children by local name
                ft_kids = {c.tag.split("}")[-1]: c for c in ft}
                fuel_el = ft_kids.get("Fuel")
                ev_el   = ft_kids.get("EnergyValue")
                if fuel_el is None or ev_el is None:
                    continue
                # EnergyValue > Output holds the MW number
                ev_kids = {c.tag.split("}")[-1]: c for c in ev_el}
                out_el  = ev_kids.get("Output")
                if out_el is None:
                    continue
                fuel     = (fuel_el.text or "").strip().upper()
                val_text = (out_el.text  or "").strip()
                if not fuel or not val_text:
                    continue
                try:
                    candidate[fuel] = float(val_text)
                except ValueError:
                    continue

            if candidate:
                if "GAS" in candidate:
                    gas_hours[hour_num] = candidate["GAS"]
                if not fuel_totals:  # the latest hour; keep going only for the gas peak
                    fuel_totals = candidate
                    latest_hour = hour_num
                    day_str     = candidate_day

        if fuel_totals:
            break  # found populated day — stop searching

    if not fuel_totals:
        tags = sorted({el.tag.split("}")[-1] for el in root.iter()})
        return [_err("IESO Generation Mix", "IESO GenOutputbyFuelHourly", url,
                     f"No data in {len(daily_blocks)} DailyData blocks. "
                     f"Tags in document: {tags}")]

    # Populate cache (fuel-level, not generator-level — upgrade later with GenOutputCapability)
    _IESO_GENERATOR_CACHE.clear()
    _IESO_GENERATOR_CACHE.update({
        "retrieved_at":    datetime.utcnow().isoformat() + "Z",
        "data_date":       day_str or str(date.today()),
        "hour":            latest_hour,
        "source_url":      url,
        "note":            "Fuel-aggregated totals. Per-generator detail available from "
                           "PUB_GenOutputCapability (not yet implemented).",
        "fuel_totals_mw":  {k: round(v, 1) for k, v in fuel_totals.items()},
        "generators":      [
            {"name": fuel, "fuel": fuel,
             "output_mw": round(mw, 1), "capacity_mw": None,
             "hour": latest_hour, "data_date": day_str or str(date.today())}
            for fuel, mw in sorted(fuel_totals.items(),
                                   key=lambda x: x[1], reverse=True)
        ],
    })

    total_mw = sum(fuel_totals.values())
    # data_date: store ISO date only; hour goes in notes so fmtDate renders cleanly
    data_date = day_str if day_str else str(date.today())
    hour_note = f"Hour ending {latest_hour:02d}:00 EST on {data_date}."
    fuel_summary = ", ".join(f"{k}: {round(v)}MW" for k, v in
                             sorted(fuel_totals.items(), key=lambda x: x[1], reverse=True))
    results = [_ok("Total Generation (MW)", round(total_mw, 1), "MW",
                   "IESO GenOutputbyFuelHourly", url, data_date,
                   f"Tier 3 — Local real-time delivery. {hour_note} "
                   f"Mix: {fuel_summary}. "
                   f"Chain terminus: Brent/NGAS (Tier 1) → TCPL utilization (Tier 2) → "
                   f"IESO dispatch / pump price (Tier 3).")]
    GAS_NOTE = (
        "Tier 3 — Local real-time delivery. Gas peakers are marginal-cost units dispatched "
        "when baseload (nuclear/hydro) is insufficient. Watch above 7,500 MW "
        "in the day's highest hour. Elevated gas dispatch correlates with "
        "higher wholesale electricity prices and increased exposure to Tier 1/2 commodity risk."
    )
    for key, (name, unit) in {
        "NUCLEAR": ("Nuclear Output (MW)", "MW"),
        "HYDRO":   ("Hydro Output (MW)",   "MW"),
        "GAS":     ("Gas Output (MW)",     "MW"),
        "WIND":    ("Wind Output (MW)",    "MW"),
        "SOLAR":   ("Solar Output (MW)",   "MW"),
        "BIOFUEL": ("Biofuel Output (MW)", "MW"),
    }.items():
        notes = (GAS_NOTE + f" {hour_note}") if key == "GAS" else hour_note
        item = _ok(name, round(fuel_totals.get(key, 0), 1), unit,
                   "IESO GenOutputbyFuelHourly", url, data_date, notes)
        if key == "GAS" and gas_hours:
            top = max(gas_hours, key=gas_hours.get)
            item["judge_on"], item["judge_hour"] = round(gas_hours[top], 1), top
            item["notes"] += f" Highest hour: {gas_hours[top]:,.0f} MW, hour ending {top:02d}:00 EST."
        results.append(item)
    return results


IESO_NOTICES = "https://www.ieso.ca/Sector-Participants/RSS-Feeds/-/media/Files/IESO/Rss/Archive"
IESO_NOTICES_PAGE = "https://www.ieso.ca/sector-participants/rss-feeds/advisory-notices-archive"


def _notice_kind(title, comment):
    """Sort one IESO notice: 'over', 2 emergency, 1 early warning, 0 not about an emergency."""
    t, both = title.lower(), f"{title} {comment}".lower()
    if re.search(r"\b(test|drill|exercise)\b", t):
        return 0
    if "no longer in" in both and "emergency" in both:
        return "over"
    level = re.search(r"energy emergency(?: alert)?(?:,)?(?: level)?[ -]*(\d)", both)
    if level:                       # Level 1's own text says "potential for ... an emergency operating state"
        return 2 if int(level.group(1)) >= 2 else 1
    if re.search(r"emergency operating state|load shed|rotat\w+ (?:outage|blackout)|public appeal", t):
        return 2
    if "emergency" in t or "conservative oper" in t:
        return 1
    return 0


def fetch_ieso_notices(now=None):
    """
    Emergency notices from Ontario's grid operator (added 2026-12-31).

    The 90-day archive feed is read, not the "Critical" feed, because that one is empty once a
    notice ends. The board checks every six hours and the emergency of November 2, 2026 lasted
    about two, so an emergency that ended in the past 24 hours still shows, as Watch.
    IESO times are Eastern Standard Time all year.
    """
    NAME, SOURCE = "Grid Operator Notices", "IESO Advisory Notices"
    now = now or datetime.utcnow() - timedelta(hours=5)

    def when(text):
        m = re.search(r"(\d{1,2} \w{3} \d{4} \d{1,2}:\d{2})", text or "")
        return datetime.strptime(m.group(1), "%d %b %Y %H:%M") if m else None

    def say(t):                     # Toronto clock time
        from zoneinfo import ZoneInfo
        from datetime import timezone
        t = t.replace(tzinfo=timezone(timedelta(hours=-5))).astimezone(ZoneInfo("America/Toronto"))
        return f"{t:%b} {t.day}, {t.hour % 12 or 12}:{t:%M} {'a.m.' if t.hour < 12 else 'p.m.'}"

    try:
        r = SESSION.get(IESO_NOTICES, timeout=TIMEOUT, headers={"Accept": "application/rss+xml, application/xml, */*"})
        r.raise_for_status()
        root = ET.fromstring(r.content)
        newest = {}
        for it in root.iter("item"):
            f = {c.tag.split("}")[-1]: (c.text or "").strip() for c in it}
            key = f.get("message_id") or f.get("record_id")
            ver = int(f.get("version_id") or 0)
            if key and (key not in newest or ver > newest[key][0]):
                newest[key] = (ver, f)      # a later version replaces the earlier one
        if not newest:
            return [_err(NAME, SOURCE, IESO_NOTICES_PAGE, "The feed had no notices at all, so it cannot be trusted")]
        rows, overs, latest = [], [], None
        for _, f in newest.values():
            issued, start, end = (when(f.get(k)) for k in ("issue_date", "start_date", "end_date"))
            latest = max(filter(None, [latest, issued, when(f.get("update_date"))]), default=None)
            kind = _notice_kind(f.get("title", ""), f.get("comment") or f.get("description") or "")
            if kind == "over" and start:
                overs.append(start)
            elif kind and (start or issued):
                start = start or issued
                rows.append([kind, f.get("title", ""), start, end or start + timedelta(hours=24)])
        if latest is None or now - latest > timedelta(days=21):
            return [_err(NAME, SOURCE, IESO_NOTICES_PAGE, f"Newest notice is too old to trust: {latest}")]
    except (requests.RequestException, ET.ParseError, ValueError) as e:
        return [_err(NAME, SOURCE, IESO_NOTICES_PAGE, str(e))]

    for row in rows:                        # "no longer in an Emergency Operating State" ends it early
        if row[0] == 2:
            row[3] = min([row[3]] + [o for o in overs if o >= row[2]])
    rows.sort(key=lambda x: x[2])
    live = [x for x in rows if x[2] <= now < x[3]]
    red = [x for x in live if x[0] == 2]
    ended = [x for x in rows if x[0] == 2 and timedelta(0) <= now - x[3] <= timedelta(hours=24)]
    early = [x for x in live if x[0] == 1] + [x for x in rows if now < x[2] <= now + timedelta(hours=36)]
    past = [x for x in rows if x[0] == 2 and x[3] <= now]
    if red:
        value, text = 2, f"{red[-1][1]}, since {say(red[-1][2])}"
    elif early:
        value, text = 1, f"{early[-1][1]}, {say(early[-1][2])} to {say(early[-1][3])}"
    elif ended:
        value, text = 1, f"{ended[-1][1]} ended {say(ended[-1][3])}"
    else:
        value = 0
        text = (f"The last emergency was {past[-1][2]:%b} {past[-1][2].day}, for about "
                f"{max(1, round((past[-1][3] - past[-1][2]).total_seconds() / 3600))} hours" if past
                else "No emergency in the past 90 days")
        text = text.replace("about 1 hours", "about an hour")
    out = _ok(NAME, value, "", SOURCE, IESO_NOTICES_PAGE, now.date(),
              f"{len(newest)} notices read from the operator's 90-day feed. Newest issued or updated "
              f"{latest:%Y-%m-%d %H:%M} EST. Scale: 0=None in force, 1=Early warning, or an emergency that ended "
              "in the past 24 hours, 2=Emergency in force.")
    out["display"] = text
    return [out]


def fetch_ieso_ontario_demand():
    """
    Ontario demand from the IESO Realtime Totals report (5-minute intervals).

    Replaced 2026-12-26: the old Ontario-Demand-multiday file returned the same
    13,513.1 MW in every run from March to December 2026.
    IESO times are Eastern Standard Time all year.
    """
    PEAK_REF_MW = 25646     # July 14, 2026, hour ending 17:00 (IESO Peak Tracker). Update after each summer.
    SOURCE = "IESO Realtime Totals"
    url = "https://reports-public.ieso.ca/public/RealtimeTotals/PUB_RealtimeTotals.xml"

    def fail(msg):
        return [_err("Ontario Demand (MW)", SOURCE, url, msg),
                _err("Peak Demand Index", SOURCE, url, msg)]
    try:
        r = SESSION.get(url, timeout=TIMEOUT)
        r.raise_for_status()
        root = ET.fromstring(r.content)
    except (requests.RequestException, ET.ParseError) as e:
        return fail(str(e))

    def local(el):
        return el.tag.split("}")[-1]

    head, latest = {}, None
    for el in root.iter():
        if local(el) in ("DeliveryDate", "DeliveryHour"):
            head.setdefault(local(el), (el.text or "").strip())
        elif local(el) == "IntervalEnergy":
            interval, demand = None, None
            for child in el:
                if local(child) == "Interval":
                    interval = int(child.text)
                elif local(child) == "MQ":
                    kv = {local(c): (c.text or "").strip() for c in child}
                    if kv.get("MarketQuantity", "").upper() == "ONTARIO DEMAND" and kv.get("EnergyMW"):
                        demand = float(kv["EnergyMW"])
            if interval and demand and (latest is None or interval > latest[0]):
                latest = (interval, demand)
    if latest is None or len(head) < 2:
        return fail("ONTARIO DEMAND not found in report")

    interval, demand = latest
    as_of = (datetime.fromisoformat(head["DeliveryDate"][:10])
             + timedelta(hours=int(head["DeliveryHour"]) - 1, minutes=5 * interval))
    age_h = (datetime.utcnow() - timedelta(hours=5) - as_of).total_seconds() / 3600
    if age_h > 3:
        return fail(f"Report is {age_h:.0f} hours old (as of {as_of} EST)")
    if not 8000 < demand < 30000:
        return fail(f"Implausible demand value: {demand}")

    note = f"Five minutes ending {as_of:%Y-%m-%d %H:%M} EST."
    out = [_ok("Ontario Demand (MW)", round(demand, 1), "MW", SOURCE, url, as_of.date(), note),
           _ok("Peak Demand Index", round(demand / PEAK_REF_MW * 100, 1), "% of 2026 peak",
               SOURCE, url, as_of.date(), f"{demand} MW ÷ {PEAK_REF_MW} MW × 100. {note}")]
    for item in out:
        item["as_of"] = as_of.isoformat() + "-05:00"
    return out


def fetch_brent_crude():
    """
    Brent crude spot price.

    TIER POSITION: Tier 1 - Global commodity layer.
    Brent is the first link in the Ontario energy supply chain:
      Tier 1 -> Brent crude (global commodity benchmark, set by ICE/OPEC dynamics)
      Tier 2 -> TCPL pipeline utilization (continental delivery infrastructure)
      Tier 3 -> Toronto pump price / IESO gas peaker dispatch (local real-time delivery)

    Sources tried in order:
      1. Yahoo Finance (BZ=F) - ICE Brent front-month futures, near-real-time.
         No API key. ~15 min delay. Works from GitHub Actions.
         Critical during fast-moving geopolitical events.
      2. datasets/oil-prices (GitHub raw) - EIA Brent spot, mirrored daily.
         1-3 day lag. Always reachable from Actions.
      3. FRED DCOILBRENTEU - EIA spot via St. Louis Fed. 1-2 day lag.
      4. Stooq cb.f - ICE Brent futures. No API key, non-US jurisdiction.
    """
    NOTES_TEMPLATE = (
        "Tier 1 - Global commodity. ICE Brent crude: global benchmark for ~2/3 of world oil trade. "
        "Ontario supply chain: Brent (Tier 1) -> TCPL pipeline utilization (Tier 2) -> "
        "Toronto pump price / IESO gas dispatch (Tier 3). "
        "CAD/USD amplifies or dampens pass-through to Ontario consumers. "
        "Warn >$80/bbl (refinery margin pressure), Alert >$100/bbl (Hormuz disruption threshold). "
        "Source: {source}."
    )

    errors = []

    # Source 1: Yahoo Finance BZ=F (ICE Brent front-month futures, ~15 min delay)
    # Returns JSON with regularMarketPrice field. No API key required.
    # This is the most current source -- critical during geopolitical events.
    yahoo_url = ("https://query1.finance.yahoo.com/v8/finance/chart/BZ=F"
                 "?interval=1d&range=5d")
    try:
        r = SESSION.get(yahoo_url,
                        headers={"User-Agent": "Mozilla/5.0",
                                 "Accept": "application/json"},
                        timeout=TIMEOUT)
        r.raise_for_status()
        data = r.json()
        meta = data["chart"]["result"][0]["meta"]
        price = round(float(meta["regularMarketPrice"]), 2)
        # Use regularMarketTime (Unix timestamp) for the data date
        import time as _time
        ts = meta.get("regularMarketTime", 0)
        if ts:
            from datetime import datetime as _dt, timezone as _tz
            date_str = _dt.fromtimestamp(ts, tz=_tz.utc).strftime("%Y-%m-%d")
        else:
            date_str = str(date.today())
        return [_ok("Brent Crude Price", price, "USD/bbl",
                    "Yahoo Finance - ICE Brent futures (BZ=F)", yahoo_url,
                    date_str,
                    f"Futures price (~15 min delay). " +
                    NOTES_TEMPLATE.format(
                        source="Yahoo Finance ICE Brent front-month futures (BZ=F), "
                               "near-real-time"))]
    except Exception as e:
        errors.append(f"Yahoo BZ=F: {e}")

    # Source 2: datasets/oil-prices GitHub raw CSV (EIA spot, 1-3 day lag)
    datahub_url = ("https://raw.githubusercontent.com/datasets/oil-prices"
                   "/main/data/brent-daily.csv")
    try:
        r = SESSION.get(datahub_url, headers={"User-Agent": "Mozilla/5.0"},
                        timeout=TIMEOUT)
        r.raise_for_status()
        lines = r.text.strip().splitlines()
        for row in reversed(lines[1:]):
            parts = row.split(",")
            if len(parts) >= 2 and parts[1].strip() not in ("", ".", "N/D"):
                date_str = parts[0].strip()
                price = round(float(parts[1].strip()), 2)
                try:
                    from datetime import date as _date
                    lag_days = (_date.today() - _date.fromisoformat(date_str)).days
                    lag_note = (f"EIA spot price. Data date: {date_str} "
                                f"({lag_days}d ago -- normal 1-4 day EIA publication lag)."
                                if lag_days <= 4 else
                                f"EIA spot price. Data date: {date_str} "
                                f"({lag_days}d ago -- may be stale).")
                except Exception:
                    lag_note = f"EIA spot price. Data date: {date_str}."
                return [_ok("Brent Crude Price", price, "USD/bbl",
                            "EIA via datasets/oil-prices (GitHub)", datahub_url,
                            date_str,
                            lag_note + " " + NOTES_TEMPLATE.format(
                                source="EIA Brent spot price mirrored daily at "
                                       "datasets/oil-prices on GitHub"))]
        errors.append("datahub: all rows missing or null")
    except Exception as e:
        errors.append(f"datahub: {e}")

    # Source 3: FRED DCOILBRENTEU
    fred_url = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=DCOILBRENTEU"
    try:
        r = SESSION.get(fred_url, headers={"User-Agent": "Mozilla/5.0"},
                        timeout=TIMEOUT)
        r.raise_for_status()
        lines = r.text.strip().splitlines()
        for row in reversed(lines[1:]):
            parts = row.split(",")
            if len(parts) == 2 and parts[1].strip() not in ("", ".", "N/D"):
                date_str = parts[0].strip()
                price = round(float(parts[1].strip()), 2)
                return [_ok("Brent Crude Price", price, "USD/bbl",
                            "FRED - DCOILBRENTEU (St. Louis Fed)", fred_url,
                            date_str,
                            NOTES_TEMPLATE.format(
                                source="FRED DCOILBRENTEU - St. Louis Federal Reserve "
                                       "daily Brent spot price"))]
        errors.append("FRED: all rows missing or null")
    except Exception as e:
        errors.append(f"FRED: {e}")

    # Source 4: Stooq cb.f
    stooq_url = "https://stooq.com/q/d/l/?s=cb.f&i=d&l=5"
    try:
        r = SESSION.get(stooq_url, headers={"User-Agent": "Mozilla/5.0"},
                        timeout=TIMEOUT)
        r.raise_for_status()
        lines = r.text.strip().splitlines()
        for row in reversed(lines[1:]):
            parts = row.split(",")
            if len(parts) >= 5 and parts[4].strip() not in ("", "null", "N/D"):
                date_str = parts[0].strip()
                price = round(float(parts[4].strip()), 2)
                return [_ok("Brent Crude Price", price, "USD/bbl",
                            "Stooq.com - ICE Brent (cb.f)", stooq_url,
                            date_str,
                            NOTES_TEMPLATE.format(
                                source="Stooq.com ICE Brent futures (cb.f)"))]
        errors.append("Stooq cb.f: all rows null/N/D")
    except Exception as e:
        errors.append(f"Stooq cb.f: {e}")

    return [_err("Brent Crude Price", "Yahoo/EIA/FRED/Stooq", yahoo_url,
                 " | ".join(errors))]


def fetch_toronto_shelter():
    """Toronto Open Data — Daily Shelter. Unchanged — was working."""
    pkg = _ckan_package("daily-shelter-overnight-service-occupancy-capacity")
    if not pkg:
        return [_err("Shelter System Capacity", "Toronto Open Data",
                     TORONTO_CKAN_BASE, "Package not found")]

    resource_id = next((r["id"] for r in pkg.get("resources", [])
                        if r.get("datastore_active")), None)
    if not resource_id:
        return [_err("Shelter System Capacity", "Toronto Open Data",
                     TORONTO_CKAN_BASE, "No active datastore resource")]

    records = _ckan_datastore(resource_id, 3000, "OCCUPANCY_DATE desc")
    if not records:
        return [_err("Shelter System Capacity", "Toronto Open Data",
                     TORONTO_CKAN_BASE, "Datastore empty or failed")]

    most_recent_date = records[0].get("OCCUPANCY_DATE", "")
    if not most_recent_date:
        return [_err("Shelter System Capacity", "Toronto Open Data",
                     TORONTO_CKAN_BASE, "OCCUPANCY_DATE field not found")]

    day_recs = [rec for rec in records if rec.get("OCCUPANCY_DATE") == most_recent_date]
    total_occ = total_cap = 0
    for rec in day_recs:
        for k in ["OCCUPANCY", "OCCUPIED_BEDS", "occupied_beds"]:
            if k in rec:
                try: total_occ += float(rec[k] or 0); break
                except (ValueError, TypeError): pass
        for k in ["CAPACITY_ACTUAL", "CAPACITY_ACTUAL_BED", "capacity_actual_bed"]:
            if k in rec:
                try: total_cap += float(rec[k] or 0); break
                except (ValueError, TypeError): pass

    occ_rate = round(total_occ / total_cap * 100, 1) if total_cap > 0 else None
    api_url = f"{TORONTO_CKAN_BASE}/api/3/action/datastore_search?resource_id={resource_id}"
    return [
        _ok("Shelter System Capacity", int(total_cap), "beds/spaces",
            "Toronto Open Data — Daily Shelter", api_url, most_recent_date,
            f"{len(day_recs)} programs at 4am snapshot"),
        _ok("Shelter Occupancy", int(total_occ), "occupied",
            "Toronto Open Data — Daily Shelter", api_url, most_recent_date,
            f"Occupancy rate: {occ_rate}%. Threshold: 95% = Warning"),
    ]


# ══════════════════════════════════════════════════════════════════════════════
# SECTOR: HEALTH
# ══════════════════════════════════════════════════════════════════════════════

def metres_apart(features):
    """Straight-line distance in metres between two outages, or None if the feed gives no usable position."""
    from math import radians, sin, cos, asin, sqrt

    def middle(feat):
        pts = []

        def walk(c):
            if isinstance(c, (list, tuple)):
                if len(c) >= 2 and all(isinstance(x, (int, float)) for x in c[:2]):
                    pts.append(c[:2])
                else:
                    for x in c:
                        walk(x)
        walk((feat.get("geometry") or {}).get("coordinates"))
        if not pts:
            return None
        lon, lat = (sum(p[k] for p in pts) / len(pts) for k in (0, 1))
        return (lon, lat) if -79.7 < lon < -79.0 and 43.5 < lat < 43.9 else None

    a, b = middle(features[0]), middle(features[1])
    if not a or not b:
        return None
    x = sin(radians(b[1] - a[1]) / 2) ** 2 + cos(radians(a[1])) * cos(radians(b[1])) * sin(radians(b[0] - a[0]) / 2) ** 2
    return round(2 * 6371000 * asin(sqrt(x)))


def fetch_active_water_outages():
    """
    Toronto Water — active water outages.
    Source: City of Toronto ArcGIS REST API (COT_Geospatial_Water_Outage_View)
    This is the live data feed behind toronto.ca/no-water-map.
    Updated in real time as breaks are reported and restored.

    Field mapping (confirmed from live schema inspection Mar 2026):
      WaterOutageEdit7b_ReasonForShut — coded value: 1=Emergency Repair, 2=Planned Work
      WaterOutageEdit7b_DateandTimeof — outage start (epoch ms)
      WaterOutageEdit7b_Bypass        — 1=test/bypass record (excluded)
      Est_Num_Properties_Affected     — estimated properties without water
      EstRestorationDateTime          — estimated restoration (epoch ms)

    Query: service not yet restored (DateandTimeServiceRestored IS NULL)
    and not a bypass/test record (WaterOutageEdit7b_Bypass <> 1)
    """
    BASE = ("https://services3.arcgis.com/b9WvedVPoizGfvfD/arcgis/rest/services"
            "/COT_Geospatial_Water_Outage_View/FeatureServer/0/query")
    params = {
        "where": "DateandTimeServiceRestored IS NULL AND WaterOutageEdit7b_Bypass <> 1",
        "outFields": "*",
        "f": "geojson",
        "returnGeometry": "true",
        "outSR": "4326",
    }
    url = BASE + "?" + "&".join(f"{k}={v}" for k, v in params.items())

    # Coded values for WaterOutageEdit7b_ReasonForShut
    REASON_CODES = {1: "Emergency Repair", 2: "Planned Work"}

    try:
        r = SESSION.get(BASE, params=params, timeout=TIMEOUT)
        r.raise_for_status()
        data = r.json()
    except (requests.RequestException, json.JSONDecodeError) as e:
        return [_err("Active Water Outages", "Toronto Water ArcGIS API", url, str(e))]

    features = data.get("features", [])
    if not features and "error" in data:
        return [_err("Active Water Outages", "Toronto Water ArcGIS API", url,
                     f"API error: {data['error']}")]

    # The City does not always close finished repairs. In September 2026 jobs due
    # back on July 20 were still being counted. Leave out anything more than 3 days
    # past its estimated restoration, or 7 days past its start if it has no estimate.
    now_ms = (datetime.utcnow() - datetime(1970, 1, 1)).total_seconds() * 1000
    DAY_MS = 86400 * 1000

    def is_current(feat):
        p = feat.get("properties") or {}
        due, start = p.get("EstRestorationDateTime"), p.get("WaterOutageEdit7b_DateandTimeof")
        if isinstance(due, (int, float)) and due > 0:
            return now_ms - due <= 3 * DAY_MS
        if isinstance(start, (int, float)) and start > 0:
            return now_ms - start <= 7 * DAY_MS
        return True

    listed   = len(features)
    features = [f for f in features if is_current(f)]
    overdue  = listed - len(features)

    emergency = 0
    planned   = 0
    unknown   = 0
    total_properties = 0
    oldest_start = None
    soonest_restore = None
    addresses = []

    from datetime import datetime as _dt

    for feat in features:
        props = feat.get("properties", {})

        reason_code_raw = props.get("WaterOutageEdit7b_ReasonForShut")
        # Handle both integer and string representations from GeoJSON
        try:
            reason_code = int(reason_code_raw) if reason_code_raw is not None else None
        except (ValueError, TypeError):
            reason_code = None
        reason = REASON_CODES.get(reason_code, "Unknown")

        if reason_code == 1:
            emergency += 1
        elif reason_code == 2:
            planned += 1
        else:
            unknown += 1

        # Properties affected
        affected = props.get("Est_Num_Properties_Affected")
        if affected and isinstance(affected, (int, float)) and affected > 0:
            total_properties += int(affected)

        # Outage start time
        start_ts = props.get("WaterOutageEdit7b_DateandTimeof")
        if start_ts and isinstance(start_ts, (int, float)):
            try:
                dt = _dt.utcfromtimestamp(start_ts / 1000)
                if oldest_start is None or dt < oldest_start:
                    oldest_start = dt
            except (ValueError, OSError):
                pass

        # Estimated restoration
        restore_ts = props.get("EstRestorationDateTime")
        if restore_ts and isinstance(restore_ts, (int, float)):
            try:
                dt = _dt.utcfromtimestamp(restore_ts / 1000)
                if soonest_restore is None or dt < soonest_restore:
                    soonest_restore = dt
            except (ValueError, OSError):
                pass

        # Collect addresses for context
        addr = props.get("WaterOutageEdit7b_Address", "")
        if addr:
            addresses.append(str(addr))

    total = len(features)
    oldest_str  = oldest_start.strftime("%Y-%m-%d %H:%M UTC") if oldest_start else "unknown"
    restore_str = soonest_restore.strftime("%Y-%m-%d %H:%M UTC") if soonest_restore else "unknown"
    addr_str    = ", ".join(addresses[:5]) + ("..." if len(addresses) > 5 else "")
    props_str   = f"{total_properties:,} properties affected. " if total_properties > 0 else ""

    outage = _ok("Active Water Outages", total, "active outages",
            "Toronto Water — No Water Map (ArcGIS)", url, str(date.today()),
            f"Emergency repairs: {emergency}, Planned work: {planned}, Other: {unknown}. "
            f"{props_str}"
            f"Oldest active since: {oldest_str}. "
            f"Earliest est. restoration: {restore_str}. "
            f"Active locations: {addr_str}. "
            f"{overdue} overdue record(s) left out. "
            f"Source: toronto.ca/no-water-map — real-time feed.")
    outage.update(emergency=emergency, planned=planned, properties=total_properties, places=addresses[:5])
    if total == 2:
        apart = metres_apart(features)
        if apart is not None:
            outage["apart_m"] = apart
    if total_properties >= 500:
        outage.update(status="warn", threshold_note="500 or more properties without water")
    # Emergency repairs used to be a second reading. It counted the same places again under a
    # different rule, so one event could read Normal and Watch at once. Merged 2026-12-28.
    results = [outage]

    if planned > 0:
        results.append(_ok("Planned Maintenance Outages", planned, "outages",
                           "Toronto Water — No Water Map (ArcGIS)", url,
                           str(date.today()),
                           f"Scheduled maintenance with planned service interruption. "
                           f"{props_str}"))

    return results


def fetch_toronto_unemployment():
    """
    Toronto CMA unemployment rate — StatsCan WDS API.
    Table 14-10-0459-01: Labour force characteristics by CMA, monthly, SA.

    Vector confirmed live via CSV download 2026-04-11:
      v1643279334 = Toronto, Ontario | Unemployment rate | Estimate | Seasonally adjusted
      March 2026: 8.1% (above warn threshold of 8.0%)

    Fallback: v1643279335 (unadjusted) if SA vector fails.
    Released monthly, ~5 weeks after reference month.
    Pre-tariff baseline (2023): ~6.5%. Warn: >8%. Alert: >10%.
    """
    WDS_URL = "https://www150.statcan.gc.ca/t1/wds/rest/getDataFromVectorsAndLatestNPeriods"
    # Confirmed vectors (2026-04-11):
    #   v1643279334 — Toronto CMA, Unemployment rate, Seasonally adjusted (preferred)
    #   v1643279335 — Toronto CMA, Unemployment rate, Unadjusted (fallback)
    VECTORS = [1643279334, 1643279335]
    STALE_DAYS = 120

    try:
        r = SESSION.post(
            WDS_URL,
            json=[{"vectorId": vid, "latestN": 2} for vid in VECTORS],
            timeout=8,
        )
        r.raise_for_status()
        items = r.json()
    except (requests.RequestException, ValueError) as e:
        return [_err("Toronto Unemployment Rate",
                     "StatsCan WDS — Table 14-10-0459-01", WDS_URL, str(e))]

    for item, vid in zip(items, VECTORS):
        if item.get("status") != "SUCCESS":
            continue
        obj    = item.get("object", {})
        points = obj.get("vectorDataPoint", [])
        if not points:
            continue
        try:
            rate = float(points[-1]["value"])
            ref  = points[-1].get("refPer", "unknown")
            if not (2.0 <= rate <= 25.0):   # sanity check
                continue
            age_days = 9999
            try:
                age_days = (datetime.utcnow() - datetime.fromisoformat(ref[:10])).days
            except Exception:
                pass
            if age_days > STALE_DAYS:
                continue
            dtype = "Seasonally adjusted" if vid == 1643279334 else "Unadjusted"
            return [_ok(
                "Toronto Unemployment Rate", round(rate, 1), "%",
                f"StatsCan LFS — Table 14-10-0459-01 (Toronto CMA)",
                WDS_URL, ref,
                f"{dtype}. Vector v{vid}. "
                f"Released ~5 weeks after reference month. "
                f"Pre-tariff baseline (2023): ~6.5%. "
                f"Warn: >8.0% (elevated). Alert: >10.0% (recession-level).")]
        except (ValueError, TypeError):
            continue

    return [_err("Toronto Unemployment Rate",
                 "StatsCan WDS — Table 14-10-0459-01",
                 WDS_URL,
                 "Vectors v1643279334 / v1643279335 failed or stale. "
                 "Manual: www150.statcan.gc.ca/t1/tbl1/en/tv.action?pid=1410045901")]


def fetch_toronto_boil_advisories():
    """
    Toronto Water — active boil water advisories.
    Scrapes toronto.ca drinking water quality page.
    Toronto's water system is large and well-maintained — advisories are rare.
    A non-zero count is a significant public health signal.
    Alert threshold: any active advisory = alert (zero is normal).
    """
    # Primary: Toronto Water drinking water advisories page
    urls_to_try = [
        "https://www.toronto.ca/services-payments/water-environment/tap-water-in-toronto/",
        "https://www.toronto.ca/services-payments/water-environment/tap-water-in-toronto/drinking-water-compliance-and-testing/",
    ]

    advisory_count = 0
    advisory_details = []
    source_url = urls_to_try[0]
    loaded = False          # a page we could not read is never reported as "none"

    for url in urls_to_try:
        try:
            r = SESSION.get(url, timeout=TIMEOUT,
                            headers={"User-Agent": "Mozilla/5.0 TII-Scraper/2.5"})
            r.raise_for_status()
            from bs4 import BeautifulSoup as _BS
            soup = _BS(r.content, "html.parser")
            text = soup.get_text(" ", strip=True).lower()

            if "tap water" in text or "drinking water" in text:
                loaded = True

            # Look for advisory language
            if "boil water" in text or "boil-water" in text:
                # Count specific advisory mentions
                advisory_keywords = [
                    "boil water advisory", "boil-water advisory",
                    "do not use", "water advisory in effect"
                ]
                for kw in advisory_keywords:
                    count = text.count(kw)
                    if count > 0:
                        advisory_count += count
                        advisory_details.append(f"'{kw}' found {count}x")

                # If we found mentions, this page has the info
                if advisory_count > 0:
                    source_url = url
                    break
                else:
                    # "boil water" mentioned but in general context, not active advisory
                    # Check for "no current advisories" language
                    if any(phrase in text for phrase in
                           ["no current", "no active", "no boil water advisory",
                            "no advisories", "water is safe"]):
                        advisory_count = 0
                        source_url = url
                        break
            elif any(phrase in text for phrase in
                     ["no current", "no active", "water is safe", "meets all"]):
                advisory_count = 0
                source_url = url
                break
        except requests.RequestException:
            continue

    if not loaded:
        return [_err("Boil Water Advisories", "Toronto Water — toronto.ca", source_url,
                     "The City's tap water pages could not be read, so an advisory cannot be ruled out.")]

    notes = (f"Active advisories: {advisory_count}. Details: {advisory_details}."
             if advisory_count > 0
             else "No active boil water advisories detected. "
                  "Toronto's 4 treatment plants serve ~4M people. "
                  "An advisory would appear at toronto.ca/tap-water.")

    return [_ok("Boil Water Advisories", advisory_count, "active advisories",
                "Toronto Water — toronto.ca", source_url,
                str(date.today()), notes)]


def fetch_trreb_market():
    """
    TRREB GTA housing market — sales-to-new-listings ratio and average price.
    Source: trreb.ca/market-data/quick-market-overview/
    Data embedded as JavaScript variables in page HTML, updated monthly.
    Published first week of each month for the prior month.

    Key indicators:
    - Sales-to-new-listings ratio (SNR):
        <40% = buyer's market
        40-60% = balanced market
        >60% = seller's market
    - Average selling price (all residential)
    - Total sales (year-over-year)
    - Total new listings (year-over-year)
    """
    URL = "https://trreb.ca/market-data/quick-market-overview/"
    try:
        r = SESSION.get(URL, timeout=TIMEOUT,
                        headers={"User-Agent": "Mozilla/5.0 TII-Scraper/2.6"})
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err("TRREB Sales-to-New-Listings Ratio", "TRREB Quick Overview", URL, str(e))]

    try:
        from bs4 import BeautifulSoup as _BS
        import re as _re
        soup = _BS(r.content, "html.parser")

        # All data is in inline script blocks as JS variables
        scripts = " ".join(s.string or "" for s in soup.find_all("script", src=False))

        def extract_js_obj(scripts, var_name):
            """Extract last value from a JS object literal like: let Var = {"Feb'25": 32, "Feb'26": 36}"""
            pattern = rf'let\s+{var_name}\s*=\s*\{{([^}}]+)\}}'
            m = _re.search(pattern, scripts)
            if not m:
                return None, None, None
            pairs = _re.findall(r'"([^"]+)":\s*([\d.]+)', m.group(1))
            if not pairs:
                return None, None, None
            # Return latest period and value, plus prior period value
            latest_period, latest_val = pairs[-1]
            prior_val = pairs[-2][1] if len(pairs) >= 2 else None
            return latest_period, float(latest_val), float(prior_val) if prior_val else None

        # Sales-to-new-listings ratio
        snr_period, snr_val, snr_prior = extract_js_obj(scripts, "TnlSnrData")
        # Average selling price
        asp_period, asp_val, asp_prior = extract_js_obj(scripts, "AspYoyData")
        # Total residential transactions
        trt_period, trt_val, trt_prior = extract_js_obj(scripts, "TrtYoyData")
        # Total new listings
        tnl_period, tnl_val, tnl_prior = extract_js_obj(scripts, "TnlYoyData")

        if snr_val is None:
            raise ValueError("Could not parse TnlSnrData from page — page structure may have changed")

        # Market classification
        if snr_val < 40:
            market_type = "buyer's market"
        elif snr_val <= 60:
            market_type = "balanced market"
        else:
            market_type = "seller's market"

        # Price change YoY
        price_note = ""
        if asp_val and asp_prior:
            price_chg = round(((asp_val - asp_prior) / asp_prior) * 100, 1)
            price_note = f" Avg price ${asp_val:,.0f} ({price_chg:+.1f}% YoY)."

        # Sales change YoY
        sales_note = ""
        if trt_val and trt_prior:
            sales_chg = round(((trt_val - trt_prior) / trt_prior) * 100, 1)
            sales_note = f" Sales {int(trt_val):,} ({sales_chg:+.1f}% YoY)."

        # Listings change YoY
        listings_note = ""
        if tnl_val and tnl_prior:
            listings_chg = round(((tnl_val - tnl_prior) / tnl_prior) * 100, 1)
            listings_note = f" New listings {int(tnl_val):,} ({listings_chg:+.1f}% YoY)."

        notes = (f"{market_type.title()} — SNR of {snr_val:.0f}% "
                 f"(prior period: {snr_prior:.0f}%).{price_note}{sales_note}{listings_note} "
                 f"Reference: {snr_period}. "
                 f"SNR guide: <40% buyer's, 40-60% balanced, >60% seller's market.")

        results = [
            _ok("TRREB Sales-to-New-Listings Ratio", snr_val, "%",
                "TRREB Quick Market Overview", URL, snr_period, notes),
        ]
        if asp_val:
            results.append(
                _ok("TRREB Average Selling Price", round(asp_val), "CAD",
                    "TRREB Quick Market Overview", URL, asp_period,
                    f"GTA all residential. {price_note.strip()}"))
        return results

    except Exception as e:
        return [_err("TRREB Sales-to-New-Listings Ratio", "TRREB Quick Overview",
                     URL, f"Parse error: {e}")]


def fetch_tcpl_mainline():
    """
    TransCanada Mainline use at two points, from the Canada Energy Regulator (CER).
    The CER publishes daily figures once a quarter, about three months behind.

    Rewritten 2026-12-27: the reading used to be the last single day in the file,
    which showed 0% for one mild day (September 30). It is now the average for the
    latest full month, and two years of monthly averages are kept for the charts.
    Parkway receipts are gas coming FROM Enbridge's Dawn hub, mostly in winter.
    """
    URL = ("https://www.cer-rec.gc.ca/open/energy/throughput-capacity/"
           "tcpl-mainline-throughput-and-capacity.csv")
    SOURCE = "CER — TransCanada Mainline"
    TARGETS = {"parkway receipts": "TCPL Parkway Receipts (GTA supply)",
               "northern ontario line": "TCPL Northern Ontario Line"}
    try:
        r = SESSION.get(URL, timeout=60, headers={"User-Agent": "Mozilla/5.0 TII-Scraper/3.6"})
        r.raise_for_status()
        months = _cer_monthly(r.text, TARGETS)
    except (requests.RequestException, ValueError) as e:
        return [_err(n, SOURCE, URL, str(e)) for n in TARGETS.values()]
    out = []
    for name in TARGETS.values():
        rows = months.get(name)
        if not rows:
            out.append(_err(name, SOURCE, URL, "Key point not found in the CER file"))
            continue
        month, use, last_day = rows[-1]
        tii_checks.SERIES[name] = {"kind": "month", "points": [[m, u] for m, u, _ in rows[-24:]]}
        out.append(_ok(name, use, "% utilized", SOURCE, URL, last_day,
                       f"Average for {month}: {use}% of capacity. The CER publishes daily figures "
                       f"once a quarter, about three months behind. Warn above 85%, alert above 95%."))
    return out


def _cer_monthly(text, targets):
    """{indicator: [(YYYY-MM, average % of capacity, last day), ...]} for full months."""
    import csv
    import io
    reader = csv.DictReader(io.StringIO(text))
    def col(start):
        for c in reader.fieldnames or []:
            if " ".join(c.replace("\ufeff", "").split()).lower().startswith(start):
                return c
        raise ValueError(f"No '{start}' column in the CER file")
    kp, dt, cap, thr = col("key point"), col("date"), col("capacity"), col("throughput")
    days = defaultdict(lambda: [0.0, 0.0])          # (indicator, day) -> [throughput, capacity]
    for row in reader:
        point = " ".join((row[kp] or "").split()).lower()
        name = next((n for k, n in targets.items() if k in point), None)
        try:
            day = date.fromisoformat((row[dt] or "").strip()[:10])
            t, c = float(row[thr] or 0), float(row[cap] or 0)
        except (ValueError, TypeError):
            continue
        if name and c > 0:
            d = days[name, day]
            d[0] += t
            d[1] = max(d[1], c)
    by = defaultdict(list)
    for (name, day), (t, c) in days.items():
        by[name, f"{day:%Y-%m}"].append((day, t / c * 100))
    out = defaultdict(list)
    for (name, month), v in sorted(by.items()):
        if len(v) >= 26:
            out[name].append((month, round(sum(x for _, x in v) / len(v), 1), str(max(v)[0])))
    return out


def fetch_pearson_notams():
    """
    Toronto Pearson (CYYZ) — weather impact (automated) + NOTAM status (manual).

    v2.12: Replaced failed NOTAM source chain with AWC METAR-based weather
    impact indicator. NOTAMs have no viable free automated API for Canadian
    airports (AWC dropped NOTAM support in Sep 2025 overhaul; NAV Canada CFPS
    and FAA search require browser sessions). Pearson Airport Operations
    is now a manual placeholder with clear retrieval instructions.

    AUTOMATED — Pearson Weather Impact:
      Source: AWC METAR API (aviationweather.gov/api/data/metar)
      Confirmed working — no auth, worldwide coverage, JSON response.
      Severity scale (FAA flight categories):
        0 = VFR   (vis >5SM, ceiling >3000ft) — normal operations
        1 = MVFR  (vis 3-5SM or ceiling 1000-3000ft) — minor impact
        2 = IFR   (vis 1-3SM or ceiling 500-1000ft) — significant impact
        3 = LIFR  (vis <1SM or ceiling <500ft) — severe impact / possible closure

    MANUAL — Pearson Airport Operations (NOTAMs):
      check: plan.navcanada.ca → Weather & NOTAM → enter CYYZ
    """
    AWC_METAR_URL = "https://aviationweather.gov/api/data/metar?ids=CYYZ&format=json"

    FLTCAT_SEVERITY = {"VFR": 0, "MVFR": 1, "IFR": 2, "LIFR": 3}
    FLTCAT_LABEL = {
        "VFR":  "VFR — normal operations",
        "MVFR": "MVFR — marginal conditions, possible minor delays",
        "IFR":  "IFR — low visibility/ceiling, expect delays",
        "LIFR": "LIFR — very low visibility/ceiling, possible closures",
    }

    results = []

    # ── Automated: Pearson Weather Impact via AWC METAR ───────────────────────
    try:
        r = SESSION.get(
            AWC_METAR_URL,
            timeout=TIMEOUT,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; TII-Scraper/2.12)",
                "Accept": "application/json",
            },
        )
        r.raise_for_status()
        data = r.json()

        if not data:
            raise ValueError("Empty response from AWC METAR API")

        obs = data[0]
        flt_cat  = obs.get("fltCat", "VFR").upper().strip()
        severity = FLTCAT_SEVERITY.get(flt_cat, 0)
        label    = FLTCAT_LABEL.get(flt_cat, flt_cat)
        raw_ob   = obs.get("rawOb", "")
        temp     = obs.get("temp")
        visib    = obs.get("visib")
        wspd     = obs.get("wspd")
        cover    = obs.get("cover", "")
        obs_time = obs.get("reportTime", str(date.today()))[:10]

        # Build ceiling note from clouds array
        clouds = obs.get("clouds", [])
        ceiling_note = ""
        if clouds:
            lowest = clouds[0]
            ceiling_note = (f" Ceiling: {lowest.get('cover','')} "
                           f"{lowest.get('base','')}ft.")
        elif cover == "SKC" or cover == "CLR":
            ceiling_note = " Sky clear."

        notes = (
            f"{label}.{ceiling_note} "
            f"Visibility: {visib}SM. Wind: {wspd}kt. Temp: {temp}°C. "
            f"Raw: {raw_ob}. "
            f"Scale: 0=VFR (normal), 1=MVFR (marginal), "
            f"2=IFR (low vis/ceiling), 3=LIFR (severe). "
            f"Source: AWC METAR API — aviationweather.gov/api/data/metar?ids=CYYZ"
        )

        result = _ok(
            "Pearson Weather Impact", severity, f"({flt_cat})",
            "AWC METAR API (aviationweather.gov)", AWC_METAR_URL,
            obs_time, notes,
        )
        # Apply severity thresholds manually (threshold system uses indicator name matching)
        if severity >= 3:
            result["status"] = "alert"
            result["threshold_note"] = f"LIFR conditions at Pearson — severe weather impact"
        elif severity >= 2:
            result["status"] = "warn"
            result["threshold_note"] = f"IFR conditions at Pearson — low visibility/ceiling"
        elif severity >= 1:
            result["status"] = "warn"
            result["threshold_note"] = f"MVFR conditions at Pearson — marginal weather"
        results.append(result)

    except Exception as e:
        results.append(_err(
            "Pearson Weather Impact",
            "AWC METAR API (aviationweather.gov)",
            AWC_METAR_URL,
            f"METAR fetch failed: {e}. "
            f"Manual: aviationweather.gov/data/metar/?ids=CYYZ",
        ))

    # ── Manual: Pearson Airport Operations (NOTAMs) ───────────────────────────
    # No viable free automated NOTAM API exists for Canadian airports post-Sep 2025.
    # AWC dropped NOTAM support. NAV Canada CFPS and FAA search require browser sessions.
    results.append(_manual(
        "Pearson Airport Operations",
        "NAV Canada CFPS — plan.navcanada.ca",
        "NOTAM APIs for Canadian airports require browser sessions — no free automated source. "
        "Manual check: plan.navcanada.ca → Weather & NOTAM tab → enter CYYZ → NOTAMs. "
        "Severity scale: 0=Normal, 1=Reduced capacity (approach U/S), "
        "2=Runway closure, 3=Flow control or security restriction. "
        "Also check: flightaware.com/live/airport/CYYZ for live delay status.",
        sector="transport_logistics",
    ))

    return results

def fetch_ontario_er_capacity():
    """
    data.ontario.ca — ER Wait Times.
    v1.6: dataset 'wait-time-information-system' exists but has 0 resources
    (data served through ontario's reporting portal, not as downloadable files).
    Now returns a manual placeholder with retrieval instructions.
    Keeping as a function (not moving to manual-only list) so it stays visible
    in the sector output and can be re-automated if a CSV endpoint appears.
    """
    # Check if a downloadable resource has been added since last update
    BASE = "https://data.ontario.ca/api/3/action"
    KNOWN_IDS = [
        "wait-time-information-system",
        "emergency-room-wait-times-ontario",
        "emergency-room-national-ambulatory-reporting-system-initiative-erni",
    ]
    for pkg_id in KNOWN_IDS:
        try:
            r = SESSION.get(f"{BASE}/package_show", params={"id": pkg_id}, timeout=TIMEOUT)
            r.raise_for_status()
            result = r.json()
            if not result.get("success"):
                continue
            resources = result["result"].get("resources", [])
            csv_res = [res for res in resources
                       if (res.get("format","").upper() == "CSV" or
                           res.get("url","").lower().endswith(".csv"))]
            if csv_res:
                # A CSV resource appeared — try to download it
                csv_url = csv_res[0]["url"]
                rr = SESSION.get(csv_url, timeout=30)
                rr.raise_for_status()
                if "html" not in rr.headers.get("Content-Type","").lower():
                    reader = csv.DictReader(io.StringIO(rr.text))
                    rows = list(reader)
                    if rows:
                        return [_ok("ER Capacity — Ontario", len(rows), "rows",
                                    f"data.ontario.ca — {pkg_id}", csv_url,
                                    csv_res[0].get("last_modified","unknown"),
                                    f"CSV now available. Columns: {list(rows[0].keys())[:8]}. "
                                    f"Update fetch_ontario_er_capacity() to parse properly.")]
        except Exception:
            continue

    return [_manual("ER Capacity — Ontario",
                    "data.ontario.ca / Health Quality Ontario",
                    "Dataset exists but has no downloadable files (data in reporting portal). "
                    "Manual retrieval: health.gov.on.ca/en/ms/edrs/ → "
                    "download CSV from 'Percent of ED visits completed within target'. "
                    "Or check data.ontario.ca/dataset/wait-time-information-system "
                    "periodically — a CSV resource may appear.",
                    sector="health")]


def fetch_mpox_cases():
    """
    Confirmed mpox cases from Toronto Public Health's mpox page, which gives a running
    total in one sentence. On watch while an outbreak is declared. Added 2026-12-27.
    """
    url = ("https://www.toronto.ca/community-people/health-wellness-care/"
           "health-programs-advice/mpox/")
    name, source = "Mpox Cases", "Toronto Public Health"
    try:
        r = SESSION.get(url, timeout=TIMEOUT, headers={"User-Agent": "Mozilla/5.0 TII-Scraper/3.7"})
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err(name, source, url, str(e))]
    text = BeautifulSoup(r.content, "html.parser").get_text(" ", strip=True)
    text = " ".join(text.split())
    day = r"([A-Z][a-z]+ \d{1,2}, \d{4})"
    m = re.search(rf"As of (?:[A-Z][a-z]+day, )?{day},?[^.]{{0,120}}?confirmed ([\d,]+) "
                  rf"(?:confirmed )?(?:cases of mpox|mpox cases|cases)[^.]{{0,40}}? since {day}", text)
    if not m:
        return [_err(name, source, url, "The sentence with the case total was not found on the page")]
    as_of = datetime.strptime(m[1], "%B %d, %Y").date()
    out = _ok(name, int(m[2].replace(",", "")), f"cases since {m[3]}", source, url, as_of,
              f"Confirmed cases in Toronto from {m[3]} to {m[1]}, reported by Toronto Public Health.")
    if re.search(r"declar\w* an? mpox outbreak", text) and not re.search(r"outbreak (is|has been|was) (declared )?over", text):
        out["status"] = "warn"
        out["threshold_note"] = "Toronto Public Health has declared an outbreak"
        out["display"] = "Toronto Public Health has declared an outbreak"
    return [out]


def fetch_care_outbreaks():
    """
    Active outbreaks in Toronto hospitals, long-term care and retirement homes, by cause.
    Toronto Open Data, updated Thursdays. This is where norovirus, rhinovirus, human
    metapneumovirus and other winter viruses show up. Added 2026-12-27.
    """
    name, source = "Active Outbreaks in Care Settings", "Toronto Public Health, Open Data"
    page = "https://open.toronto.ca/dataset/outbreaks-in-toronto-healthcare-institutions/"
    pkg = _ckan_package("outbreaks-in-toronto-healthcare-institutions")
    if not pkg:
        return [_err(name, source, page, "Dataset not found")]
    def year(res):
        found = re.findall(r"20\d\d", res.get("name") or "")
        return int(found[-1]) if found else 0
    files = sorted((r for r in pkg.get("resources", []) if r.get("datastore_active")), key=year)
    rows = _ckan_datastore(files[-1]["id"], 5000) if files else []
    if len(rows) < 1:
        return [_err(name, source, page, "No records returned")]
    def field(row, *words):
        return next((row[k] for k in row if all(w in k.lower() for w in words)), None)
    if field(rows[0], "active") is None and not any("active" in k.lower() for k in rows[0]):
        return [_err(name, source, page, f"No 'Active' column. Columns: {list(rows[0])[:12]}")]
    GROUPS = [("covid", "COVID-19"), ("sars", "COVID-19"), ("influenza a", "flu A"), ("influenza b", "flu B"),
              ("parainfluenza", "parainfluenza"), ("influenza", "flu"), ("noro", "norovirus"),
              ("metapneumo", "metapneumovirus"), ("rhino", "rhinovirus"), ("entero", "rhinovirus"),
              ("respiratory syncytial", "RSV"), ("rsv", "RSV"), ("corona", "common coronaviruses")]
    causes = Counter()
    active = 0
    for row in rows:
        if str(field(row, "active")).strip().upper() not in ("Y", "YES", "TRUE"):
            continue
        active += 1
        agent = str(field(row, "causative", "1") or field(row, "causative") or "").lower()
        if "parainfluenza" in agent:
            causes["parainfluenza"] += 1
        else:
            causes[next((g for k, g in GROUPS if k in agent), "cause not named")] += 1
    stamp = str(files[-1].get("last_modified") or pkg.get("last_refreshed") or "")[:10]
    named = [f"{g} {n}" for g, n in causes.most_common() if g != "cause not named"]
    if causes["cause not named"]:
        named.append(f"not named {causes['cause not named']}")
    return [_ok(name, active, "active", source, page, stamp or date.today(),
                f"By cause: {', '.join(named) or 'none'}. Hospitals, long-term care and retirement homes. "
                f"Updated weekly, on Thursdays.")]


def fetch_phac_wastewater():
    """
    PHAC Wastewater Surveillance — Health Infobase API (official REST endpoint).
    URL: health-infobase.canada.ca/api/wastewater/table/wastewater_trend
    Returns city-level aggregate rows for Toronto (grouping == "City").
    Four pathogens tracked: covN2 (COVID), fluA (Influenza A), fluB (Influenza B), rsv (RSV).

    Fields used:
      Location       — site/city name
      grouping       — "City" or "Site" (we use City for aggregate)
      measureid      — covN2 / fluA / fluB / rsv
      Viral_Activity_Level — Non-detect / Low / Moderate / High / Very High / NA2
      latestTrend    — Increasing / Decreasing / No Change / No Recent Data
      weekStart      — ISO date of latest data point

    Viral_Activity_Level "NA2" = no recent data — skipped.
    Numeric scale: Non-detect=0, Low=1, Moderate=2, High=3, Very High=4
    Alert threshold: High or Very High on any pathogen.
    """
    URL = "https://health-infobase.canada.ca/api/wastewater/table/wastewater_trend"
    LEVEL_MAP = {
        "non-detect": 0, "low": 1, "moderate": 2, "high": 3, "very high": 4
    }
    MEASURE_LABELS = {
        "covN2": "COVID-19 (SARS-CoV-2)",
        "fluA":  "Influenza A",
        "fluB":  "Influenza B",
        "rsv":   "RSV",
    }

    try:
        r = SESSION.get(URL, timeout=30,
                        headers={"Accept": "application/json",
                                 "User-Agent": "TII-Scraper/2.10"})
        r.raise_for_status()
        all_rows = r.json()
    except Exception as e:
        return [_err("Wastewater Virus Signal", "PHAC Health Infobase API", URL, str(e))]

    # Filter to Toronto city-level aggregates with current data
    toronto_rows = [
        row for row in all_rows
        if row.get("city", "").lower() == "toronto"
        and row.get("grouping") == "City"
        and row.get("Viral_Activity_Level", "").upper() != "NA2"
    ]

    if not toronto_rows:
        return [_err("Wastewater Virus Signal", "PHAC Health Infobase API", URL,
                     "No current Toronto city-level rows found in API response.")]

    results = []
    for row in toronto_rows:
        measure   = row.get("measureid", "unknown")
        level_raw = row.get("Viral_Activity_Level", "")
        trend     = row.get("latestTrend", "")
        week      = row.get("weekStart", "unknown")
        label     = MEASURE_LABELS.get(measure, measure)
        level_key = level_raw.lower().strip()
        level_num = LEVEL_MAP.get(level_key)

        # Skip non-detect — not a meaningful signal for TII
        if level_key == "non-detect":
            continue

        if level_num is None:
            continue

        trend_note = f" Trend: {trend}." if trend and trend != "No Change" else ""
        notes = (
            f"Toronto wastewater surveillance — {label}. "
            f"Signal level: {level_raw}.{trend_note} "
            f"Week of {week}. "
            f"Scale: Non-detect=0, Low=1, Moderate=2, High=3, Very High=4. "
            f"Alert threshold: High or above on any pathogen. "
            f"Source: PHAC Health Infobase API — health-infobase.canada.ca/api/wastewater"
        )

        result = _ok(
            f"Wastewater Signal — {label}",
            level_num,
            level_raw,
            "PHAC Health Infobase API (wastewater_trend)",
            URL,
            week,
            notes
        )
        result["sector"] = "health"

        # Apply threshold: alert if High (3) or Very High (4)
        if level_num >= 3:
            result["status"] = "alert"
            result["threshold_note"] = f"{label} at {level_raw} in Toronto wastewater"
        elif level_num == 2:
            result["status"] = "warn"
            result["threshold_note"] = f"{label} at Moderate level in Toronto wastewater"

        results.append(result)

    if not results:
        return [_manual("Wastewater Virus Signal", "PHAC Health Infobase API",
                        "API returned data but all Toronto signals were Non-detect or NA. "
                        "Check health-infobase.canada.ca/wastewater/ for current status.",
                        sector="health")]

    return results


# ══════════════════════════════════════════════════════════════════════════════
# SECTOR: FOOD
# ══════════════════════════════════════════════════════════════════════════════

def fetch_statcan_cpi():
    """
    Statistics Canada, Consumer Price Index: change from a year earlier, monthly.
    Table 18-10-0004-01, Canada, not seasonally adjusted.
      v41690975 = Food purchased from stores
      v41690973 = All-items

    Rewritten 2026-12-27. The board used to show the index itself (2002 = 100) with an
    alert at a fixed level, which prices had passed for good. It now shows the yearly
    change, the figure in the news, and keeps five years of it for the chart.
    """
    URL = "https://www150.statcan.gc.ca/t1/wds/rest/getDataFromVectorsAndLatestNPeriods"
    TABLE = "https://www150.statcan.gc.ca/t1/tbl1/en/tv.action?pid=1810000401"
    SOURCE = "Statistics Canada, Table 18-10-0004-01"
    VECTORS = {41690975: "Grocery Prices, Yearly Change", 41690973: "All Prices, Yearly Change"}
    try:
        r = SESSION.post(URL, json=[{"vectorId": v, "latestN": 73} for v in VECTORS], timeout=30)
        r.raise_for_status()
        rows = {i["object"]["vectorId"]: i["object"].get("vectorDataPoint", [])
                for i in r.json() if i.get("status") == "SUCCESS"}
    except (requests.RequestException, ValueError, KeyError, TypeError) as e:
        return [_err(n, SOURCE, TABLE, str(e)) for n in VECTORS.values()]
    out = []
    for vector, name in VECTORS.items():
        index = {}
        for p in rows.get(vector, []):
            try:
                index[p["refPer"][:7]] = float(p["value"])
            except (KeyError, TypeError, ValueError):
                continue
        def years_before(month, n):
            return index.get(f"{int(month[:4]) - n}{month[4:]}")
        change = [[m, round((v / years_before(m, 1) - 1) * 100, 1)]
                  for m, v in sorted(index.items()) if years_before(m, 1)]
        if not change:
            out.append(_err(name, SOURCE, TABLE, f"No yearly change could be worked out for v{vector}"))
            continue
        month, value = change[-1]
        tii_checks.SERIES[name] = {"kind": "month", "points": change[-60:]}
        # The index itself, for the chart of the total rise over five years
        tii_checks.SERIES[name.replace("Yearly Change", "Index")] = {
            "kind": "month", "points": [[m, v] for m, v in sorted(index.items())][-61:]}
        five = years_before(month, 5)
        item = _ok(name, value, "% in a year", SOURCE, TABLE, f"{month}-01",
                   f"Index {index[month]} in {month}, against {years_before(month, 1)} a year earlier. "
                   "Canada, not seasonally adjusted. Released in the middle of the following month.")
        if five:
            item["five_year"] = round((index[month] / five - 1) * 100, 1)
        out.append(item)
    return out


# ══════════════════════════════════════════════════════════════════════════════
# SECTOR: TRANSPORT
# ══════════════════════════════════════════════════════════════════════════════

def fetch_ttc_ridership():
    """
    TTC Ridership — Toronto Open Data.

    v2.0 final: The only available resource is '1985-2019-analysis-of-ridership.xlsx'
    — a static historical document, last updated 2019. Current TTC ridership data
    is published in monthly KPI PDFs on ttc.ca, not as open data downloads.

    This function checks each run whether a live CSV/XLSX resource has appeared
    on the package, and will automatically parse it if one shows up.
    Manual retrieval: ttc.ca/transparency-and-accountability/Operating-Statistics
    """
    BASELINE_2019_MONTHLY = 43_250_000
    PACKAGE_IDS = ["ttc-ridership-counts", "ttc-ridership-analysis", "ttc-ridership"]
    TTC_SKIP = ["read-me", "readme", "read_me", "1985-2019", "historical"]

    for pid in PACKAGE_IDS:
        candidate = _ckan_package(pid)
        if not candidate:
            continue
        for res in candidate.get("resources", []):
            url_s = res.get("url", "")
            name  = res.get("name", "")
            fmt   = res.get("format", "").upper()
            # Skip known static/historical files
            if any(kw in url_s.lower() or kw in name.lower() for kw in TTC_SKIP):
                continue
            # Only attempt if it looks like a data file
            if not (fmt in ("CSV", "XLSX", "XLS") or
                    any(url_s.lower().endswith(e) for e in [".csv", ".xlsx", ".xls"])):
                continue
            # A new resource appeared — try to parse it
            try:
                r = SESSION.get(url_s, timeout=30)
                r.raise_for_status()
                raw = r.content
                ct  = r.headers.get("Content-Type", "").lower()
                if "html" in ct:
                    continue
                rows = []
                is_ole2 = raw[:4] == b'\xd0\xcf\x11\xe0'
                is_xlsx = raw[:4] == b'PK\x03\x04' and b'xl/workbook' in raw[:2000]
                if is_ole2:
                    import xlrd
                    wb = xlrd.open_workbook(file_contents=raw)
                    ws = max((wb.sheet_by_index(i) for i in range(wb.nsheets)),
                             key=lambda s: sum(1 for r in range(min(s.nrows,20))
                                               for c in range(s.ncols)
                                               if str(s.cell_value(r,c)).strip()))
                    rows = [[str(ws.cell_value(r,c)) for c in range(ws.ncols)]
                            for r in range(ws.nrows)]
                elif is_xlsx:
                    import openpyxl
                    wb = openpyxl.load_workbook(io.BytesIO(raw), data_only=True)
                    best_ws = max(wb.worksheets,
                                  key=lambda s: sum(1 for row in list(s.iter_rows())[:20]
                                                    for c in row
                                                    if str(c.value or "").strip()))
                    rows = [[str(c.value or "") for c in row] for row in best_ws.iter_rows()]
                else:
                    text = raw.decode("utf-8", errors="replace").replace("\x00", "")
                    rows = list(csv.reader(io.StringIO(text)))

                if len(rows) < 2:
                    continue
                header = rows[0]
                trip_col = next((i for i, h in enumerate(header) if any(
                    k in h.lower() for k in
                    ["trip","ridership","boarding","count","ride","passenger","revenue"]
                )), None)
                date_col = next((i for i, h in enumerate(header) if any(
                    k in h.lower() for k in ["date","month","period","year"]
                )), None)
                if trip_col is None:
                    continue
                for row in reversed(rows[1:]):
                    if len(row) > trip_col:
                        try:
                            val = float(str(row[trip_col]).replace(",","").strip() or "0")
                            if val > 0:
                                ref = (str(row[date_col])
                                       if date_col and len(row) > date_col else "unknown")
                                pct = round(val / BASELINE_2019_MONTHLY * 100, 1)
                                return [_ok("TTC Ridership Index", pct,
                                            "% of 2019 baseline",
                                            "Toronto Open Data — TTC Ridership",
                                            url_s, ref,
                                            f"{int(val):,} trips. "
                                            f"Baseline {BASELINE_2019_MONTHLY:,}/month.")]
                        except (ValueError, TypeError):
                            continue
            except Exception:
                continue

    return [_manual("TTC Ridership Index",
                    "TTC Monthly KPI Reports (PDF)",
                    "No live open data feed available. "
                    "Current ridership in monthly KPI PDFs: "
                    "ttc.ca/transparency-and-accountability/Operating-Statistics — "
                    "look for 'Revenue Rides' figure. "
                    "Toronto Open Data only has 1985-2019 historical XLSX. "
                    "Will auto-fetch if a live resource appears on the package.",
                    sector="transport_logistics")]


def fetch_ttc_service_status():
    """
    TTC Subway Service Status — real-time disruption detection.

    SOURCE: alerts.ttc.ca/api/alerts/live-alerts
      Official TTC alerts JSON API — same backend as ttc.ca website.
      Confirmed behaviour (2026-04-10, two hydraulic incidents):
        - Feed lastUpdated == max(individual alert lastUpdated) — always in sync.
        - API updates on alert state changes; may lag active incidents by ~2h
          during overnight maintenance windows (missed opening of Ossington–Woodbine
          closure at 05:35 EDT, caught resolution at 07:27 UTC same day).
        - Resolving incidents appear as effect=NO_EFFECT + shuttleType=Running.
        - Junk routes (6, 9999 etc.) leak through routeType filter — strict
          route number filter {"1","2","3","4"} required.

    Severity logic (Lines 1–4 only):
      alert (2) = Unplanned + NO_SERVICE
      warn  (1) = shuttleType=Running on ANY alert (shuttles physically operating
                  = disruption in progress or resolving, regardless of effect field)
                  OR Unplanned + REDUCED_SERVICE / SIGNIFICANT_DELAYS / DETOUR
                  OR Planned + NO_SERVICE (weekend closure with advance notice)
                  OR feed data stale > 6h (status uncertain)
      ok    (0) = no active disruption signals

    Staleness threshold: 6h. During active incidents the API may sit quiet for
    1–2h, so 2h was too aggressive. 6h covers the longest observed overnight
    maintenance window without false stale-warnings during the day.

    Validated in Thonny against live API data 2026-04-10 (active Line 2 incident).
    Lines: 1 Yonge-University, 2 Bloor-Danforth, 3 Scarborough, 4 Sheppard.
    ~1.7M weekly riders — unplanned Line 1/2 suspension = Tier-1 mobility event.
    """
    LIVE_ALERTS_URL = "https://alerts.ttc.ca/api/alerts/live-alerts"
    DISPLAY_URL     = "https://www.ttc.ca/service-advisories/all-service-alerts"
    SOURCE_LABEL    = "TTC — alerts.ttc.ca/api/alerts/live-alerts"
    SUBWAY_ROUTES   = {"1", "2", "3", "4"}
    MAX_STALE_HOURS = 6

    try:
        r = SESSION.get(LIVE_ALERTS_URL, timeout=TIMEOUT,
                        headers={"Referer": "https://www.ttc.ca/"})
        r.raise_for_status()
        data = r.json()
    except Exception as e:
        return [_err("TTC Subway Service Status", SOURCE_LABEL, DISPLAY_URL, str(e))]

    last_updated = data.get("lastUpdated", "")

    # ── Freshness check ───────────────────────────────────────────────────────
    data_age_hours = None
    is_stale = False
    age_str = "unknown"
    if last_updated:
        try:
            lu_dt = datetime.strptime(last_updated[:19], "%Y-%m-%dT%H:%M:%S")
            data_age_hours = (datetime.utcnow() - lu_dt).total_seconds() / 3600
            is_stale = data_age_hours > MAX_STALE_HOURS
            age_str = f"{data_age_hours:.1f}h"
        except (ValueError, TypeError):
            is_stale = True

    if is_stale:
        notes = (
            f"TTC alerts API data is {age_str} old (threshold: {MAX_STALE_HOURS}h). "
            f"Status unverifiable — may not reflect active incidents. "
            f"API last updated: {last_updated[:16]}. "
            f"Check ttc.ca/service-advisories/all-service-alerts directly."
        )
        result = _ok("TTC Subway Service Status", None, "",
                     SOURCE_LABEL, DISPLAY_URL, str(date.today()), notes)
        result["status"] = "warn"
        result["value"] = None
        result["threshold_note"] = (f"TTC alerts API stale ({age_str}) — "
                                    f"check ttc.ca directly")
        return [result]

    # ── Filter to subway Lines 1–4 only ──────────────────────────────────────
    # routeType field is unreliable (Route 6 bus appears as Subway in some records).
    # Route numbers 1–4 are definitively subway lines.
    subway_alerts = [
        a for a in data.get("routes", [])
        if str(a.get("route", "")) in SUBWAY_ROUTES
    ]

    # ── Classify disruption signals ───────────────────────────────────────────
    shuttle_running = [
        a for a in subway_alerts
        if str(a.get("shuttleType", "")).strip().lower() == "running"
    ]
    unplanned_no_svc = [
        a for a in subway_alerts
        if str(a.get("alertType", "")).lower() == "unplanned"
        and str(a.get("effect", "")).upper() == "NO_SERVICE"
    ]
    unplanned_delays = [
        a for a in subway_alerts
        if str(a.get("alertType", "")).lower() == "unplanned"
        and str(a.get("effect", "")).upper() in
        ("REDUCED_SERVICE", "SIGNIFICANT_DELAYS", "DETOUR")
    ]
    planned_no_svc = [
        a for a in subway_alerts
        if str(a.get("alertType", "")).lower() == "planned"
        and str(a.get("effect", "")).upper() == "NO_SERVICE"
    ]

    # Score severity — unplanned NO_SERVICE is the only true alert(2) condition.
    # Everything else with an active signal is warn(1).
    if unplanned_no_svc:
        severity = 2
        trigger  = unplanned_no_svc
        trigger_label = "Unplanned suspension"
    elif shuttle_running or unplanned_delays or planned_no_svc:
        severity = 1
        trigger  = shuttle_running or unplanned_delays or planned_no_svc
        trigger_label = ("Shuttle buses operating" if shuttle_running
                         else "Disruption or planned closure")
    else:
        severity = 0
        trigger  = []
        trigger_label = "Normal service"

    # ── Build output ──────────────────────────────────────────────────────────
    sev_labels = [
        "Normal service on all subway lines.",
        "Disruption — delays, reduced service, shuttle buses operating, or planned closure.",
        "Major unplanned disruption — full or multi-segment suspension.",
    ]
    unplanned_count = len([a for a in subway_alerts
                           if str(a.get("alertType", "")).lower() == "unplanned"])
    planned_count   = len(subway_alerts) - unplanned_count

    # Key alert titles — prefer active disruptions over resolution notices
    active_trigger = [a for a in trigger
                      if str(a.get("effect", "")).upper() != "NO_EFFECT"]
    title_pool = active_trigger if active_trigger else trigger
    key_titles = [a.get("title", "")[:100] for a in title_pool[:3] if a.get("title")]
    title_str  = " | ".join(key_titles)

    notes = (
        f"TTC subway: {sev_labels[severity]} "
        f"{len(subway_alerts)} subway alert(s) "
        f"({unplanned_count} unplanned, {planned_count} planned). "
        + (f"Key: {title_str} " if title_str else "")
        + f"API updated: {last_updated[:16]} ({age_str} ago). "
        f"Lines 1–4 (Yonge-University, Bloor-Danforth, Scarborough, Sheppard). "
        f"~1.7M weekly riders. Unplanned Line 1/2 suspension = Tier-1 mobility event."
    )

    result = _ok("TTC Subway Service Status", severity, "",
                 SOURCE_LABEL, DISPLAY_URL, str(date.today()), notes)
    if severity == 2:
        result["status"] = "alert"
        result["threshold_note"] = "Unplanned subway suspension — major disruption"
    elif severity == 1:
        result["status"] = "warn"
        result["threshold_note"] = (
            f"{trigger_label} — check ttc.ca/service-advisories")

    results_out = [result]

    # Secondary indicator: unplanned alert count
    if unplanned_count > 0:
        ac = _ok("TTC Active Service Alerts", unplanned_count, "unplanned alerts",
                 SOURCE_LABEL, DISPLAY_URL, str(date.today()),
                 f"{unplanned_count} unplanned subway alert(s). "
                 f"Check ttc.ca/service-advisories/all-service-alerts.")
        ac["status"] = "warn" if severity < 2 else "alert"
        results_out.append(ac)

    return results_out



# ══════════════════════════════════════════════════════════════════════════════
# SECTOR: TRANSPORT & LOGISTICS — RAIL
# ══════════════════════════════════════════════════════════════════════════════

def fetch_go_transit_status():
    """
    GO Transit. Withdrawn 2026-12-26: the web page scrape matched permanent page
    text and reported "3 alerts" in every run from March to December 2026.
    A real feed needs a free Metrolinx Open Data key:
    https://api.openmetrolinx.com/OpenDataAPI/Help/Registration/en
    """
    return [_manual("GO Transit Service Status", "GO Transit — gotransit.com",
                    "Not monitored yet. Needs a Metrolinx Open Data key. "
                    "Check gotransit.com/en/service-updates.")]


def fetch_via_rail_status():
    """
    VIA Rail. Withdrawn 2026-12-26: the web page scrape matched permanent page
    text and reported "delays" in every run from March to December 2026.
    VIA publishes no official live feed.
    """
    return [_manual("VIA Rail Corridor Status", "VIA Rail — viarail.ca",
                    "Not monitored. VIA publishes no official live status feed. "
                    "Check tsimobile.viarail.ca.")]


def fetch_freight_rail_labour_risk():
    """
    CN and CPKC labour risk. The web page scrape was withdrawn 2026-12-26: when a
    page could not be read it reported "no dispute", and it missed the notice of
    dispute filed at CN on December 8, 2026. Readings now come from
    manual_readings.json, each with a source and a re-check date.
    """
    return [_manual("CN Freight Labour Risk", "CN — cn.ca",
                    "Add a checked reading to manual_readings.json."),
            _manual("CPKC Freight Labour Risk", "CPKC — cpkcr.com",
                    "Add a checked reading to manual_readings.json.")]


def _montreal_notes(teu_val, ref_period, source_url):
    """Build consistent notes string for Port of Montreal TEU results."""
    baseline_low  = 130_000
    baseline_high = 160_000
    vs_baseline = ""
    if teu_val < baseline_low:
        pct_below = round((baseline_low - teu_val) / baseline_low * 100, 1)
        vs_baseline = f" {pct_below}% below 2023-24 baseline range."
    elif teu_val > baseline_high:
        pct_above = round((teu_val - baseline_high) / baseline_high * 100, 1)
        vs_baseline = f" {pct_above}% above 2023-24 baseline range."
    return (
        f"Port of Montreal monthly container throughput — {ref_period}. "
        f"{teu_val:,} TEUs.{vs_baseline} "
        f"2023-24 baseline: 130,000-160,000 TEUs/month. "
        f"Port serves Ontario (28% of trade) and Quebec (53%). "
        f"Connected to CN and CPKC rail networks. "
        f"Warn: <110,000 TEUs (significant volume drop). "
        f"Alert: <85,000 TEUs (severe disruption — labour action or systemic shock). "
        f"Data lag: ~4-6 weeks. Dwell time: see annual Year in Review report. "
        f"Source: {source_url}"
    )


def fetch_port_of_montreal():
    """
    Port of Montreal — monthly TEU container throughput.

    Source: Port of Montreal PMStats backend + press releases.
    The statistics page (port-montreal.com/PMStats/...) is a JSP app that
    loads chart data from a backend JSON endpoint. We try the backend directly
    with appropriate Referer/UA headers, then fall back to scraping the
    latest press release for the most recently announced throughput figure.

    INDICATOR: TEU throughput for most recent published month
    DATA LAG:  ~4-6 weeks (published mid-following-month)
    UNIT:      TEUs (Twenty-foot Equivalent Units)

    Threshold guidance:
      Normal monthly throughput: ~130,000-160,000 TEUs (2023-2024 baseline)
      Warn: <110,000 TEUs (significant volume drop, >20% below baseline)
      Alert: <85,000 TEUs (severe disruption — labour action or systemic shock)

    NOTE: Container dwell time is not available via any free public API.
    The Port publishes dwell time annually in their year-in-review report.
    """
    PMSTATS_BASE = "https://www.port-montreal.com"
    REFERER      = (f"{PMSTATS_BASE}/en/detailed-statistics-history-and-summaries"
                    f"/current-statistics/monthly-teu-throughput")
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                      "AppleWebKit/537.36 (KHTML, like Gecko) "
                      "Chrome/122.0.0.0 Safari/537.36",
        "Accept":     "application/json, text/plain, */*",
        "Referer":    REFERER,
        "Origin":     PMSTATS_BASE,
    }

    # ── Source 1: PMStats JSON backend probe ─────────────────────────────────
    BACKEND_URLS = [
        f"{PMSTATS_BASE}/PMStats/rest/statistics/teu/monthly",
        f"{PMSTATS_BASE}/PMStats/rest/statistics/container/monthly",
        f"{PMSTATS_BASE}/PMStats/servlet/StatisticsServlet?type=teu&lang=en",
        f"{PMSTATS_BASE}/PMStats/html/frontend/data/teu_monthly.json",
        f"{PMSTATS_BASE}/api/statistics/teu/monthly",
    ]
    for backend_url in BACKEND_URLS:
        try:
            r = SESSION.get(backend_url, headers=HEADERS, timeout=TIMEOUT)
            if r.status_code not in (200, 201):
                continue
            ct = r.headers.get("Content-Type", "").lower()
            if "html" in ct or len(r.content) < 20:
                continue
            raw = r.json()
            teu_val = ref_period = None
            if isinstance(raw, list) and raw:
                last = raw[-1]
                if isinstance(last, dict):
                    for vk in ["value", "teu", "TEU", "volume", "throughput", "count"]:
                        if vk in last:
                            try:
                                teu_val = int(float(last[vk])); break
                            except (ValueError, TypeError):
                                pass
                    for dk in ["period", "month", "date", "label", "refPer"]:
                        if dk in last:
                            ref_period = str(last[dk]); break
            elif isinstance(raw, dict):
                for key in ["data", "months", "values", "series", "teu"]:
                    if key in raw and isinstance(raw[key], list) and raw[key]:
                        last = raw[key][-1]
                        if isinstance(last, (int, float)):
                            teu_val = int(last)
                        elif isinstance(last, dict):
                            for vk in ["value", "teu", "TEU", "volume", "y"]:
                                if vk in last:
                                    try:
                                        teu_val = int(float(last[vk]))
                                    except (ValueError, TypeError):
                                        pass
                        break
            if teu_val and 50_000 < teu_val < 400_000:
                return [_ok("Port of Montreal TEU Throughput", teu_val, "TEUs/month",
                            "Port of Montreal — PMStats backend", backend_url,
                            ref_period or str(date.today()),
                            _montreal_notes(teu_val, ref_period or "unknown", backend_url))]
        except Exception:
            continue

    # ── Source 2: Scrape the statistics page directly ─────────────────────────
    try:
        r = SESSION.get(REFERER, headers={**HEADERS, "Accept": "text/html,*/*"},
                        timeout=TIMEOUT)
        r.raise_for_status()
        soup = BeautifulSoup(r.content, "html.parser")
        text = soup.get_text(" ", strip=True)
        candidates = re.findall(r'\b([1-3]\d{2},\d{3}|[5-9]\d,\d{3})\b', text)
        if candidates:
            teu_val = int(candidates[0].replace(",", ""))
            if 50_000 < teu_val < 400_000:
                date_match = re.search(
                    r'(January|February|March|April|May|June|July|August|'
                    r'September|October|November|December)\s+202[3-9]', text)
                ref_period = date_match.group(0) if date_match else "unknown"
                return [_ok("Port of Montreal TEU Throughput", teu_val, "TEUs/month",
                            "Port of Montreal — statistics page (scraped)", REFERER,
                            ref_period, _montreal_notes(teu_val, ref_period, REFERER))]
    except Exception:
        pass

    # ── Source 3: Press releases — most recently announced figure ─────────────
    PRESS_URLS = [
        f"{PMSTATS_BASE}/en/the-port-of-montreal/news/news/press-release/",
        f"{PMSTATS_BASE}/en/media/press-releases/",
    ]
    for press_url in PRESS_URLS:
        try:
            r = SESSION.get(press_url,
                            headers={**HEADERS, "Accept": "text/html,*/*"},
                            timeout=TIMEOUT)
            r.raise_for_status()
            soup = BeautifulSoup(r.content, "html.parser")
            links = [a["href"] for a in soup.find_all("a", href=True)
                     if any(kw in a["href"].lower() or kw in (a.get_text() or "").lower()
                            for kw in ["results", "traffic", "throughput", "statistics"])]
            if not links:
                continue
            result_url = links[0] if links[0].startswith("http") else PMSTATS_BASE + links[0]
            rr = SESSION.get(result_url,
                             headers={**HEADERS, "Accept": "text/html,*/*"},
                             timeout=TIMEOUT)
            rr.raise_for_status()
            content = BeautifulSoup(rr.content, "html.parser").get_text(" ", strip=True)
            teu_match = re.search(r'([1-3]\d{2},\d{3}|[5-9]\d,\d{3})\s*TEUs?',
                                  content, re.IGNORECASE)
            if teu_match:
                teu_val = int(teu_match.group(1).replace(",", ""))
                period_match = re.search(
                    r'(January|February|March|April|May|June|July|August|'
                    r'September|October|November|December)\s+202[3-9]'
                    r'|Q[1-4]\s+202[3-9]|first half|second half|mid.year',
                    content, re.IGNORECASE)
                ref_period = period_match.group(0) if period_match else "unknown"
                return [_ok("Port of Montreal TEU Throughput", teu_val,
                            "TEUs/month (announced)",
                            "Port of Montreal — press release", result_url,
                            ref_period, _montreal_notes(teu_val, ref_period, result_url))]
        except Exception:
            continue

    # ── Manual fallback ───────────────────────────────────────────────────────
    return [_manual(
        "Port of Montreal TEU Throughput",
        "Port of Montreal — Statistics page",
        "Automated fetch failed (statistics page is JS-rendered or geo-blocked). "
        "Manual retrieval: port-montreal.com/en/detailed-statistics-history-and-summaries"
        "/current-statistics/monthly-teu-throughput "
        "2024 baseline: ~130,000-160,000 TEUs/month. "
        "Warn: <110,000. Alert: <85,000. "
        "Dwell time published annually: port-montreal.com/en/trading-with-the-world-YYYY",
        sector="transport_logistics")]



def fetch_toronto_aqhi():
    """Environment Canada AQHI — unchanged (working)."""
    url = "https://weather.gc.ca/airquality/pages/onaq-001_e.html"
    try:
        r = SESSION.get(url, timeout=TIMEOUT)
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err("Air Quality (AQHI)", "Environment Canada AQHI", url, str(e))]

    soup = BeautifulSoup(r.content, "html.parser")
    aqhi_val = risk_level = None
    for tag in soup.find_all(["h1","h2","h3","p","div","span"]):
        m = re.match(r'^(\d+)(Low Risk|Moderate Risk|High Risk|Very High Risk)',
                     tag.get_text(strip=True))
        if m:
            aqhi_val, risk_level = int(m.group(1)), m.group(2)
            break
    if aqhi_val is None:
        m = re.search(r'Current Air Quality Health Index[:\s]+(\d+)', soup.get_text())
        if m:
            aqhi_val = int(m.group(1))
    if aqhi_val is None:
        return [_err("Air Quality (AQHI)", "Environment Canada AQHI", url,
                     "Could not parse AQHI value")]
    if risk_level is None:
        risk_level = ("Low Risk" if aqhi_val <= 3 else "Moderate Risk" if aqhi_val <= 6
                      else "High Risk" if aqhi_val <= 10 else "Very High Risk")
    return [_ok("Air Quality (AQHI)", aqhi_val, "AQHI (1-10+)",
                "Environment Canada AQHI — Toronto", url, date.today(),
                f"Risk: {risk_level}. Alert threshold: AQHI ≥ 4.")]


# ══════════════════════════════════════════════════════════════════════════════
# SECTOR: FINANCIAL
# ══════════════════════════════════════════════════════════════════════════════

def fetch_bank_of_canada_rate():
    """
    Bank of Canada target for the overnight rate, Valet series V39079.

    Fixed 2026-12-26: the old series names were wrong, so a typed-in 2.25% was
    shown as current after the rate had risen. There is now no typed-in fallback.
    The newest observation can be provisional, so a value counts only once two
    business days in a row agree.
    """
    url = "https://www.bankofcanada.ca/valet/observations/V39079/json?recent=10"
    name, source = "Bank of Canada Policy Rate", "Bank of Canada Valet API (V39079)"
    try:
        r = SESSION.get(url, timeout=TIMEOUT)
        r.raise_for_status()
        obs = sorted((o["d"], float(o["V39079"]["v"])) for o in r.json()["observations"]
                     if (o.get("V39079") or {}).get("v") not in (None, ""))
    except (requests.RequestException, KeyError, ValueError, TypeError) as e:
        return [_err(name, source, url, str(e))]
    for older, newer in reversed(list(zip(obs, obs[1:]))):
        if older[1] == newer[1]:
            return [_ok(name, newer[1], "%", source, url, newer[0],
                        f"Target for the overnight rate on {newer[0]}.")]
    return [_err(name, source, url, "No two consecutive observations agree")]


def fetch_cad_usd_rate():
    """
    CAD/USD exchange rate — Bank of Canada Valet API.
    Series FXUSDCAD: daily USD to CAD rate, published at 16:30 ET.
    Same API already used for TARGET1 (overnight rate) — no new dependency.
    Resilience context: rising USD/CAD = weaker CAD = imported inflation,
    more expensive US goods, tariff pressure amplification.
    Alert threshold: >1.45 = elevated stress (historic stress levels in 2025).
    """
    url = "https://www.bankofcanada.ca/valet/observations/FXUSDCAD/json?recent=5"
    try:
        r = SESSION.get(url, timeout=TIMEOUT)
        r.raise_for_status()
        data = r.json()
        obs = data.get("observations", [])
        if not obs:
            return [_err("CAD/USD Exchange Rate", "Bank of Canada Valet API", url,
                         "No observations returned")]
        # Filter out nulls (weekends/holidays have v: null)
        valid = [o for o in obs if o.get("FXUSDCAD", {}).get("v") not in (None, "")]
        if not valid:
            return [_err("CAD/USD Exchange Rate", "Bank of Canada Valet API", url,
                         "All recent observations are null (holiday period?)")]
        # The API can list newest first, so sort by date before taking the last one.
        valid.sort(key=lambda o: o["d"])
        latest = valid[-1]
        rate = float(latest["FXUSDCAD"]["v"])
        obs_date = latest["d"]
        prev = valid[-2] if len(valid) >= 2 else None
        change = ""
        if prev and prev.get("FXUSDCAD", {}).get("v"):
            delta = rate - float(prev["FXUSDCAD"]["v"])
            change = f" ({'+' if delta >= 0 else ''}{delta:.4f} vs prev day)"
    except (requests.RequestException, json.JSONDecodeError,
            KeyError, ValueError, TypeError) as e:
        return [_err("CAD/USD Exchange Rate", "Bank of Canada Valet API", url, str(e))]

    return [_ok("CAD/USD Exchange Rate", round(rate, 4), "USD/CAD",
                "Bank of Canada Valet API (FXUSDCAD)", url, obs_date,
                f"Daily closing rate{change}. "
                f"Alert threshold: >1.45 (elevated tariff/import stress). "
                f"Published 16:30 ET on business days.")]


def fetch_toronto_fuel_price():
    """
    Toronto retail gasoline price — Stockr.net daily forecast (primary).
    Fallback: StatsCan Table 18-10-0001-01 monthly average retail price, Toronto.

    Stockr source: stockr.net/Toronto/GasPrice.aspx (note mixed case — lowercase redirects)
    Updated daily at 11am — shows today's and tomorrow's price.
    Calculated from commodity markets, not crowd-sourced.
    Prices in cents per litre, regular unleaded, includes all taxes.
    """
    # SSL cert is valid for stockr.net only — www.stockr.net causes cert mismatch
    url = "https://stockr.net/Toronto/GasPrice.aspx"
    try:
        r = SESSION.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=TIMEOUT)
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err("Fuel Price — Toronto", "Stockr.net", url, str(e))]

    try:
        soup = BeautifulSoup(r.text, "html.parser")
        today_price = None
        tomorrow_price = None
        today_date = None
        tomorrow_date = None

        for h3 in soup.find_all("h3"):
            label = h3.get_text(strip=True).lower()
            node = h3.next_sibling
            price_found = None
            date_found = ""
            while node:
                t = str(node).strip()
                if t and t not in ("\n", ""):
                    try:
                        candidate = float(t.replace(",", "").strip())
                        if 100 < candidate < 300:
                            price_found = candidate
                            node = node.next_sibling
                            while node:
                                dt = str(node).strip()
                                if dt and dt not in ("\n", ""):
                                    date_found = BeautifulSoup(dt, "html.parser").get_text(strip=True)
                                    break
                                node = node.next_sibling
                            break
                    except (ValueError, AttributeError):
                        pass
                node = node.next_sibling
            if label == "today" and price_found:
                today_price = price_found
                today_date = date_found
            elif label == "tomorrow" and price_found:
                tomorrow_price = price_found
                tomorrow_date = date_found

        # Fallback: regex scan entire page text
        if today_price is None:
            import re as _re
            matches = _re.findall(r"\b(1[4-9]\d\.\d|2\d{2}\.\d)\b", soup.get_text())
            if matches:
                today_price = float(matches[0])
                today_date = str(date.today())

        if today_price is None:
            return [_err("Fuel Price — Toronto", "Stockr.net", url,
                         "Could not parse price from page")]

        tomorrow_note = (f" Tomorrow: {tomorrow_price}¢/L ({tomorrow_date})."
                         if tomorrow_price else "")
        notes = (
            f"Tier 3 — Local real-time delivery. Regular unleaded, includes all taxes. "
            f"Daily forecast from commodity markets.{tomorrow_note} "
            f"Supply chain: Brent crude (Tier 1) → TCPL pipeline utilization (Tier 2) → "
            f"Toronto pump price (Tier 3). CAD/USD rate amplifies or dampens pass-through. "
            f"Source: stockr.net (Canadian, daily at 11am). "
            f"Warn >150¢/L, Alert >185¢/L."
        )
        return [_ok("Fuel Price — Toronto", today_price, "¢/L",
                    "Stockr.net — daily Toronto pump price", url,
                    today_date, notes)]

    except Exception as e:
        pass  # Fall through to StatsCan fallback

    # ── Fallback: StatsCan Table 18-10-0001-01 — monthly average, Toronto ────
    # Less frequent (monthly) but reliable — official government source.
    # Vector for Toronto regular unleaded retail price (cents/litre).
    STATCAN_URL = "https://www150.statcan.gc.ca/t1/wds/rest/getDataFromVectorsAndLatestNPeriods"
    FUEL_VECTORS = [
        (41692780, "Toronto regular unleaded (v41692780)"),
        (41692781, "Toronto regular unleaded alt (v41692781)"),
    ]
    try:
        payload = [{"vectorId": vid, "latestN": 2} for vid, _ in FUEL_VECTORS]
        r = SESSION.post(STATCAN_URL, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        for item, (vid, label) in zip(data, FUEL_VECTORS):
            if item.get("status") != "SUCCESS":
                continue
            points = item.get("object", {}).get("vectorDataPoint", [])
            if not points:
                continue
            latest = points[-1]
            try:
                val = float(latest["value"])
                # StatsCan reports in dollars/litre — convert to cents
                price_cents = round(val * 100, 1) if val < 5 else round(val, 1)
                if not (80 < price_cents < 300):
                    continue
                ref = latest.get("refPer", "unknown")
                return [_ok("Fuel Price — Toronto", price_cents, "¢/L",
                            f"StatsCan Table 18-10-0001-01 — {label}",
                            STATCAN_URL, ref,
                            f"Monthly average retail price, regular unleaded, Toronto. "
                            f"StatsCan vector v{vid}. Monthly cadence — less current than Stockr. "
                            f"Warn >150¢/L, Alert >185¢/L.")]
            except (ValueError, TypeError):
                continue
    except Exception:
        pass

    return [_err("Fuel Price — Toronto", "Stockr.net / StatsCan 18-10-0001-01",
                 url, "All fuel price sources failed.")]


def fetch_ontario_icu_occupancy():
    """
    Ontario ICU occupancy — data.ontario.ca.
    NOTE: The COVID-era public ICU dataset was discontinued Nov 14, 2024.
    CCSO does not publish public data (PHIPA-restricted, authorized users only).
    This function checks whether the dataset has been reinstated and will
    auto-parse it if so. Otherwise returns a manual placeholder.
    Manual retrieval: PHO Respiratory Virus Tool at
    publichealthontario.ca/en/Data-and-Analysis/Infectious-Disease/Respiratory-Virus-Tool
    (shows ICU and hospital occupancy for respiratory viruses including flu/RSV/COVID).
    """
    # The last known CSV URL — check if it has been resumed
    ICU_CSV = ("https://data.ontario.ca/dataset/1b5ff63f-48a1-4db6-965f-ab6acbab9f29"
               "/resource/c7f2590f-362a-498f-a06c-da127ec41a33/download/icu_beds.csv")
    try:
        r = SESSION.get(ICU_CSV, timeout=TIMEOUT)
        r.raise_for_status()
        reader = csv.DictReader(io.StringIO(r.text))
        rows = list(reader)
        if not rows:
            raise ValueError("Empty CSV")
        # Check if data is current (last row date within 30 days)
        sample_cols = list(rows[0].keys())
        date_col = next((c for c in sample_cols if "date" in c.lower()), None)
        if date_col:
            rows.sort(key=lambda r: r.get(date_col, ""), reverse=True)
            last_date = rows[0].get(date_col, "")
            from datetime import datetime as _dt
            try:
                last_dt = _dt.fromisoformat(last_date[:10])
                age_days = (_dt.today() - last_dt).days
                if age_days > 30:
                    raise ValueError(
                        f"Data stale ({age_days} days old, last update {last_date}). "
                        f"Dataset was discontinued Nov 14 2024 and has not been resumed.")
            except ValueError as ve:
                raise ve
            except TypeError:
                pass
        # Data appears current — parse it
        adult_beds_col = next((c for c in sample_cols if "adult" in c.lower()
                                and "bed" in c.lower()), None)
        adult_occ_col  = next((c for c in sample_cols if "adult" in c.lower()
                                and ("occup" in c.lower() or "patient" in c.lower())), None)
        latest = rows[0]
        ref_date = latest.get(date_col, "unknown") if date_col else "unknown"
        if adult_occ_col and adult_beds_col:
            try:
                occ   = float(latest.get(adult_occ_col, 0) or 0)
                beds  = float(latest.get(adult_beds_col, 0) or 0)
                pct   = round(occ / beds * 100, 1) if beds > 0 else None
                # Sanity check: this dataset tracked COVID-only ICU patients,
                # not total ICU occupancy. Normal Ontario total ICU occupancy
                # is 70-85%. Values below 20% indicate COVID-only counts,
                # not a meaningful total occupancy indicator.
                if pct is not None and pct < 20:
                    raise ValueError(
                        f"Occupancy {pct}% is implausibly low — this dataset "
                        f"tracked COVID-only ICU patients ({int(occ)} of {int(beds)} beds), "
                        f"not total ICU occupancy. Normal Ontario total: 70-85%.")
                return [_ok("Ontario ICU Occupancy", pct or int(occ),
                            "% occupancy" if pct else "patients",
                            "data.ontario.ca — ICU Beds", ICU_CSV, ref_date,
                            f"{int(occ)} patients / {int(beds)} adult ICU beds. "
                            f"Dataset reinstated — verify this represents total "
                            f"(not COVID-only) occupancy before using.")]
            except (ValueError, TypeError):
                pass
        return [_ok("Ontario ICU Occupancy", len(rows), "rows",
                    "data.ontario.ca — ICU Beds", ICU_CSV, ref_date,
                    f"CSV active but column auto-detection failed. "
                    f"Columns: {sample_cols[:8]}. Update fetch_ontario_icu_occupancy().")]
    except Exception:
        pass

    return [_manual("Ontario ICU Occupancy",
                    "Public Health Ontario Respiratory Virus Tool",
                    "The COVID-era data.ontario.ca ICU dataset was discontinued Nov 14, 2024. "
                    "CCSO data is restricted to authorized hospital users (PHIPA). "
                    "Manual retrieval: publichealthontario.ca → Data & Analysis → "
                    "Respiratory Virus Tool → Hospital/ICU tab. "
                    "Will auto-fetch if data.ontario.ca dataset is reinstated.",
                    sector="health")]


def fetch_osb_insolvency():
    """
    OSB Canada — Monthly insolvency statistics.

    FIX v1.4: added explicit check for openpyxl with install instruction.
    If openpyxl not installed, returns a helpful error instead of crashing.
    """
    try:
        import openpyxl
    except ImportError:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", "",
                     "openpyxl not installed. Run: pip install openpyxl\n"
                     "Then re-run the scraper.")]

    CATALOGUE_URL = ("https://open.canada.ca/data/en/api/3/action/package_show"
                     "?id=4444b25a-cd38-46b8-bfb8-15e5d28ba4e7")
    try:
        r = SESSION.get(CATALOGUE_URL, timeout=TIMEOUT)
        r.raise_for_status()
        pkg = r.json().get("result", {})
    except (requests.RequestException, json.JSONDecodeError) as e:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", CATALOGUE_URL, str(e))]

    resources = pkg.get("resources", [])
    xlsx_res = [res for res in resources
                if res.get("format", "").upper() in ("XLSX", "XLS")]
    if not xlsx_res:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", CATALOGUE_URL,
                     f"No XLSX. Available: {list(set(r.get('format','?') for r in resources))}")]

    xlsx_res.sort(key=lambda x: x.get("last_modified") or x.get("created") or "", reverse=True)
    monthly = [x for x in xlsx_res if "monthly" in x.get("name", "").lower()]
    best = monthly[0] if monthly else xlsx_res[0]
    xlsx_url = best.get("url") or best.get("access_url", "")
    if not xlsx_url:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", CATALOGUE_URL,
                     "Resource has no URL")]

    try:
        r = SESSION.get(xlsx_url, timeout=30)
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", xlsx_url, str(e))]

    try:
        wb = openpyxl.load_workbook(io.BytesIO(r.content), data_only=True)
    except Exception as e:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", xlsx_url,
                     f"XLSX open failed: {e}")]

    target_sheet = next(
        (s for s in wb.sheetnames if any(k in s.lower()
         for k in ["consumer","province","monthly","table 2"])),
        max(wb.sheetnames, key=lambda s: wb[s].max_row)
    )
    ws = wb[target_sheet]

    ontario_row = None
    for row in ws.iter_rows():
        for cell in row:
            if cell.value and "ontario" in str(cell.value).lower():
                ontario_row = cell.row
                break
        if ontario_row:
            break

    if not ontario_row:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", xlsx_url,
                     f"Ontario row not found in sheet '{target_sheet}'")]

    latest_val = date_header = None
    for col in range(ws.max_column, 0, -1):
        val = ws.cell(ontario_row, col).value
        if val is not None:
            try:
                latest_val = float(val)
                for rr in range(1, ontario_row):
                    h = ws.cell(rr, col).value
                    if h and any(m in str(h).lower() for m in
                                 ["jan","feb","mar","apr","may","jun",
                                  "jul","aug","sep","oct","nov","dec"]):
                        date_header = str(h)
                        break
                break
            except (ValueError, TypeError):
                continue

    if latest_val is None:
        return [_err("Monthly Bankruptcy Filings", "OSB Canada", xlsx_url,
                     f"No numeric value in Ontario row {ontario_row}")]

    return [_ok("Monthly Bankruptcy Filings", int(latest_val), "filings/month (Ontario)",
                "OSB Canada — open.canada.ca", xlsx_url, date_header or "unknown",
                f"Ontario consumer insolvencies. "
                f"Canada 2025: 140,457 annual (~11,705/month). "
                f"Ontario 2025: 52,838 (~4,403/month).")]


def _enbridge_notices(page):
    """
    (severity, one line) from the operational notices on the page, or (None, "")
    if that section cannot be found. Only notices about gas moving toward Parkway,
    the way into Toronto, count.
    """
    end = page.find("Distribution Service Areas Status")
    start = page.rfind("Operational notice", 0, end if end > 0 else len(page))
    if start < 0:
        return None, ""
    block = page[start:end if end > 0 else len(page)]
    # The colour key after the notices says "Red Firm services impacted". On its first
    # live run (2026-12-27) that was read as part of a notice and raised a false alert.
    block = re.split(r"\bLegend\b", block)[0]
    if "no operational notices at this time" in block.lower():
        return 0, ""
    stamp = re.compile(r"([A-Z][a-z]{2}) (\d{1,2}), (\d{4}),? \d{1,2}:\d{2} [AP]M")
    marks = list(stamp.finditer(block))
    if not marks:
        return None, ""
    worst, line = 0, ""
    for i, m in enumerate(marks):
        body = block[m.end():marks[i + 1].start() if i + 1 < len(marks) else len(block)].lower()
        if not re.search(r"to\s+parkway", body):
            continue
        firm = re.search(r"firm (transportation |transport )?services? (is|are|may be|will be)?\s*"
                         r"(impacted|affected|interrupted|curtailed|reduced)", body)
        sev = 2 if firm else 1
        if sev > worst:
            worst = sev
            line = (f"{'Firm service limits' if firm else 'Limits on interruptible service'} "
                    f"from Dawn to Parkway, posted {m[1]} {int(m[2])}")
    return worst, line


def fetch_enbridge_operational_status():
    """
    Enbridge Gas — Dawn Hub operational status and path constraints.
    Source: enbridgegas.com/storage-transportation/operational-information/operational-status

    Fully validated via Thonny (2026-04-11). Sitecore CMS, static HTML — no JS required.
    Three independent signals parsed; overall severity = max across all three.

    Signal 1 — S&T Notice block (grey-blocks div with <ol>):
      Appears ONLY when Storage & Transportation path constraints are active.
      Contains affected path names (Dawn→Parkway, Kirkwall etc.).
      Severity from notice text: "firm services impacted"=2, "interruptible"=1.
      This is the most important signal for GTA supply resilience.

    Signal 2 — ug-banner class on distribution area summary rows:
      ug-banner-success → green (0), ug-banner-warning → yellow (1),
      ug-banner-danger  → red (2).

    Signal 3 — td.traffic-signal colour class in distributionServiceArea table:
      4-day outlook for regional distribution areas (Sudbury-Timmins etc.).
      CSS class directly on <td>: green / yellow / red.
      76 path-days typical (19 areas × 4 days) when all-clear.
    """
    URL    = ("https://www.enbridgegas.com/storage-transportation/"
              "operational-information/operational-status")
    SOURCE = "Enbridge Gas — operational-status"

    try:
        r = SESSION.get(URL, timeout=TIMEOUT,
                        headers={"User-Agent": "Mozilla/5.0 TII-Scraper/2.10",
                                 "Accept": "text/html,application/xhtml+xml"})
        r.raise_for_status()
    except requests.RequestException as e:
        return [_err("Enbridge Dawn System Status", SOURCE, URL, str(e))]

    try:
        soup = BeautifulSoup(r.content, "html.parser")
        severity = 0
        signals  = []

        # ── Signal 1: S&T notice block ────────────────────────────────────────
        notice_paths = []
        notice_sev   = 0
        for div in soup.find_all("div", class_=lambda c: c and "grey-blocks" in c):
            ol = div.find("ol")
            if not ol:
                continue
            items = [li.get_text(" ", strip=True) for li in ol.find_all("li")]
            if not items:
                continue
            notice_paths = items
            full_text = div.get_text(" ", strip=True).lower()
            if "firm services impacted" in full_text:
                notice_sev = 2
            elif "interruptible" in full_text:
                notice_sev = 1
            else:
                notice_sev = 1  # any active notice = at least warn
            break

        if notice_paths:
            severity = max(severity, notice_sev)
            signals.append(f"S&T notice (sev={notice_sev}): "
                           + "; ".join(notice_paths[:3]))

        # ── Signal 2: ug-banner class variants ───────────────────────────────
        banner_sev = 0
        for td in soup.find_all("td", class_=lambda c: c and "ug-banner" in c):
            cls = td.get("class", [])
            if "ug-banner-danger"  in cls: banner_sev = max(banner_sev, 2)
            if "ug-banner-warning" in cls: banner_sev = max(banner_sev, 1)
        if banner_sev > 0:
            severity = max(severity, banner_sev)
            signals.append(f"Banner signal sev={banner_sev}")

        # ── Signal 3: td.traffic-signal colour class ──────────────────────────
        signal_tds   = soup.find_all("td", class_="traffic-signal")
        red_count    = sum(1 for td in signal_tds if "red"    in td.get("class", []))
        yellow_count = sum(1 for td in signal_tds if "yellow" in td.get("class", []))
        green_count  = sum(1 for td in signal_tds if "green"  in td.get("class", []))
        total_paths  = red_count + yellow_count + green_count

        td_sev = 2 if red_count else (1 if yellow_count else 0)
        if td_sev > 0:
            severity = max(severity, td_sev)
            signals.append(f"Traffic signal TDs sev={td_sev} "
                           f"({green_count}G/{yellow_count}Y/{red_count}R)")
        elif total_paths > 0:
            signals.append(f"Traffic signal TDs: {total_paths} all-green")

        # ── Signal 4: operational notices (added 2026-12-27) ─────────────────
        # Limits on the Dawn-to-Parkway path are posted here, not in the table above.
        # The old search never matched them, so the board said "no limits" while a
        # pressure restriction posted December 1, 2026 was in force.
        page = soup.get_text(" ", strip=True)
        note_sev, note_text = _enbridge_notices(page)
        if note_sev is None:
            return [_err("Enbridge Dawn System Status", SOURCE, URL,
                         "Could not find the operational notices section, so limits cannot be ruled out.")]
        if note_sev > 0:
            severity = max(severity, note_sev)
            signals.append(note_text)

        # ── Sanity check ─────────────────────────────────────────────────────
        if total_paths == 0 and not notice_paths and banner_sev == 0 and note_sev == 0:
            return [_manual(
                "Enbridge Dawn System Status", SOURCE,
                "Page returned no parseable status data — possible structure change. "
                f"Manual check: {URL} "
                "States: Green=No constraints, Yellow=Interruptible impacted, "
                "Red=Firm services impacted. Key path: Dawn→Parkway (GTA supply).",
                sector="energy"
            )]

        # ── Last updated ──────────────────────────────────────────────────────
        page_text  = soup.get_text(" ", strip=True)
        date_match = re.search(
            r"Last Updated[:\s]+([A-Za-z]+ \d{1,2},?\s*\d{4})", page_text)
        last_updated = date_match.group(1) if date_match else "unknown"

        # ── Build result ──────────────────────────────────────────────────────
        sev_labels = [
            "No capacity constraints on all monitored paths.",
            "Interruptible services potentially impacted on one or more paths.",
            "Firm services impacted — active constraint on one or more paths.",
        ]
        path_note = (f"Affected S&T paths: {'; '.join(notice_paths)} "
                     if notice_paths else "")
        dist_note = (f"Distribution areas: {green_count}G/{yellow_count}Y/{red_count}R "
                     f"across {total_paths} path-days (4-day outlook). "
                     if total_paths else "")

        notes = (
            f"Enbridge Dawn: {sev_labels[severity]} "
            f"{path_note}{dist_note}"
            f"Last updated: {last_updated}. "
            f"Key S&T paths for GTA supply: Dawn\u2192Parkway (primary corridor), "
            f"Dawn\u2192Kirkwall, Kirkwall\u2192Parkway. "
            f"States: Green=No constraints, Yellow=Interruptible impacted, "
            f"Red=Firm services impacted. "
            f"Signals: {'; '.join(signals) if signals else 'all clear'}."
        )

        result = _ok("Enbridge Dawn System Status", severity, "",
                     SOURCE, URL, str(date.today()), notes)
        result["notices_read"] = True
        if note_text:
            result["display"] = note_text
        if severity == 2:
            result["status"] = "alert"
            result["threshold_note"] = ("Firm services impacted on Dawn system — "
                                        "GTA gas supply constraint active")
        elif severity == 1:
            result["status"] = "warn"
            result["threshold_note"] = ("Interruptible services potentially impacted "
                                        "on Dawn system")
        return [result]

    except Exception as e:
        return [_err("Enbridge Dawn System Status", SOURCE, URL, str(e))]

def fetch_dawn_storage_level():
    """
    Dawn + Tecumseh gas storage level — aggregate Ontario underground storage.

    Source: enbridgegas.com/storage-transportation/operational-information/storage-reporting
    Published twice monthly. Page contains static HTML tables — no JS rendering required.

    Confirmed table structure (validated via Thonny 2026-04-11):
      - Tables 1 & 4: Design Capacity (static reference — ignored)
      - Tables 2 & 5: Inventory period 1 (older)  ← deduplicated
      - Tables 3 & 6: Inventory period 2 (recent)  ← most recent
      Tables are duplicated (desktop + mobile layout). Deduplicated by value.

    Working capacity confirmed: 314.8 PJ (Dawn 186.9 + Tecumseh 128.3 PJ working gas).
    Unit: PJ (petajoules). Conversion: 1 PJ = 0.9478 Bcf (≈ 0.948).

    Seasonal thresholds:
      Injection season (Apr–Sep): post-winter withdrawal, low levels are normal.
        Warn:  < 63 PJ (< 20% capacity) — unusually low even for spring
        Alert: < 32 PJ (< 10% capacity) — emergency depletion
      Withdrawal season (Oct–Mar): pre/during winter, buffer is critical.
        Warn:  < 142 PJ (< 45% capacity) — reduced winter buffer
        Alert: <  94 PJ (< 30% capacity) — critical supply risk for Ontario

    StatsCan vectors v65201762 and v65201768 are DEAD (404) as of 2026-04-11.
    This function uses direct page scrape only. No StatsCan fallback.
    """
    URL = ("https://www.enbridgegas.com/storage-transportation/"
           "operational-information/storage-reporting")
    SOURCE = "Enbridge Gas Storage Inventory Report"
    WORKING_CAPACITY_PJ = 314.8   # Dawn 186.9 + Tecumseh 128.3 PJ

    try:
        r = SESSION.get(URL, timeout=TIMEOUT,
                        headers={"User-Agent": "Mozilla/5.0 TII-Scraper/2.10"})
        r.raise_for_status()
        soup = BeautifulSoup(r.content, "html.parser")

        # ── Find inventory tables only ────────────────────────────────────────
        # Target: tables whose header row contains "Working Storage Inventory"
        # Skip: Design Capacity tables (header contains "Working Gas Capacity")
        inventory_values_pj = []
        for table in soup.find_all("table"):
            header_row = table.find("tr")
            if not header_row:
                continue
            header_text = header_row.get_text(" ", strip=True)
            if "Working Storage Inventory" not in header_text:
                continue  # skip design capacity tables

            # Find the Total row
            for row in table.find_all("tr")[1:]:
                cells = [c.get_text(strip=True) for c in row.find_all(["th", "td"])]
                if not cells or cells[0].strip().lower() != "total":
                    continue
                if len(cells) < 2:
                    continue
                try:
                    val_pj = float(cells[1].replace(",", "").strip())
                    if 5 < val_pj < 400:   # plausible PJ range for Ontario storage
                        inventory_values_pj.append(val_pj)
                except (ValueError, IndexError):
                    continue

        if not inventory_values_pj:
            return [_manual(
                "Dawn Hub Gas Storage (Ontario)",
                SOURCE,
                f"Could not parse inventory tables from {URL} — "
                "page structure may have changed. "
                "Manual check: enbridgegas.com storage-reporting page. "
                "Working capacity: 314.8 PJ (Dawn + Tecumseh).",
                sector="energy"
            )]

        # Deduplicate (page duplicates tables for desktop + mobile)
        seen = set()
        unique_pj = []
        for v in inventory_values_pj:
            if v not in seen:
                seen.add(v)
                unique_pj.append(v)

        # Most recent = last unique value (tables appear in chronological order)
        most_recent_pj = unique_pj[-1]
        val_bcf = round(most_recent_pj * 0.9478, 1)
        pct_working = round(most_recent_pj / WORKING_CAPACITY_PJ * 100, 1)

        # ── Seasonal thresholds ───────────────────────────────────────────────
        month = date.today().month
        is_injection = 4 <= month <= 9   # Apr–Sep

        if is_injection:
            warn_pj, alert_pj = 63.0, 32.0
            season_note = "injection season (Apr–Sep) — post-winter refill underway"
        else:
            warn_pj, alert_pj = 142.0, 94.0
            season_note = "withdrawal season (Oct–Mar) — winter supply buffer critical"

        # Represent older period if two unique values found
        prev_note = ""
        if len(unique_pj) >= 2:
            prev_pj  = unique_pj[-2]
            prev_bcf = round(prev_pj * 0.9478, 1)
            delta    = round(most_recent_pj - prev_pj, 1)
            direction = "▲ injecting" if delta > 0 else "▼ withdrawing" if delta < 0 else "→ flat"
            prev_note = (f"Previous period: {prev_pj:.0f} PJ ({prev_bcf} Bcf). "
                         f"Change: {delta:+.0f} PJ ({direction}). ")

        notes = (
            f"Dawn + Tecumseh working storage: {most_recent_pj:.0f} PJ "
            f"({val_bcf} Bcf, {pct_working}% of {WORKING_CAPACITY_PJ:.0f} PJ working capacity). "
            f"{prev_note}"
            f"Season: {season_note}. "
            f"Thresholds — Warn: <{warn_pj:.0f} PJ, Alert: <{alert_pj:.0f} PJ. "
            f"Ontario gas supply chain: Brent crude (Tier 1) → TCPL pipelines (Tier 2) → "
            f"Dawn storage + Enbridge distribution (Tier 2) → GTA consumers (Tier 3). "
            f"Dawn is Canada's largest integrated underground storage facility (~33 pools). "
            f"Published twice monthly. Source: {URL}"
        )

        result = _ok("Dawn Hub Gas Storage (Ontario)", most_recent_pj, "PJ",
                     SOURCE, URL, str(date.today()), notes)

        if most_recent_pj <= alert_pj:
            result["status"] = "alert"
            result["threshold_note"] = (
                f"Storage critically low — {most_recent_pj:.0f} PJ "
                f"({pct_working}% capacity, {season_note})")
        elif most_recent_pj <= warn_pj:
            result["status"] = "warn"
            result["threshold_note"] = (
                f"Storage below seasonal warn threshold — {most_recent_pj:.0f} PJ "
                f"({pct_working}% capacity, {season_note})")

        return [result]

    except Exception as e:
        return [_err("Dawn Hub Gas Storage (Ontario)", SOURCE, URL, str(e))]




def get_manual_placeholders():
    return [
        _manual("Toronto Hydro Active Outages",
                "Toronto Hydro Outage Map (KUBRA StormCenter)",
                "KUBRA StormCenter API confirmed but data endpoints require auth. "
                "IDs confirmed: instanceId=c3ecf8d4-47fb-4846-9070-70cb83d5368d, "
                "viewId=b7626c3d-feea-40d6-ae65-944aa67ffeea. "
                "Manual: outagemap.torontohydro.com — updated every 10 min. "
                "Watch for: >1,000 customers affected = significant event, "
                ">10,000 = major event requiring public communication.",
                sector="energy"),
        _manual("Grid Reserve Margin", "IESO Reliability Outlook (quarterly PDF)",
                "ieso.ca → Planning and Forecasting → Reliability Outlook → latest PDF. "
                "Find 'Reserve Above Requirement' figure. Update quarterly.",
                sector="energy"),
        _manual("WWTP ECA Compliance", "City of Toronto WWTP Annual Reports (annual PDF)",
                "toronto.ca WWTP reports → download all 4 plant PDFs (~March 31). "
                "Section B = ECA compliance table.",
                sector="water"),
        _manual("O-Neg Blood Supply", "Canadian Blood Services",
                "No public API. blood.ca for status. Contact media@blood.ca.",
                sector="health"),
        _manual("Food Bank Demand Index", "Daily Bread Food Bank (quarterly PDF)",
                "dailybread.ca/research-and-advocacy/ → quarterly reports.",
                sector="food"),
        _manual("LTB Eviction Filings", "LTB Quarterly Statistics PDF",
                "tribunalsontario.ca/ltb/resources/ → Statistics PDF.",
                sector="financial"),
        _manual("Lake Ontario Source Quality", "Toronto Water Source Monitoring Reports",
                "toronto.ca/services-payments/water-environment/water-treatment/"
                "drinking-water-quality-monitoring-reports/",
                sector="water"),
        _manual("Port of Montreal Container Dwell Time",
                "Port of Montreal — Year in Review (annual PDF)",
                "Dwell time published annually in Year in Review report. "
                "port-montreal.com/en/trading-with-the-world-YYYY "
                "2023 import-rail dwell: 3.7 days. No free real-time API. "
                "TEU throughput now automated via fetch_port_of_montreal().",
                sector="transport_logistics"),
        _manual("TPS Counter-Terrorism Posture",
                "Toronto Police Service — CTSU announcements",
                "Manual update required. Scale: 0=CTSU established, standard intel ops; "
                "1=Task Force Guardian active, high-visibility armed deployments at key sites; "
                "2=Active incident response or elevated threat advisory. "
                "Current status (Mar 24 2026): 1 — Task Force Guardian launched, armed officers "
                "deployed at places of worship, tourist hubs, critical infrastructure. "
                "Source: tps.ca/media-centre/news-releases/65502/ "
                "Update when TPS issues new operational announcements.",
                sector="public_safety"),
        _manual("Task Force Guardian Deployments (YTD)",
                "Toronto Police Service — Task Force Guardian",
                "Manual update required. Count of discrete Task Force Guardian activations "
                "year-to-date. Used for annual trend analysis — rising count = escalating or "
                "sustained threat environment; declining count = normalization. "
                "Current value (Mar 2026): 1 (initial deployment, Mar 24 2026). "
                "Increment when TPS announces new or expanded deployments. "
                "Reset to 0 each January 1. "
                "Source: tps.ca/media-centre/",
                sector="public_safety"),
    ]

# ══════════════════════════════════════════════════════════════════════════════
# PUBLIC SAFETY & COST
# ══════════════════════════════════════════════════════════════════════════════

def fetch_tps_personnel():
    """TPS Personnel by Rank — annual, most recent complete year.
    Source: Toronto Police ASR via Toronto Open Data CKAN
    Returns: sworn officer count + YoY change, civilian count.
    Data lag: ~1 year (2023 is most recent as of March 2026).
    """
    url = (
        "https://ckan0.cf.opendata.inter.prod-toronto.ca/dataset/"
        "7a49eead-1152-4218-999b-cb8143f443fb/resource/"
        "d6f5f6fc-bffb-4008-b52b-68e79cf0cd08/download/personnel-by-rank.csv"
    )
    try:
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
        r.raise_for_status()
        rows = list(csv.DictReader(io.StringIO(r.text)))

        by_year = defaultdict(lambda: defaultdict(int))
        for row in rows:
            try:
                count = int(row["COUNT_"].replace(",", ""))
                by_year[row["YEAR"]][row["RANK"]] += count
            except Exception:
                pass

        years = sorted(by_year.keys())
        if not years:
            raise ValueError("No data rows parsed")

        latest = years[-1]
        prev = years[-2] if len(years) >= 2 else None

        u = by_year[latest]["Uniform"]
        c = by_year[latest]["Civilian"]
        o = by_year[latest].get("Other Staff", 0)
        total = u + c + o
        sworn_pct = round(u / total * 100, 1) if total > 0 else None
        yoy = (u - by_year[prev]["Uniform"]) if prev else None
        yoy_str = f"YoY: {'+' if yoy >= 0 else ''}{yoy} vs {prev}" if yoy is not None else None

        return [
            {
                "indicator": "TPS Sworn Officers",
                "value": u,
                "unit": "officers",
                "data_date": latest,
                "context": yoy_str,
                "source": "Toronto Police ASR — Personnel by Rank",
                "notes": (
                    f"Total TPS strength {total:,} ({sworn_pct}% sworn). "
                    f"Includes {c:,} civilian staff. Data lag: ~1 year."
                ),
                "sector": "public_safety",
                "status": "ok",
            },
            {
                "indicator": "TPS Civilian Staff",
                "value": c,
                "unit": "staff",
                "data_date": latest,
                "context": f"{o} 'Other Staff' (auxiliary, cadets, crossing guards) not included",
                "source": "Toronto Police ASR — Personnel by Rank",
                "notes": "Civilian staff includes administrative, IT, communications, legal support.",
                "sector": "public_safety",
                "status": "ok",
            },
        ]
    except Exception as e:
        return [_err("TPS Sworn Officers", "Toronto Police ASR", url, str(e))]


def fetch_tps_staffing_by_command():
    """TPS Staffing by Command — approved vs actual fill rate + CSC/SOC split.
    Source: Toronto Police via Toronto Open Data CKAN
    Most recent year with both Approved + Actual = 2023 (2024 approved-only).
    Returns: fill rate %, raw gap vs authorized, CSC% of uniform, SOC% of uniform.
    """
    url = (
        "https://ckan0.cf.opendata.inter.prod-toronto.ca/dataset/"
        "a6c63920-58d5-4183-912b-5b9c490b681b/resource/"
        "ec24e8cb-e727-459d-a2f1-f2e7d2206e2a/download/tps-staffing-by-command.csv"
    )
    try:
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
        r.raise_for_status()
        rows = list(csv.DictReader(io.StringIO(r.text)))

        # Find most recent year with BOTH Approved and Actual staffing data
        year_metrics = defaultdict(set)
        for row in rows:
            if row["Organizational_Entity"] == "1 - Toronto Police Service":
                year_metrics[row["Year"]].add(row["Type_of_Metric"])

        complete_years = sorted([
            y for y, metrics in year_metrics.items()
            if "Approved Staffing" in metrics and "Actual Staffing" in metrics
        ])
        if not complete_years:
            raise ValueError("No year found with both Approved and Actual staffing")

        latest = complete_years[-1]

        approved_total = 0
        actual_total = 0
        cmd_actual_uniform = defaultdict(int)

        for row in rows:
            if row["Year"] != latest:
                continue
            if row["Organizational_Entity"] != "1 - Toronto Police Service":
                continue
            if row["Category"] != "Uniform":
                continue
            try:
                count = int(str(row["Count_"]).replace(",", "")) if str(row["Count_"]).strip() else 0
            except Exception:
                count = 0
            if row["Type_of_Metric"] == "Approved Staffing":
                approved_total += count
            elif row["Type_of_Metric"] == "Actual Staffing":
                actual_total += count
                cmd_actual_uniform[row["Command_Name"]] += count

        if approved_total == 0:
            raise ValueError(f"No approved staffing data found for {latest}")

        fill_pct = round(actual_total / approved_total * 100, 1)
        gap = actual_total - approved_total
        gap_str = f"{'+' if gap >= 0 else ''}{gap} vs {approved_total:,} authorized"

        csc = cmd_actual_uniform.get("Community Safety Command", 0)
        soc = cmd_actual_uniform.get("Specialized Operations Command", 0)
        csc_pct = round(csc / actual_total * 100, 1) if actual_total > 0 else None
        soc_pct = round(soc / actual_total * 100, 1) if actual_total > 0 else None

        return [
            {
                "indicator": "TPS Uniform Fill Rate",
                "value": fill_pct,
                "unit": "%",
                "data_date": latest,
                "context": gap_str,
                "source": "Toronto Police Staffing by Command",
                "notes": (
                    f"Actual {actual_total:,} uniform officers vs {approved_total:,} authorized. "
                    f">100% means staffed above authorized complement. Data lag: ~1 year."
                ),
                "sector": "public_safety",
                "status": "ok",
            },
            {
                "indicator": "TPS Community Safety Command Share",
                "value": csc_pct,
                "unit": "% of uniform",
                "data_date": latest,
                "context": f"{csc:,} of {actual_total:,} uniform officers",
                "source": "Toronto Police Staffing by Command",
                "notes": (
                    "Community Safety Command covers divisional policing (neighbourhood officers). "
                    "Declining share since 2016 (76.6% → 68.8%). Data lag: ~1 year."
                ),
                "sector": "public_safety",
                "status": "ok",
            },
            {
                "indicator": "TPS Specialized Operations Command Share",
                "value": soc_pct,
                "unit": "% of uniform",
                "data_date": latest,
                "context": f"{soc:,} of {actual_total:,} uniform officers",
                "source": "Toronto Police Staffing by Command",
                "notes": (
                    "Specialized Operations Command includes Emergency Task Force, "
                    "Intelligence, Guns & Gangs, Major Crime. "
                    "Rising share since 2016 (~14% → 19%). Data lag: ~1 year."
                ),
                "sector": "public_safety",
                "status": "ok",
            },
        ]
    except Exception as e:
        return [_err("TPS Uniform Fill Rate", "Toronto Police Staffing by Command", url, str(e))]


# ORCHESTRATOR
# ══════════════════════════════════════════════════════════════════════════════

SECTOR_SCRAPERS = {
    "energy":      [fetch_ieso_notices, fetch_ieso_generation_mix, fetch_ieso_ontario_demand,
                    fetch_tcpl_mainline, fetch_brent_crude,
                    fetch_enbridge_operational_status, fetch_dawn_storage_level,
                    fetch_toronto_fuel_price],
    "water":       [fetch_active_water_outages, fetch_toronto_boil_advisories],
    "health":      [fetch_ontario_er_capacity, fetch_phac_wastewater, fetch_mpox_cases, fetch_care_outbreaks,
                    fetch_ontario_icu_occupancy, fetch_toronto_shelter],
    "food":        [fetch_statcan_cpi],
    "transport_logistics": [fetch_pearson_notams, fetch_ttc_ridership,
                             fetch_ttc_service_status,
                             fetch_go_transit_status, fetch_via_rail_status,
                             fetch_freight_rail_labour_risk,
                             fetch_port_of_montreal],
    "environment": [fetch_toronto_aqhi],
    "financial":   [fetch_bank_of_canada_rate, fetch_cad_usd_rate,
                    fetch_toronto_unemployment,
                    fetch_trreb_market, fetch_osb_insolvency],
    "public_safety": [fetch_tps_personnel, fetch_tps_staffing_by_command],
}


def check_network_connectivity():
    import socket
    hosts = {
        "weather.gc.ca":                           "AQHI",
        "reports-public.ieso.ca":                  "IESO Generation",
        "www.ieso.ca":                             "IESO Demand",
        "www150.statcan.gc.ca":                    "StatsCan",
        "ckan0.cf.opendata.inter.prod-toronto.ca": "Toronto Open Data",
        "data.ontario.ca":                         "Ontario ER data",
        "health-infobase.canada.ca":               "PHAC Wastewater",
        "www.bankofcanada.ca":                     "Bank of Canada",
        "stooq.com":                               "Brent Crude (Stooq)",
        "stockr.net":                              "Toronto fuel price (Stockr)",
        "ontario.ca":                              "Ontario fuel prices",
        "services3.arcgis.com":                   "Toronto Water outages (ArcGIS)",
        "outagemap.torontohydro.com":              "Toronto Hydro outage map",
        "trreb.ca":                                "TRREB housing market",
        "www.cer-rec.gc.ca":                        "CER TransCanada Mainline data",
        "www.gotransit.com":                        "GO Transit service alerts",
        "www.ttc.ca":                               "TTC service advisories",
        "alerts.ttc.ca":                            "TTC live alerts API",
        "www.viarail.ca":                           "VIA Rail corridor status",
        "www.cn.ca":                                "CN Rail labour risk",
        "www.cpkcr.com":                            "CPKC labour risk",
        "plan.navcanada.ca":                        "NAV Canada NOTAM feed",
        "www150.statcan.gc.ca":                    "StatsCan (CPI, unemployment, gas)",
        "open.canada.ca":                          "OSB Insolvency",
    }
    print("\n  NETWORK CONNECTIVITY PRE-CHECK\n  " + "-"*54)
    reachable = {}
    for host, label in hosts.items():
        try:
            import socket as _sock
            _sock.setdefaulttimeout(5)
            _sock.getaddrinfo(host, 443)
            print(f"  ✅ {host:<52} {label}")
            reachable[host] = True
        except Exception:
            print(f"  ❌ {host:<52} {label}  ← UNREACHABLE")
            reachable[host] = False
    blocked = [h for h, ok in reachable.items() if not ok]
    if blocked:
        print(f"\n  ⚠  {len(blocked)}/{len(hosts)} unreachable. Check network/VPN.\n")
    else:
        print(f"\n  ✅ All {len(hosts)} hosts reachable\n")
    return reachable

def run_all_scrapers(sector_filter=None, dry_run=False, skip_connectivity_check=False,
                     print_generators=False):
    results, unanswered = [], []
    NO_ANSWER = re.compile(r"Max retries|timed out|timeout|Connection|50\d Server", re.I)
    if not skip_connectivity_check:
        check_network_connectivity()

    for sector in ([sector_filter] if sector_filter else list(SECTOR_SCRAPERS.keys())):
        print(f"\n{'='*60}\n  SECTOR: {sector.upper()}\n{'='*60}")
        for fn in SECTOR_SCRAPERS.get(sector, []):
            print(f"  → {fn.__name__}...", end=" ", flush=True)
            try:
                items = fn()
                for item in items:
                    item["sector"] = sector   # stamp sector so dashboard doesn't need inferSector
                    apply_thresholds(item)
                    s, v, u, n = (item.get(k) for k in ["status","value","unit","indicator"])
                    tn = item.get("threshold_note","")
                    if s == "alert":    print(f"\n     🚨 {n}: {v} {u or ''} — {tn}")
                    elif s == "warn":   print(f"\n     ⚠️  {n}: {v} {u or ''} — {tn}")
                    elif s == "ok":     print(f"\n     ✅ {n}: {v} {u or ''}")
                    elif s == "manual": print(f"\n     📋 {n}: requires manual retrieval")
                    else:               print(f"\n     ❌ {n}: {item.get('notes','')[:100]}")
                results.extend(items)
            except Exception as e:
                import traceback
                print(f"\n     💥 EXCEPTION: {e}")
                traceback.print_exc()
                results.append(_err(fn.__name__, "unknown", "unknown", str(e)))
                items = []
            if any(i.get("status") == "error" and NO_ANSWER.search(i.get("notes", "")) for i in items):
                unanswered.append((fn, sector, [i["indicator"] for i in items]))

    # Sites that did not answer get one more try after a pause. On 2026-12-27 four
    # federal sites timed out in the same run and were fine an hour earlier.
    if unanswered and not dry_run:
        print(f"\n  {len(unanswered)} source(s) did not answer. Trying again in 2 minutes.")
        time.sleep(120)
        for fn, sector, names in unanswered:
            try:
                items = fn()
            except Exception as e:
                print(f"  Second try of {fn.__name__} failed: {e}")
                continue
            if all(i.get("status") == "error" for i in items):
                continue
            for item in items:
                item["sector"] = sector
                apply_thresholds(item)
            results = [r for r in results if r["indicator"] not in names] + items
            print(f"  Second try of {fn.__name__} worked")

    print(f"\n{'='*60}\n  MANUAL-ONLY SOURCES\n{'='*60}")
    manual = get_manual_placeholders()
    for m in manual:
        print(f"  📋 {m['indicator']}: {m['source']}")
    results.extend(manual)

    results = tii_checks.apply_manual(results)
    problems = tii_checks.flag_stuck(results)
    for p in problems:
        print(f"  🧊 {p['indicator']}: withdrawn, {p['reason']}")

    # If a source is down, keep its last good reading for a while, clearly marked
    results, held, lost = tii_checks.hold_last(results)
    for r in held:
        print(f"  ⏸  {r['indicator']}: source not answering, showing the reading from {r['held_from'][:10]}")

    # A new alert has to be seen twice before it shows as one
    second = {"Air Quality (AQHI)": fetch_toronto_aqhi, "TTC Subway Service Status": fetch_ttc_service_status,
              "Pearson Weather Impact": fetch_pearson_notams, "Boil Water Advisories": fetch_toronto_boil_advisories,
              "Grid Operator Notices": fetch_ieso_notices}
    def read_again(name):
        time.sleep(60)
        try:
            items = second[name]()
        except Exception as e:
            print(f"  Second check of {name} failed: {e}")
            return None
        for item in items:
            apply_thresholds(item)
        return next((i for i in items if i["indicator"] == name), None)
    look = tii_checks.confirm_alerts(results, read_again)

    ok    = sum(1 for r in results if r.get("status") == "ok")
    warn  = sum(1 for r in results if r.get("status") == "warn")
    alert = sum(1 for r in results if r.get("status") == "alert")
    err   = sum(1 for r in results if r.get("status") == "error")
    man   = sum(1 for r in results if r.get("status") == "manual")
    print(f"\n{'='*60}\n  SUMMARY: {ok} ok | {warn} warn | {alert} alert | {err} errors | {man} manual\n{'='*60}")

    # ── Per-generator detail output ──────────────────────────────────────────
    if _IESO_GENERATOR_CACHE:
        gens = _IESO_GENERATOR_CACHE.get("generators", [])
        hour = _IESO_GENERATOR_CACHE.get("hour", "?")
        count = len(gens)

        if print_generators:
            print(f"\n{'='*60}")
            print(f"  ONTARIO GRID — {count} GENERATORS  (Hour {hour})")
            print(f"{'='*60}")
            # Group by fuel for readability
            by_fuel = defaultdict(list)
            for g in gens:
                by_fuel[g["fuel"]].append(g)
            for fuel in sorted(by_fuel):
                fuel_mw = sum(g["output_mw"] or 0 for g in by_fuel[fuel])
                print(f"\n  ── {fuel} ({len(by_fuel[fuel])} units, {fuel_mw:.0f} MW total) ──")
                for g in sorted(by_fuel[fuel],
                                key=lambda x: x["output_mw"] if x["output_mw"] is not None else -1,
                                reverse=True):
                    mw_str  = f"{g['output_mw']:>8.1f} MW" if g['output_mw'] is not None else "       N/A"
                    cap_str = f"/ {g['capacity_mw']:.1f} cap" if g['capacity_mw'] else ""
                    print(f"    {g['name']:<45} {mw_str} {cap_str}")

    if not dry_run:
        today_str = date.today().strftime("%Y%m%d")
        output = {"run_timestamp": datetime.utcnow().isoformat() + "Z",
                  "run_date": str(date.today()), "sector_filter": sector_filter,
                  "totals": {"ok": ok, "warn": warn, "alert": alert,
                             "error": err, "manual": man},
                  "results": results}
        if _IESO_GENERATOR_CACHE:
            output["ieso_generators"] = _IESO_GENERATOR_CACHE
        for path in [f"tii_data_{today_str}.json", "tii_data_latest.json"]:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(output, f, indent=2, ensure_ascii=False)
            gen_note = (f", {len(_IESO_GENERATOR_CACHE.get('generators', []))} generators"
                        if _IESO_GENERATOR_CACHE else "")
            print(f"  Output written to: {path}{gen_note}")
        tii_checks.write_history(get=SESSION.get)
        tii_checks.write_health(results, problems, look=look + lost, held=held)
        try:
            tii_hourly.update(SESSION.get)
        except Exception as e:       # the day-by-day page must never stop the board itself
            print(f"  Hourly file not updated: {e}")
        try:
            tii_alerts.update(results)
        except Exception as e:       # following must never stop the board itself
            print(f"  Alert feeds not updated: {e}")

    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="TII Data Scraper v2.10",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
INSTALL:  pip install requests beautifulsoup4 openpyxl
          (lxml optional — no longer required for IESO XML)

USAGE:    python tii_scraper.py                        # run all
          python tii_scraper.py --check-network        # network check only
          python tii_scraper.py --sector energy        # one sector
          python tii_scraper.py --dry-run              # print, no JSON
          python tii_scraper.py --no-connectivity-check # faster
          python tii_scraper.py --generators           # print per-generator detail to console

OUTPUT FILES (written each run):
          tii_data_YYYYMMDD.json   — all TII indicators + generator detail (single file)
          tii_data_latest.json     — same, always overwritten
          JSON structure: { run_timestamp, results: [...], ieso_generators: { generators: [...] } }
        """)
    parser.add_argument("--sector", choices=list(SECTOR_SCRAPERS.keys()), default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--check-network", action="store_true")
    parser.add_argument("--no-connectivity-check", action="store_true")
    parser.add_argument("--generators", action="store_true",
                        help="Print per-generator breakdown to console after run")
    args = parser.parse_args()
    if args.check_network:
        check_network_connectivity(); sys.exit(0)
    run_all_scrapers(sector_filter=args.sector, dry_run=args.dry_run,
                     skip_connectivity_check=args.no_connectivity_check,
                     print_generators=args.generators)
