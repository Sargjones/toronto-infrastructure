"""
tii_alerts.py - lets people follow the board. Run by tii_scraper.py after every scrape.

Keeps alerts.json, a log of every change of level, and writes RSS feeds from it:
  feeds/red.xml            anything that turns red, or stops being red
  feeds/<sector>.xml       the same, for one sector
  feeds/<reading>.xml      every change of level for one reading
A file is only rewritten when its content changes.
"""
import json
import os
import re
from datetime import datetime
from email.utils import format_datetime
from datetime import timezone
from xml.sax.saxutils import escape

SITE = "https://data.criticalto.ca/"
KEEP = 400
SECTORS = {"energy": "Energy", "water": "Water", "health": "Health", "food": "Food and prices",
           "transport_logistics": "Transport", "environment": "Air", "financial": "Money and housing",
           "public_safety": "Public safety"}
LEVEL = {"alert": "Red", "warn": "Watch", "ok": "Normal"}
# These move between Normal and Watch most days, so only red is sent for them.
RED_ONLY = {"TTC Subway Service Status", "Pearson Weather Impact", "Air Quality (AQHI)",
            "Active Water Outages", "Active Watermain Breaks"}
# These have no red or watch level, so there is nothing to follow. Take one out when it gets a threshold.
NO_LEVELS = {"Total Generation (MW)", "Nuclear Output (MW)", "Hydro Output (MW)", "Wind Output (MW)",
             "Solar Output (MW)", "Biofuel Output (MW)", "Ontario Demand (MW)", "Active Outbreaks in Care Settings",
             "Shelter System Capacity", "Bank of Canada Policy Rate", "TRREB Average Selling Price",
             "TPS Sworn Officers", "TPS Civilian Staff", "TPS Uniform Fill Rate",
             "TPS Community Safety Command Share", "TPS Specialized Operations Command Share"}
WATCH_ONLY = {"Mpox Cases", "Gas Output (MW)"}
# The same plain names the board uses.
NAMES = {
    "Total Generation (MW)": "Power generated",
    "Nuclear Output (MW)": "Nuclear",
    "Hydro Output (MW)": "Hydro",
    "Gas Output (MW)": "Natural gas",
    "Grid Operator Notices": "Grid emergency notices",
    "Wind Output (MW)": "Wind",
    "Solar Output (MW)": "Solar",
    "Biofuel Output (MW)": "Biofuel",
    "Ontario Demand (MW)": "Demand right now",
    "Peak Demand Index": "Share of peak demand",
    "TCPL Parkway Receipts (GTA supply)": "Gas from Dawn at Parkway",
    "TCPL Northern Ontario Line": "Gas pipeline across the north",
    "Brent Crude Price": "Brent crude",
    "Enbridge Dawn System Status": "Gas delivery from Dawn",
    "Dawn Hub Gas Storage (Ontario)": "Gas in storage",
    "Fuel Price — Toronto": "Gas at the pump",
    "Active Water Outages": "Water outages",
    "Active Watermain Breaks": "Emergency repairs",
    "Boil Water Advisories": "Boil water advisories",
    "Wastewater Signal — COVID-19 (SARS-CoV-2)": "COVID-19 in wastewater",
    "Wastewater Signal — Influenza A": "Flu, type A in wastewater",
    "Wastewater Signal — Influenza B": "Flu, type B in wastewater",
    "Wastewater Signal — RSV": "RSV in wastewater",
    "Measles Cases": "Measles",
    "Mpox Cases": "Mpox",
    "Active Outbreaks in Care Settings": "Outbreaks in hospitals and care homes",
    "Wastewater Virus Signal": "Viruses in wastewater",
    "Shelter System Capacity": "Shelter spaces",
    "Shelter Occupancy": "Spaces in use",
    "Grocery Prices, Yearly Change": "Grocery prices",
    "All Prices, Yearly Change": "All prices",
    "Grocery Price Inflation (Food CPI)": "Food prices, old measure",
    "All-items CPI (Canada)": "All prices",
    "Pearson Weather Impact": "Weather at Pearson",
    "TTC Subway Service Status": "Subway",
    "CN Freight Labour Risk": "CN contract talks",
    "CPKC Freight Labour Risk": "CPKC contract talks",
    "Air Quality (AQHI)": "Air quality",
    "Bank of Canada Policy Rate": "Bank of Canada rate",
    "CAD/USD Exchange Rate": "One U.S. dollar costs",
    "Toronto Unemployment Rate": "Unemployment",
    "TRREB Sales-to-New-Listings Ratio": "Homes sold for every 100 listed",
    "TRREB Average Selling Price": "Average home price",
    "Monthly Bankruptcy Filings": "Insolvencies filed",
    "TPS Sworn Officers": "Sworn officers",
    "TPS Civilian Staff": "Civilian staff",
    "TPS Uniform Fill Rate": "Positions filled",
    "TPS Community Safety Command Share": "In neighbourhood divisions",
    "TPS Specialized Operations Command Share": "In specialized units",
    "ER Capacity — Ontario": "Emergency room capacity",
    "Ontario ICU Occupancy": "Intensive care beds in use",
    "O-Neg Blood Supply": "O-negative blood supply",
    "LTB Eviction Filings": "Eviction filings",
    "WWTP ECA Compliance": "Wastewater plant compliance",
    "Lake Ontario Source Quality": "Lake Ontario source water quality",
    "Food Bank Demand Index": "Food bank visits",
    "Grid Reserve Margin": "Spare capacity on the grid",
    "Toronto Hydro Active Outages": "Toronto Hydro outages",
    "Pearson Airport Operations": "Pearson runway and airspace notices",
    "TTC Ridership Index": "TTC ridership",
    "GO Transit Service Status": "GO Transit service",
    "VIA Rail Corridor Status": "VIA Rail service",
    "Port of Montreal TEU Throughput": "Containers through the Port of Montreal",
    "Port of Montreal Container Dwell Time": "Container waiting time, Port of Montreal",
    "TPS Counter-Terrorism Posture": "Counter-terrorism posture",
    "Task Force Guardian Deployments (YTD)": "Task Force Guardian deployments"
}


def name(indicator):
    return NAMES.get(indicator, indicator)


def slug(indicator):
    return re.sub(r"[^a-z0-9]+", "-", name(indicator).lower()).strip("-")


def _reading(r):
    if r.get("display"):
        return r["display"]
    if r.get("judge_on"):                   # judged on the day's highest hour, so say that one
        return f"{r['judge_on']:,.0f} {r.get('unit') or ''} in the hour ending {r['judge_hour']}:00"
    v = r.get("value")
    v = f"{v:,}" if isinstance(v, (int, float)) else v
    if r["indicator"].startswith("Wastewater"):
        return f"Level: {r.get('unit')}"
    return f"{v} {r.get('unit') or ''}".strip()


def update(results, folder=".", now=None):
    """Compare each reading with its last known level and log any change."""
    now = now or datetime.now(timezone.utc)
    path = os.path.join(folder, "alerts.json")
    try:
        with open(path, encoding="utf-8") as f:
            log = json.load(f)
    except (OSError, ValueError):
        log = None
    first = log is None
    log = log or {"level": {}, "events": []}
    since = {}
    if first:                               # start with what is already red, dated correctly
        try:
            with open(os.path.join(folder, "tii_history.json"), encoding="utf-8") as f:
                since = json.load(f).get("since", {})
        except (OSError, ValueError):
            pass
    for r in results:
        status, key = r.get("status"), r["indicator"]
        # Blanks, held readings and unconfirmed alerts are not news either way
        if status not in LEVEL or r.get("value") is None or r.get("held_from") or r.get("pending_alert"):
            continue
        old = log["level"].get(key)
        log["level"][key] = status
        if old == status or (old is None and not (first and status == "alert")):
            continue
        log["events"].append({
            "at": f"{since[key]}T12:00:00+00:00" if first and key in since else now.isoformat(timespec="seconds"),
            "indicator": key, "name": name(key), "slug": slug(key), "sector": r.get("sector", ""),
            "from": old, "to": status, "reading": _reading(r), "why": r.get("threshold_note") or ""})
    log["events"] = sorted(log["events"], key=lambda e: e["at"])[-KEEP:]
    log["follow"] = [{"slug": slug(r["indicator"]), "name": name(r["indicator"]), "indicator": r["indicator"], "sector": r.get("sector", ""),
                      "tells": "red" if r["indicator"] in RED_ONLY else "watch" if r["indicator"] in WATCH_ONLY else "both"}
                     for r in results if r["indicator"] not in NO_LEVELS and (
                         r["indicator"] in log["level"] or r.get("status") in LEVEL)]
    _save(path, json.dumps(log, ensure_ascii=False, indent=1))
    _feeds(log, folder)
    return log


def _save(path, text):
    try:
        with open(path, encoding="utf-8") as f:
            if f.read() == text:
                return
    except OSError:
        pass
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def _feeds(log, folder):
    os.makedirs(os.path.join(folder, "feeds"), exist_ok=True)
    red = [e for e in log["events"] if "alert" in (e["from"], e["to"])]
    _feed(folder, "red", "CriticalTO: anything that turns red",
          "Every reading on the Toronto board that turns red, and when it recovers.", red)
    for key, label in SECTORS.items():
        _feed(folder, key.replace("_logistics", "").replace("_", "-"), f"CriticalTO: {label}",
              f"{label} readings that turn red, and when they recover.", [e for e in red if e["sector"] == key])
    for f in log["follow"]:
        own = [e for e in log["events"] if e["slug"] == f["slug"]
               and (e["indicator"] not in RED_ONLY or "alert" in (e["from"], e["to"]))]
        _feed(folder, f["slug"], f"CriticalTO: {f['name']}",
              f"Every time {f['name']} changes level on the Toronto board.", own)


def _feed(folder, file, title, about, events):
    items = []
    for e in reversed(events[-40:]):
        head = (f"{e['name']} is no longer red" if e["from"] == "alert" else
                f"{e['name']} is back to normal" if e["to"] == "ok" else f"{LEVEL[e['to']]}: {e['name']}")
        text = ". ".join(t.rstrip(".") for t in (e["reading"], e["why"]) if t) + "."
        link = f"{SITE}#sector-{e['sector']}"
        when = format_datetime(datetime.fromisoformat(e["at"]))
        items.append(f"<item><title>{escape(head)}</title><link>{escape(link)}</link>"
                     f"<guid isPermaLink=\"false\">{e['slug']}-{e['at'][:19]}-{e['to']}</guid>"
                     f"<pubDate>{when}</pubDate><category>{escape(SECTORS.get(e['sector'], 'Other'))}</category>"
                     f"<category>{escape(e['name'])}</category><description>{escape(text)}</description></item>")
    _save(os.path.join(folder, "feeds", f"{file}.xml"),
          '<?xml version="1.0" encoding="UTF-8"?>\n<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom">'
          f"<channel><title>{escape(title)}</title><link>{SITE}</link><description>{escape(about)}</description>"
          f'<language>en-ca</language><atom:link href="{SITE}feeds/{file}.xml" rel="self" type="application/rss+xml"/>\n'
          + "\n".join(items) + "</channel></rss>\n")
