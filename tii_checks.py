"""
tii_checks.py - quality checks run by tii_scraper.py after every scrape.

1. apply_manual():  loads manual_readings.json, figures a person has looked up.
                    Each has a source, a checked date and a recheck_by date. After
                    recheck_by the reading drops off the board until re-checked.
2. flag_stuck():    withdraws any reading that has stopped moving, or whose source
                    date is too old, instead of showing it as normal.
3. write_history(): writes tii_history.json, one row a day, for the front page chart.
4. write_health():  writes tii_health.json. The workflow opens a GitHub issue from it.
"""
import csv
import glob
import json
import os
import re
from datetime import date, datetime, timedelta

# Days a reading may stay exactly the same before it is withdrawn. Set just above
# the longest genuine flat spell in the March-December 2026 archive.
MAX_SAME = {
    "Total Generation (MW)": 3, "Nuclear Output (MW)": 3, "Hydro Output (MW)": 3,
    "Gas Output (MW)": 3, "Wind Output (MW)": 3, "Ontario Demand (MW)": 2,
    "Peak Demand Index": 2, "Brent Crude Price": 7, "Shelter Occupancy": 5,
    "Fuel Price — Toronto": 14, "Air Quality (AQHI)": 14,
    "Dawn Hub Gas Storage (Ontario)": 35,
}
# Any other reading that claims to be from today but never changes. Zero is exempt,
# because "0 outages" can be true for months.
DEFAULT_SAME = 21

# Maximum age, in days, of the date the source gives for its own figure.
MAX_AGE = {
    "CAD/USD Exchange Rate": 6, "Bank of Canada Policy Rate": 6, "Brent Crude Price": 6,
    "Shelter Occupancy": 5, "Shelter System Capacity": 5, "Wastewater Signal": 28,
    "Mpox Cases": 45, "Active Outbreaks": 30, "CPI": 95, "Yearly Change": 95, "Toronto Unemployment Rate": 90, "TCPL": 200,
}
DAILY = re.compile(r"tii_data_(\d{8})\.json$")


def _day(text):
    try:
        return date.fromisoformat(str(text)[:10])
    except ValueError:
        return None


def apply_manual(results, path="manual_readings.json", today=None):
    today = today or date.today()
    try:
        with open(path, encoding="utf-8") as f:
            entries = json.load(f)["readings"]
    except FileNotFoundError:
        return results
    out = {r["indicator"]: r for r in results}
    for e in entries:
        item = {"indicator": e["indicator"], "sector": e["sector"], "unit": e.get("unit", ""),
                "source": e["source"], "url": e["url"], "data_date": e.get("as_of", e["checked"]),
                "retrieved_at": e["checked"] + "T00:00:00Z", "checked_by_hand": True}
        if today <= date.fromisoformat(e["recheck_by"]):
            item.update(value=e["value"], status=e["status"], display=e.get("display", ""),
                        notes=f"{e['notes']} Checked by hand {e['checked']}; re-check by {e['recheck_by']}.")
            if e["status"] in ("warn", "alert"):
                item["threshold_note"] = e.get("display", "")
        else:
            item.update(value=None, status="manual",
                        notes=f"Hand-checked reading expired {e['recheck_by']}. Re-check: {e['url']}")
            for extra in ("unions", "union_sources"):
                item.pop(extra, None)
        if item.get("value") is not None:
            item.update({k: e[k] for k in ("unions", "union_sources") if k in e})
        out[e["indicator"]] = item
    return list(out.values())


def _past(folder, today):
    """Daily files before today, newest first, as (date, {indicator: value})."""
    for path in sorted(glob.glob(os.path.join(folder, "tii_data_*.json")), reverse=True):
        m = DAILY.search(path)
        if not m:
            continue
        day = datetime.strptime(m.group(1), "%Y%m%d").date()
        if day >= today:
            continue
        try:
            with open(path, encoding="utf-8") as f:
                rows = json.load(f)["results"]
        except (OSError, ValueError, KeyError):
            continue
        yield day, {r["indicator"]: r["last_value"] if r.get("last_value") is not None
                    else r.get("value") for r in rows}


def _match(table, name):
    return next((v for k, v in table.items() if k in name), None)


def flag_stuck(results, folder=".", today=None):
    today = today or date.today()
    live = [r for r in results if r.get("value") is not None and not r.get("checked_by_hand")]
    since = {r["indicator"]: today for r in live}
    open_ = {r["indicator"]: r["value"] for r in live}
    for day, past in _past(folder, today):
        for name in list(open_):
            if past.get(name) is None:
                continue
            if past[name] == open_[name]:
                since[name] = day
            else:
                del open_[name]
        if not open_ or (today - day).days > 60:
            break
    problems = []
    for r in live:
        name, same = r["indicator"], (today - since[r["indicator"]]).days
        dated = _day(r.get("data_date"))
        age = (today - dated).days if dated else None
        limit, max_age = MAX_SAME.get(name), _match(MAX_AGE, name)
        why = None
        if max_age is not None and age is not None and age > max_age:
            why = f"the source figure is {age} days old (limit {max_age})"
        elif limit is not None and same > limit and r["value"] != 0:
            why = f"the figure has not changed in {same} days (limit {limit})"
        elif limit is None and max_age is None and age == 0 and same > DEFAULT_SAME and r["value"] != 0:
            why = f"it claims to be current but has not changed in {same} days"
        if why:
            r.update(last_value=r["value"], value=None, status="error", stuck=True,
                     notes=f"WITHDRAWN: {why}. Last figure: {r['value']} {r.get('unit') or ''}. "
                           + r.get("notes", ""))
            r.pop("threshold_note", None)
            problems.append({"indicator": name, "reason": why, "last_value": r["last_value"],
                             "source": r.get("source"), "url": r.get("url")})
    return problems


# These can change within hours, so waiting for the next run would miss them. They are
# read a second time in the same run instead.
FAST = ("Air Quality (AQHI)", "TTC Subway Service Status", "Pearson Weather Impact",
        "Boil Water Advisories", "Grid Operator Notices")
# Read from wording on a web page, where the same misreading would simply happen twice.
# A person is asked to look at the page as well.
READ_FROM_TEXT = ("Enbridge Dawn System Status", "Boil Water Advisories")


HOLD_DAYS = 7


def hold_last(results, folder=".", now=None):
    """
    When a source does not answer, show its last good reading instead of a blank (added
    2026-12-27). The reading keeps its own date and is marked with held_from.
      - Readings that change within hours are held for 12 hours, the rest for 7 days.
      - Readings that would say "nothing wrong" from a page we could not read are never held.
    Returns (results, held readings, readings lost for more than 7 days).
    """
    now = now or datetime.utcnow()
    bad = {r["indicator"]: r for r in results if r.get("status") == "error" and not r.get("stuck")}
    if not bad:
        return results, [], []
    paths = [os.path.join(folder, "tii_data_latest.json")] + sorted(
        glob.glob(os.path.join(folder, "tii_data_2???????.json")), reverse=True)[:HOLD_DAYS + 2]
    good = {}
    for path in paths:
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            rows, read = data["results"], data.get("run_timestamp", "")
        except (OSError, ValueError, KeyError):
            continue
        for r in rows:
            r["_read"] = read
            if r.get("value") is not None and r.get("status") in ("ok", "warn", "alert"):
                good.setdefault(r["indicator"], r)
    try:
        with open(os.path.join(folder, "tii_history.json"), encoding="utf-8") as f:
            series = json.load(f).get("series", {})
    except (OSError, ValueError):
        series = {}

    def usable(name):
        r = good.get(name)
        if not r or name in READ_FROM_TEXT:
            return None
        # When we last read it: some sources put their own year in retrieved_at, so use the file's
        start = str(r.get("held_from") or r.get("_read") or "")[:19]
        try:
            hours = (now - datetime.fromisoformat(start)).total_seconds() / 3600
        except ValueError:
            return None
        if hours > (12 if name in FAST else HOLD_DAYS * 24):
            return None
        r = dict(r, held_from=start)
        r.pop("_read", None)
        pts = series.get(name, {}).get("points") if name.startswith("TCPL") else None
        if pts:                                     # the monthly average, not one day's figure
            r["value"] = pts[-1][1]
        return r

    out, held, lost = [], [], []
    for r in results:
        name = r["indicator"]
        if name not in bad:
            out.append(r)
            continue
        # One failed request stands for all of the wastewater readings
        # and one failed file stands for every source of power
        names = ([n for n in good if n.startswith("Wastewater Signal")]
                 if name == "Wastewater Virus Signal" else
                 [n for n in good if n.endswith(" Output (MW)") or n == "Total Generation (MW)"]
                 if name == "IESO Generation Mix" else [name])
        back = [x for x in map(usable, names) if x]
        if back:
            out += back
            held += back
        else:
            out.append(r)
            if name not in FAST and name not in READ_FROM_TEXT and good.get(name):
                lost.append({"indicator": name, "reason": f"No reading for more than {HOLD_DAYS} days. "
                             + r.get("notes", "")[:200], "url": r.get("url")})
    return out, held, lost


def confirm_alerts(results, recheck=None, folder="."):
    """
    A new alert must be seen twice before it shows as one (added 2026-12-27).
    Until then it shows as a warning marked "being confirmed". Alerts already confirmed,
    and readings a person checked, are left alone. Returns alerts a person should check.
    """
    before = {}
    try:
        with open(os.path.join(folder, "tii_data_latest.json"), encoding="utf-8") as f:
            before = {r["indicator"]: r for r in json.load(f)["results"]}
    except (OSError, ValueError, KeyError):
        pass
    look = []
    for r in results:
        if r.get("status") != "alert" or r.get("checked_by_hand") or r.get("held_from"):
            continue
        name, old = r["indicator"], before.get(r["indicator"], {})
        known = old.get("status") == "alert" and not old.get("needs_second_check")
        seen = known or bool(old.get("pending_alert"))
        if not seen and name in FAST and recheck:
            again = recheck(name)
            seen = bool(again) and again.get("status") == "alert"
        if not seen:
            r.update(status="warn", pending_alert=True)
            r["notes"] = "First check at alert level. It will show as an alert if the next check agrees. " + r.get("notes", "")
        if name in READ_FROM_TEXT and not known:
            look.append({"indicator": f"{name}, new alert",
                         "reason": "This alert was read from wording on a web page. Please check the page: "
                                   + (r.get("display") or r.get("threshold_note") or ""), "url": r.get("url")})
    return look


HISTORY = ["Total Generation (MW)", "Nuclear Output (MW)", "Hydro Output (MW)", "Gas Output (MW)",
           "Wind Output (MW)", "Active Water Outages", "Fuel Price — Toronto", "Shelter Occupancy",
           "Brent Crude Price", "Ontario Demand (MW)", "Dawn Hub Gas Storage (Ontario)",
           "Active Watermain Breaks", "Shelter System Capacity", "Air Quality (AQHI)",
           "Wastewater Signal — COVID-19 (SARS-CoV-2)", "Wastewater Signal — Influenza A",
           "Wastewater Signal — Influenza B", "Wastewater Signal — RSV",
           "Grocery Price Inflation (Food CPI)", "All-items CPI (Canada)",
           "Bank of Canada Policy Rate", "CAD/USD Exchange Rate", "Toronto Unemployment Rate",
           "TRREB Sales-to-New-Listings Ratio", "TRREB Average Selling Price",
           "Monthly Bankruptcy Filings", "Pearson Weather Impact", "TTC Subway Service Status",
           "Mpox Cases", "Active Outbreaks in Care Settings", "Measles Cases"]

# Older figures that were wrong or frozen when they were collected. They stay in the
# daily files as published, but are never charted.
GOOD_FROM = {
    "Ontario Demand (MW)": "20261227",             # frozen at 13,513.1 from March
    "Bank of Canada Policy Rate": "20261227",      # typed in at 2.25
    "Active Water Outages": "20261227",            # counted repairs already finished
    "Active Watermain Breaks": "20261227",         # same fault
    "Dawn Hub Gas Storage (Ontario)": "20260417",  # misread table
    "Grocery Price Inflation (Food CPI)": "20260411",  # wrong series
}


# Official past figures for readings the board could not chart from its own files.
# {indicator: {"kind": "hour" | "month" | "step", "points": [[when, value], ...]}}
# fetch_tcpl_mainline() adds the two pipelines while it has the CER file open.
SERIES = {}


def fetch_series(get, today=None):
    """Hourly demand (IESO, last 7 days) and the policy rate (Bank of Canada, 5 years)."""
    today = today or date.today()
    try:
        rows = []
        for year in ((today.year - 1, today.year) if today.timetuple().tm_yday < 12 else (today.year,)):
            r = get(f"https://reports-public.ieso.ca/public/Demand/PUB_Demand_{year}.csv", timeout=45)
            if r.status_code == 404:        # the new year's file appears a day or two late
                continue
            r.raise_for_status()
            for line in r.text.splitlines():
                p = line.split(",")
                if re.match(r"\d{4}-\d\d-\d\d$", p[0]) and len(p) >= 4 and p[3].strip():
                    rows.append([f"{p[0]}T{int(p[1]) - 1:02d}", int(float(p[3]))])
        if len(rows) >= 168 and date.fromisoformat(rows[-1][0][:10]) >= today - timedelta(days=4):
            SERIES["Ontario Demand (MW)"] = {"kind": "hour", "points": rows[-168:]}
    except Exception as e:
        print(f"  Demand history not updated: {e}")
    try:
        r = get("https://www.bankofcanada.ca/valet/observations/V39079/json"
                f"?start_date={today.year - 5}-{today:%m}-01", timeout=45)
        r.raise_for_status()
        obs = sorted((o["d"], float(o["V39079"]["v"])) for o in r.json()["observations"]
                     if (o.get("V39079") or {}).get("v") not in (None, ""))
        if len(obs) > 1 and obs[-1][1] != obs[-2][1]:
            obs.pop()                       # the newest figure can be provisional
        pts = [list(o) for i, o in enumerate(obs) if i == 0 or o[1] != obs[i - 1][1]]
        if len(pts) > 2:
            SERIES["Bank of Canada Policy Rate"] = {"kind": "step", "points": pts + [list(obs[-1])]}
    except Exception as e:
        print(f"  Policy rate history not updated: {e}")
    try:                                    # Ontario's Monday survey of pump prices, the last two years
        r = get("https://ontario.ca/v1/files/fuel-prices/fueltypesall.csv", timeout=60)
        r.raise_for_status()
        SERIES.update(pump_prices(r.content.decode("utf-8-sig", "replace"), today))
    except Exception as e:
        print(f"  Ontario pump prices not updated: {e}")
    try:                                    # share of U.S. refining capacity in use, weekly
        import xlrd
        r = get("https://www.eia.gov/dnav/pet/hist_xls/WPULEUS3w.xls", timeout=60)
        r.raise_for_status()
        sheet = xlrd.open_workbook(file_contents=r.content).sheet_by_name("Data 1")
        rows = [sheet.row_values(i)[:2] for i in range(3, sheet.nrows)]
        pts = [[(date(1899, 12, 30) + timedelta(days=int(d))).isoformat(), round(v, 1)]
               for d, v in rows if isinstance(d, float) and isinstance(v, float) and 40 < v <= 105]
        if len(pts) < 104 or date.fromisoformat(pts[-1][0]) < today - timedelta(days=28):
            raise ValueError("the file is short or out of date")
        SERIES["U.S. Refinery Use (%)"] = {"kind": "step", "points": pts[-104:]}
    except Exception as e:
        print(f"  U.S. refinery use not updated: {e}")


def pump_prices(text, today):
    """Toronto regular and diesel, cents a litre, from Ontario's weekly survey (average of Toronto east and west)."""
    rows = list(csv.reader(text.splitlines()))
    head = [h.strip().lower() for h in rows[0]]
    towns = [i for i, h in enumerate(head) if h.startswith("toronto")]
    when = next(i for i, h in enumerate(head) if h.startswith("date"))
    fuel = next(i for i, h in enumerate(head) if h.startswith("fuel type"))
    if not towns:
        raise ValueError(f"no Toronto column in {head[:6]}")
    out, start = {}, (today - timedelta(days=735)).isoformat()
    for name, want in (("Toronto Regular Gasoline, Weekly", "regular"), ("Toronto Diesel, Weekly", "diesel")):
        pts = {}
        for r in rows[1:]:
            if len(r) <= max(towns + [when, fuel]) or not r[fuel].strip().lower().startswith(want) or r[when][:10] < start:
                continue
            got = [float(r[i]) for i in towns if re.fullmatch(r"\d+(\.\d+)?", r[i].strip())]
            got = [g for g in got if 50 < g < 400]
            if got and re.fullmatch(r"\d{4}-\d\d-\d\d", r[when][:10]):
                pts[r[when][:10]] = round(sum(got) / len(got), 1)
        pts = sorted(map(list, pts.items()))
        if len(pts) < 20 or date.fromisoformat(pts[-1][0]) < today - timedelta(days=28):
            raise ValueError(f"too few recent {want} prices ({len(pts)})")
        out[name] = {"kind": "step", "points": pts}
    return out


def toronto_day(stamp, fallback):
    """The Toronto date, as YYYYMMDD, of a run. GitHub's clock (UTC) is four or five hours ahead,
    so an evening run used to be filed under the next day: 9:32 p.m. on December 31 became January 1."""
    try:
        from zoneinfo import ZoneInfo
        t = datetime.fromisoformat(str(stamp)[:19]).replace(tzinfo=ZoneInfo("UTC"))
        return t.astimezone(ZoneInfo("America/Toronto")).strftime("%Y%m%d")
    except ValueError:
        return fallback


def write_history(folder=".", get=None):
    path = os.path.join(folder, "tii_history.json")
    try:                                    # keep the last good series if a source is down
        with open(path, encoding="utf-8") as f:
            series = json.load(f).get("series", {})
    except (OSError, ValueError):
        series = {}
    if get:
        fetch_series(get)
    series.update(SERIES)
    days, status = {}, []
    for path in sorted(glob.glob(os.path.join(folder, "tii_data_*.json"))):
        m = DAILY.search(path)
        if not m:
            continue
        try:
            with open(path, encoding="utf-8") as f:
                run = json.load(f)
            rows = {r["indicator"]: r for r in run["results"]}
        except (OSError, ValueError, KeyError):
            continue
        day = toronto_day(run.get("run_timestamp"), m.group(1))
        days[day] = [rows[k].get("value") if k in rows and day >= GOOD_FROM.get(k, "") else None
                     for k in HISTORY]
        if status and status[-1][0] == day:      # a later run on the same Toronto day replaces the earlier one
            status.pop()
        status.append((day, {k: r.get("status") for k, r in rows.items()}))
    # The day each current warning or alert began. Days with no reading do not break the run.
    since = {}
    if status:
        for name, now in status[-1][1].items():
            if now not in ("warn", "alert"):
                continue
            for day, past in reversed(status):
                if past.get(name) in (None, "manual", "error"):
                    continue
                if past[name] != now:
                    break
                since[name] = f"{day[:4]}-{day[4:6]}-{day[6:]}"
    with open(os.path.join(folder, "tii_history.json"), "w", encoding="utf-8") as f:
        json.dump({"fields": HISTORY, "since": since, "series": series, "days": days}, f,
                  ensure_ascii=False, separators=(",", ":"))


def write_health(results, problems, folder=".", look=(), held=()):
    failed = [{"indicator": r["indicator"], "reason": r.get("notes", "")[:200], "url": r.get("url")}
              for r in results if r.get("status") == "error" and not r.get("stuck")]
    due = [{"indicator": r["indicator"], "reason": r["notes"], "url": r["url"]}
           for r in results if r.get("checked_by_hand") and r["value"] is None] + list(look)
    # Confirmed alerts. The workflow opens an issue for each new one, assigned to the owner,
    # which reaches her phone through the GitHub app, and closes it when the reading recovers.
    red = [{"indicator": r["indicator"],
            "body": f"{r['indicator']} is at alert level.\n\n"
                    f"Reading: {r['value']} {r.get('unit') or ''}\n"
                    f"Why: {r.get('threshold_note') or r.get('display') or 'over the alert threshold'}\n"
                    f"Board: https://data.criticalto.ca/#sector-{r.get('sector')}\n"
                    f"Source: {r.get('url') or 'none given'}"}
           for r in results if r.get("status") == "alert"]
    with open(os.path.join(folder, "tii_health.json"), "w", encoding="utf-8") as f:
        json.dump({"checked_at": datetime.utcnow().isoformat() + "Z", "stuck": problems,
                   "recheck_due": due, "failed": failed,
                   "held": [{"indicator": r["indicator"], "from": r["held_from"]} for r in held],
                   "red": red}, f, indent=2, ensure_ascii=False)
