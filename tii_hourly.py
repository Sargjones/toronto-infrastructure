"""
tii_hourly.py - every hour of Ontario's power, for the "day by day" page (added 2026-12-31).

Writes feeds/ontario_hourly.json, about 13 months, one line a day, in Toronto clock time (hour 0 = midnight to 1 a.m.):
  d demand   g gas   n nuclear   h hydro   w wind   s solar (all MW)   t temperature in Toronto (Celsius)
The feeds folder is used because the daily job already saves everything in it.
The first run fills in the past year from the IESO's yearly files; later runs add the newest days.
Missing hours are null and are never guessed.

Sources: IESO Hourly Demand and Generator Output by Fuel Type Hourly (Eastern Standard Time all year),
and Environment and Climate Change Canada hourly climate observations (local standard time all year).
"""
import json
import os
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

PATH = os.path.join("feeds", "ontario_hourly.json")
KEEP = 400
EST, TORONTO = timezone(timedelta(hours=-5)), ZoneInfo("America/Toronto")
IESO = "https://reports-public.ieso.ca/public/"
CLIMATE = "https://api.weather.gc.ca/collections/climate-hourly/items"
STATIONS = ("6158355", "6158731")            # Toronto City, then Toronto Pearson
FUELS = {"GAS": "g", "NUCLEAR": "n", "HYDRO": "h", "WIND": "w", "SOLAR": "s"}


def clock(day, hour):
    """Standard time to Toronto clock time. hour is the start of the hour, 0 to 23."""
    t = datetime(day.year, day.month, day.day, hour, tzinfo=EST).astimezone(TORONTO)
    return t.date().isoformat(), t.hour


def demand(text):
    for line in text.splitlines():
        p = line.split(",")
        if re.match(r"\d{4}-\d\d-\d\d$", p[0]) and len(p) >= 4 and p[3].strip():
            yield (*clock(date.fromisoformat(p[0]), int(p[1]) - 1), "d", float(p[3]))


def output(content):
    name = lambda el: el.tag.split("}")[-1]
    for day_el in (e for e in ET.fromstring(content).iter() if name(e) == "DailyData"):
        day = next((date.fromisoformat(c.text.strip()[:10]) for c in day_el if name(c) == "Day" and c.text), None)
        for hour_el in (e for e in day_el if name(e) == "HourlyData"):
            hour = next((int(c.text) for c in hour_el if name(c) == "Hour" and c.text), None)
            for ft in (e for e in hour_el if name(e) == "FuelTotal"):
                fuel = value = None
                for el in ft.iter():
                    if name(el) == "Fuel":
                        fuel = FUELS.get((el.text or "").strip().upper())
                    elif name(el) == "Output" and (el.text or "").strip():
                        value = float(el.text)
                if day and hour and fuel and value is not None:
                    yield (*clock(day, hour - 1), fuel, value)


def temperature(get, year, month):
    for station in STATIONS:
        r = get(CLIMATE, timeout=60, params={"CLIMATE_IDENTIFIER": station, "LOCAL_YEAR": year, "LOCAL_MONTH": month,
                                             "limit": 1000, "f": "json", "skipGeometry": "true"})
        r.raise_for_status()
        rows = []
        for f in r.json().get("features", []):
            p = f.get("properties") or {}
            m = re.match(r"(\d{4}-\d\d-\d\d)[ T](\d\d)", str(p.get("LOCAL_DATE") or ""))
            if m and p.get("TEMP") is not None and str(p.get("CLIMATE_IDENTIFIER", station)) == station:
                rows.append((*clock(date.fromisoformat(m[1]), int(m[2])), "t", float(p["TEMP"])))
        if len(rows) >= 20:
            return rows
    return []


def update(get, folder=".", now=None):
    now = (now or datetime.now(timezone.utc)).astimezone(EST)
    path, first = os.path.join(folder, PATH), now.date() - timedelta(days=KEEP)
    try:
        with open(path, encoding="utf-8") as f:
            days = json.load(f)["days"]
    except (OSError, ValueError, KeyError):
        days = {}

    def have(key):
        return [d for d, v in days.items() if any(x is not None for x in v.get(key, []))]

    def put(rows):
        n, twice = 0, {}
        for d, h, k, v in rows:
            if d < first.isoformat():
                continue
            # When the clocks go back, one hour happens twice: use the average
            twice.setdefault((d, h, k), []).append(v)
        for (d, h, k), v in twice.items():
            v = sum(v) / len(v)
            days.setdefault(d, {}).setdefault(k, [None] * 24)[h] = round(v, 1) if k == "t" else round(v)
            n += 1
        return n

    for key, file, read in (("d", "Demand/PUB_Demand_{}.csv", lambda r: demand(r.text)),
                            ("g", "GenOutputbyFuelHourly/PUB_GenOutputbyFuelHourly_{}.xml", lambda r: output(r.content))):
        past = have(key)
        # Last year's file too, until the past is filled in and while the new year's file is late
        years = [now.year] + ([now.year - 1] if now.timetuple().tm_yday < 12 or not past
                              or min(past) > (first + timedelta(days=3)).isoformat() and first.year < now.year else [])
        for year in sorted(years):
            try:
                r = get(IESO + file.format(year), timeout=90)
                if r.status_code == 404:
                    continue
                r.raise_for_status()
                print(f"  Hourly {key}, {year}: {put(read(r))} values")
            except Exception as e:
                print(f"  Hourly {key}, {year} not read: {e}")

    done, todo, m = set(have("t")), [], first.replace(day=1)
    while m <= now.date():
        nxt = (m + timedelta(days=32)).replace(day=1)
        want = [d for d in (m + timedelta(days=i) for i in range((nxt - m).days)) if first <= d < now.date()]
        if sum(d.isoformat() not in done for d in want) > 2 or nxt > now.date() - timedelta(days=5):
            todo.append(m)
        m = nxt
    fails = 0
    for m in todo:
        try:
            print(f"  Hourly temperature, {m:%Y-%m}: {put(temperature(get, m.year, m.month))} values")
        except Exception as e:
            print(f"  Hourly temperature, {m:%Y-%m} not read: {e}")
            fails += 1
            if fails > 1:                   # the service is down; do not hold up the board
                break

    days = {d: days[d] for d in sorted(days) if d >= first.isoformat()}
    if not have("d"):
        print("  Hourly file not written: no demand figures")
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    body = ",\n".join(f"{json.dumps(d)}:{json.dumps(v, separators=(',', ':'))}" for d, v in days.items())
    with open(path, "w", encoding="utf-8") as f:
        f.write('{"updated":' + json.dumps(now.isoformat(timespec="minutes")) + ',"days":{\n' + body + "\n}}\n")
    print(f"  Hourly file: {len(days)} days")
