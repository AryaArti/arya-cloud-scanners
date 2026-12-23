#!/usr/bin/env python3
"""WPC surface-front source for the Kalshi scout and forecast guard (read-only, public data).

Sources (no API key, no invented data):
  1. WPC Coded Surface Frontal Positions bulletin (CODSUS) = latest *analysis* of cold / warm /
     stationary / occluded fronts, exact valid time, integer-degree points.
     https://tgftp.nws.noaa.gov/data/raw/as/asus01.kwbc.cod.sus.txt
  2. WPC National Forecast Chart fronts, Day 1 / Day 2 / Day 3 (NWS mapservices GIS layers
     outlooks/natl_fcst_wx_chart layers 2, 14, 26), polylines with a valid label such as
     "Thu Morning Dec 24 2026". Day-part -> UTC: Morning 12Z, Afternoon 18Z, Evening 00Z(+1d),
     Overnight/Night 06Z(+1d); a label with no day-part (Day 1) is taken as 00Z of the next UTC
     day (checked against the 12Z analysis and Day 2 front positions: it sits ~halfway between).

front_passage() decides whether a cold or warm front is expected to cross a station during its
climate day (local STANDARD time midnight-midnight, plus a 3 h lead-in window): either a front
line sits within NEAR_KM of the station in a snapshot valid inside that window, or the station
changes side of the same front between two consecutive snapshots (arrival time linearly
interpolated; rejected if the implied front speed exceeds MAX_SPEED_KMH).
Never raises: on any failure it returns available=False with the reason.
"""
import json
import math
import re
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

UA = "roo-kalshi-wpc-fronts/1.0 (read-only research)"
CODSUS_URL = "https://tgftp.nws.noaa.gov/data/raw/as/asus01.kwbc.cod.sus.txt"
NFC_BASE = "https://mapservices.weather.noaa.gov/vector/rest/services/outlooks/natl_fcst_wx_chart/MapServer"
NFC_LAYERS = {"Day 1": 2, "Day 2": 14, "Day 3": 26}
NEAR_KM = 150.0            # front line within 150 km of the station = "at the station"
LEAD_IN_H = 3              # count arrivals up to 3 h before the climate day starts
MAX_SPEED_KMH = 90.0       # reject implied front speeds above this
MAX_NORMAL_DOT = 0.5       # side-flip needs the nearest segments' normals within ~60 degrees
CACHE_TTL_S = 20 * 60
FRONT_TYPES = ("cold", "warm", "stationary", "occluded")
_COD_KEYS = {"COLD": "cold", "WARM": "warm", "STNRY": "stationary", "OCFNT": "occluded"}

_cache = {"ts": 0.0, "data": None}
_passage_cache = {}


def _get(url, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def parse_codsus(text, now=None):
    """Return a snapshot dict for the coded surface bulletin, or None."""
    now = now or datetime.now(timezone.utc)
    year = now.year
    m = re.search(r"\b(?:JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)\s+\d{1,2}\s+(\d{4})", text)
    if m:
        year = int(m.group(1))
    v = re.search(r"^VALID\s+(\d{2})(\d{2})(\d{2})Z", text, re.M)
    if not v:
        return None
    mo, dd, hh = int(v.group(1)), int(v.group(2)), int(v.group(3))
    valid = datetime(year, mo, dd, hh, tzinfo=timezone.utc)
    fronts = {k: [] for k in FRONT_TYPES}
    for line in text.splitlines():
        toks = line.split()
        if not toks or toks[0] not in _COD_KEYS:
            continue
        pts = []
        for t in toks[1:]:
            if t.isdigit() and len(t) in (4, 5):
                lat, lon = int(t[:2]), -int(t[2:])
                pts.append((float(lon), float(lat)))
        if len(pts) >= 2:
            fronts[_COD_KEYS[toks[0]]].append(pts)
    return {"label": "WPC analysis (CODSUS)", "source": "CODSUS", "valid_utc": valid, "fronts": fronts}


def _flatten_lines(geom):
    t, c = geom.get("type"), geom.get("coordinates") or []
    if t == "LineString":
        return [c]
    if t == "MultiLineString":
        return list(c)
    return []


def _valid_from_label(label):
    m = re.search(r"Valid:\s+\w{3}\s+(?:(Morning|Afternoon|Evening|Overnight|Night)\s+)?(\w{3})\s+(\d{1,2})\s+(\d{4})", label or "")
    if not m:
        return None
    part, mon, day, year = m.group(1), m.group(2), int(m.group(3)), int(m.group(4))
    try:
        base = datetime.strptime(f"{mon} {day} {year}", "%b %d %Y").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    if part == "Morning":
        return base + timedelta(hours=12)
    if part == "Afternoon":
        return base + timedelta(hours=18)
    if part == "Evening":
        return base + timedelta(days=1)
    if part in ("Overnight", "Night"):
        return base + timedelta(days=1, hours=6)
    return base + timedelta(days=1)  # no day-part (Day 1): 00Z next UTC day


def fetch_nfc_layer(day_label, layer):
    q = urllib.parse.urlencode({"where": "1=1", "outFields": "feat,popupconte", "returnGeometry": "true",
                                "outSR": "4326", "f": "geojson"})
    d = json.loads(_get(f"{NFC_BASE}/{layer}/query?{q}"))
    fronts = {k: [] for k in FRONT_TYPES}
    valid = None
    for f in d.get("features") or []:
        p = f.get("properties") or {}
        feat = (p.get("popupconte") or p.get("feat") or "").lower()
        key = next((k for k in FRONT_TYPES if feat.startswith(k)), None)
        if key is None:
            continue
        valid = valid or _valid_from_label(p.get("popupconte"))
        for ln in _flatten_lines(f.get("geometry") or {}):
            pts = [(float(x[0]), float(x[1])) for x in ln if len(x) >= 2]
            if len(pts) >= 2:
                fronts[key].append(pts)
    if valid is None:
        return None
    return {"label": f"WPC National Forecast Chart {day_label}", "source": "NFC " + day_label,
            "valid_utc": valid, "fronts": fronts}


def get_fronts(force=False):
    """Fetch all snapshots (cached ~20 min). Never raises."""
    if not force and _cache["data"] is not None and time.time() - _cache["ts"] < CACHE_TTL_S:
        return _cache["data"]
    snaps, errors = [], []
    try:
        s = parse_codsus(_get(CODSUS_URL))
        if s:
            snaps.append(s)
        else:
            errors.append("codsus: no VALID line")
    except Exception as e:
        errors.append(f"codsus: {type(e).__name__}: {e}")
    for lab, layer in NFC_LAYERS.items():
        try:
            s = fetch_nfc_layer(lab, layer)
            if s:
                snaps.append(s)
            else:
                errors.append(f"nfc {lab}: no valid label")
        except Exception as e:
            errors.append(f"nfc {lab}: {type(e).__name__}: {e}")
    snaps.sort(key=lambda s: s["valid_utc"])
    data = {"snapshots": snaps, "errors": errors, "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    if snaps:  # only cache usable data so a transient outage retries next call
        _cache.update(ts=time.time(), data=data)
        _passage_cache.clear()
    return data


def _nearest(lines, lat0, lon0):
    """Nearest point on any polyline: (dist_km, unit_normal_km_xy, signed_offset_km, at_end)."""
    kx = 111.32 * math.cos(math.radians(lat0))
    ky = 110.57
    best = None
    for pts in lines:
        xy = [((lo - lon0) * kx, (la - lat0) * ky) for lo, la in pts]
        for i in range(len(xy) - 1):
            (ax, ay), (bx, by) = xy[i], xy[i + 1]
            dx, dy = bx - ax, by - ay
            L2 = dx * dx + dy * dy
            if L2 <= 0:
                continue
            t = -(ax * dx + ay * dy) / L2
            tc = max(0.0, min(1.0, t))
            px, py = ax + tc * dx, ay + tc * dy
            d = math.hypot(px, py)
            if best is None or d < best[0]:
                L = math.sqrt(L2)
                nx, ny = -dy / L, dx / L
                signed = (0 - px) * nx + (0 - py) * ny
                at_end = (tc <= 0.0 and i == 0) or (tc >= 1.0 and i == len(xy) - 2)
                best = (d, (nx, ny), signed, at_end)
    return best


def climate_day_utc(day, tzname):
    tz = ZoneInfo(tzname)
    std_off = datetime(day.year, 1, 15, tzinfo=tz).utcoffset()
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) - std_off
    return start, start + timedelta(days=1)


def front_passage(lat, lon, tzname, settle_date, data=None):
    """Expected cold/warm front passage at (lat, lon) during the climate day of settle_date."""
    key = (round(lat, 2), round(lon, 2), tzname, str(settle_date))
    if data is None and key in _passage_cache:
        return _passage_cache[key]
    out = {"available": False, "cold": False, "warm": False, "events": [], "source": "WPC CODSUS analysis + National Forecast Chart fronts"}
    try:
        data = data or get_fronts()
        snaps = data.get("snapshots") or []
        if data.get("errors"):
            out["source_errors"] = data["errors"]
        if len(snaps) < 2:
            out["reason"] = "front data unavailable"
            return out
        d0, d1 = climate_day_utc(settle_date, tzname)
        w0 = d0 - timedelta(hours=LEAD_IN_H)
        if d1 <= snaps[0]["valid_utc"] or w0 >= snaps[-1]["valid_utc"]:
            out["reason"] = "settlement day outside WPC front forecast coverage"
            out["coverage_utc"] = [snaps[0]["valid_utc"].isoformat(), snaps[-1]["valid_utc"].isoformat()]
            return out
        out["available"] = True
        out["snapshots_used"] = [f"{s['source']}@{s['valid_utc'].strftime('%m-%d %HZ')}" for s in snaps]
        tz = ZoneInfo(tzname)
        for ftype in ("cold", "warm"):
            ev = []
            near = [(s, _nearest(s["fronts"][ftype], lat, lon)) for s in snaps]
            for s, n in near:
                if n and n[0] <= NEAR_KM and w0 <= s["valid_utc"] < d1:
                    ev.append({"type": ftype, "basis": f"{ftype} front within {n[0]:.0f} km at {s['source']}",
                               "est_utc": s["valid_utc"], "nearest_km": round(n[0])})
            for (sa, na), (sb, nb) in zip(near, near[1:]):
                if not na or not nb or na[3] or nb[3]:
                    continue
                if na[1][0] * nb[1][0] + na[1][1] * nb[1][1] < 0:
                    nb = (nb[0], (-nb[1][0], -nb[1][1]), -nb[2], nb[3])
                dot = na[1][0] * nb[1][0] + na[1][1] * nb[1][1]
                if dot < MAX_NORMAL_DOT or na[2] * nb[2] >= 0:
                    continue
                dt_h = (sb["valid_utc"] - sa["valid_utc"]).total_seconds() / 3600.0
                if abs(na[2]) + abs(nb[2]) > MAX_SPEED_KMH * dt_h:
                    continue
                frac = abs(na[2]) / (abs(na[2]) + abs(nb[2]))
                t_est = sa["valid_utc"] + timedelta(hours=dt_h * frac)
                if w0 <= t_est < d1:
                    ev.append({"type": ftype, "basis": f"station changes side of {ftype} front between {sa['source']} and {sb['source']}",
                               "est_utc": t_est, "nearest_km": round(min(na[0], nb[0]))})
            if ev:
                out[ftype] = True
                ev.sort(key=lambda e: e["est_utc"])
                for e in ev[:3]:
                    e["est_local"] = e["est_utc"].astimezone(tz).strftime("%m-%d %H:%M %Z")
                    e["est_utc"] = e["est_utc"].isoformat(timespec="minutes")
                    out["events"].append(e)
        return out
    except Exception as e:
        out["available"] = False
        out["reason"] = f"{type(e).__name__}: {e}"
        return out
    finally:
        if data is None or out.get("available"):
            _passage_cache[key] = out


def low_needs_cold(kind, strike_type, side):
    """Low-temp market whose held side wins only if the day's minimum is low (<= line)."""
    return kind == "low" and ((strike_type == "greater" and side == "NO") or (strike_type == "less" and side == "YES"))


def temp_front_caution(kind, strike_type, side, passage):
    """Soft entry caution (never a rejection). Returns caution fields, or {} if none.
    low  needing a colder min  -> warm front is adverse;  low  needing a warmer min -> cold front is adverse
    high needing a warmer max  -> cold front is adverse;  high needing a cooler max -> warm front is adverse"""
    if not passage or not passage.get("available") or strike_type not in ("greater", "less"):
        return {}
    if kind == "low":
        adverse = "warm" if low_needs_cold(kind, strike_type, side) else "cold"
    elif kind == "high":
        high_needs_warm = (strike_type == "greater" and side == "YES") or (strike_type == "less" and side == "NO")
        adverse = "cold" if high_needs_warm else "warm"
    else:
        return {}
    if not passage.get(adverse):
        return {}
    ev = next((e for e in passage["events"] if e["type"] == adverse), None)
    return {"front_caution": True, "front_caution_type": adverse,
            "front_caution_note": f"CAUTION: {adverse} front expected near station on settlement day "
                                  f"({ev['basis']}, est {ev['est_local']}); soft warning only, not a rejection"}


def summarize(passage):
    """Compact dict for logs / webhooks."""
    if not passage:
        return None
    if not passage.get("available"):
        return {"available": False, "reason": passage.get("reason")}
    return {"available": True, "cold": passage["cold"], "warm": passage["warm"],
            "events": [{k: e[k] for k in ("type", "est_local", "nearest_km", "basis")} for e in passage["events"]]}
