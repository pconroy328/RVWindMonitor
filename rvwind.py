#!/usr/bin/env python3
#
#
# RV Wind Monitor
# Copyright (c) 2026 Patrick Conroy - DoNotFreezeSoftware.com
# SPDX-License-Identifier: MIT
#
#
"""RV wind monitor v0.16: risk engine + NWS alerts + WxAlerts CWOP/APRS, AWC METAR and CoAgMET + MQTT GPS + SQLite history."""
import argparse
import json
import logging
import math
import sqlite3
import threading
import time
from datetime import datetime, timezone, timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt=None

API = "https://api.wxalerts.org/stations"
EARTH_MI = 3958.7613

def elapsed_clock():
    return time.clock_gettime(time.CLOCK_BOOTTIME)

def dt(s):
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return d.astimezone(timezone.utc) if d.tzinfo else None
    except (ValueError, AttributeError, TypeError):
        return None

def bearing_distance(a, b, c, d):
    p, q = math.radians(a), math.radians(c)
    dl = math.radians(d-b)
    h = math.sin((q-p)/2)**2 + math.cos(p)*math.cos(q)*math.sin(dl/2)**2
    dist = 2*EARTH_MI*math.asin(min(1, math.sqrt(h)))
    y = math.sin(dl)*math.cos(q)
    x = math.cos(p)*math.sin(q)-math.sin(p)*math.cos(q)*math.cos(dl)
    return dist, (math.degrees(math.atan2(y, x))+360)%360

def difference(a, b):
    return abs((a-b+180)%360-180)

def series(station, variable):
    return [(stamp, row.get(variable)) for stamp, row in station["samples"]
            if row.get(variable) is not None]

def nearest_direction(directions, timestamp, max_gap=120):
    if not directions:
        return None
    closest = min(directions, key=lambda pair: abs((pair[0]-timestamp).total_seconds()))
    if abs((closest[0]-timestamp).total_seconds()) <= max_gap and 0 <= closest[1] <= 360:
        return closest[1]
    return None

def finite(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError):
        return None

def open_database(filename):
    db = sqlite3.connect(filename, timeout=10)
    db.execute("""CREATE TABLE IF NOT EXISTS observations (
        station_id TEXT NOT NULL,
        observed_at REAL NOT NULL,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        network TEXT,
        wind REAL,
        gust REAL,
        direction REAL,
        gust_direction REAL,
        sensor_height_ft REAL,
        station_name TEXT,
        PRIMARY KEY (station_id, observed_at)
    )""")
    columns = {r[1] for r in db.execute("PRAGMA table_info(observations)")}
    for name, kind in (("gust_direction", "REAL"), ("sensor_height_ft", "REAL"), ("station_name", "TEXT")):
        if name not in columns:
            db.execute(f"ALTER TABLE observations ADD COLUMN {name} {kind}")
    db.execute("CREATE INDEX IF NOT EXISTS idx_observed_at ON observations(observed_at)")
    db.commit()
    return db

def fetch_wxalerts(lat, lon, radius, max_age):
    # WxAlerts bbox is lon_min,lat_min,lon_max,lat_max.
    dlat = radius / 69.0
    dlon = radius / (69.0 * max(.1, math.cos(math.radians(lat))))
    bbox = f"{lon-dlon:.5f},{lat-dlat:.5f},{lon+dlon:.5f},{lat+dlat:.5f}"
    params = dict(bbox=bbox, sources="aprs", units="us",
                  max_age_minutes=max_age, limit=2000)
    with urlopen(Request(API+"?"+urlencode(params),
                         headers={"User-Agent":"RVWind-WxAlerts/0.7"}), timeout=30) as r:
        data = json.load(r)
    if not isinstance(data, dict) or not isinstance(data.get("stations"), list):
        raise ValueError("Unexpected WxAlerts response")
    if data.get("truncated"):
        logging.warning("WARNING: WxAlerts station results truncated")
    return data["stations"]

def fetch_awc(lat, lon, radius):
    dy = radius / 69 * 1.02
    dx = dy / max(.1, math.cos(math.radians(lat)))
    bbox = f"{lat-dy:.5f},{lon-dx:.5f},{lat+dy:.5f},{lon+dx:.5f}"
    url = "https://aviationweather.gov/api/data/metar?" + urlencode(dict(bbox=bbox, format="json", hours=2))
    with urlopen(Request(url, headers={"User-Agent":"RVWind/0.8", "Accept":"application/json"}), timeout=30) as r:
        data = [] if r.status == 204 else json.load(r)
    if not isinstance(data, list):
        raise ValueError("Unexpected AWC response")
    if len(data) >= 400:
        logging.warning("AWC: possible result limit")
    return normalize_awc(data)

def normalize_awc(data):
    rows = []
    for r in data:
        sid = r.get("icaoId")
        epoch = finite(r.get("obsTime"))
        try:
            stamp = datetime.fromtimestamp(epoch, timezone.utc) if epoch is not None else dt(r.get("obsTime"))
        except (ValueError, OverflowError, OSError):
            continue
        if not sid or stamp is None:
            continue
        w, g = finite(r.get("wspd")), finite(r.get("wgst"))
        rows.append(dict(station_id="awc:"+sid, network="AWC", lat=r.get("lat"), lon=r.get("lon"),
                         observed_at=stamp.isoformat(), wind_speed=w*1.150779448 if w is not None else None,
                         wind_gust=g*1.150779448 if g is not None else None, wind_direction=r.get("wdir")))
    return rows

class CoAgMET:
    def __init__(self, radius):
        self.radius = radius
        self.metadata = None
        self.refreshed = 0

    def fetch(self, path, params):
        url = "https://coagmet.colostate.edu/data/" + path + "?" + urlencode(params)
        with urlopen(Request(url, headers={"User-Agent": "RVWind/0.9"}), timeout=30) as response:
            data = json.load(response)
        if not isinstance(data, dict):
            raise ValueError("Unexpected CoAgMET response")
        return data

    def __call__(self, gps):
        if self.metadata is None or elapsed_clock() - self.refreshed >= 86400:
            metadata = self.fetch("metadata.json", {"units": "us"})
            if not any(isinstance(m, dict) and "lat" in m and "lon" in m for m in metadata.values()):
                raise ValueError("Unexpected CoAgMET metadata")
            self.metadata = metadata
            self.refreshed = elapsed_clock()
        nearby = {}
        for sid, m in self.metadata.items():
            if not isinstance(m, dict) or m.get("active") not in (True, "active"):
                continue
            lat, lon = finite(m.get("lat")), finite(m.get("lon"))
            if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
                continue
            if bearing_distance(gps["latitude"], gps["longitude"], lat, lon)[0] <= self.radius:
                nearby[sid] = m
        if not nearby:
            return None  # Outside coverage, not a provider failure.
        now = datetime.now(timezone.utc)
        data = self.fetch("5min.json", dict(stations=",".join(nearby),
            fields="windSpeed,windDir,gustSpeed,gustDir", units="us", tz="utc",
            **{"from": (now-timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M"),
               "to": now.strftime("%Y-%m-%dT%H:%M")}))
        if data.get("units") != "us" or data.get("timezone") != "utc":
            raise ValueError("Unexpected CoAgMET units/timezone")
        rows = []
        for sid, m in nearby.items():
            block = data.get(sid, data if data.get("station") == sid else {})
            if not isinstance(block, dict):
                continue
            for i, t in enumerate(block.get("time", data.get("time", []))):
                try:
                    stamp = datetime.fromisoformat(t.replace("Z", "+00:00"))
                    if stamp.tzinfo is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                except (ValueError, TypeError, AttributeError):
                    continue
                def get(key):
                    vals = block.get(key, [])
                    return finite(vals[i]) if isinstance(vals, list) and i < len(vals) else None
                rows.append(dict(station_id="coagmet:"+sid, network="CoAgMET",
                    lat=m["lat"], lon=m["lon"], observed_at=stamp.isoformat(),
                    wind_speed=get("windSpeed"), wind_gust=get("gustSpeed"),
                    wind_direction=get("windDir"), gust_direction=get("gustDir"),
                    sensor_height_ft=m.get("anemometerHeight"), station_name=m.get("name")))
        return rows

def save_observations(db, stations, now):
    saved = 0
    for s in stations:
        sid = str(s.get("station_id") or "").strip()
        lat, lon = finite(s.get("lat")), finite(s.get("lon"))
        stamp = dt(s.get("observed_at"))
        if not sid or lat is None or lon is None or stamp is None or stamp > now + timedelta(seconds=120):
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue
        wind, gust, direction = (finite(s.get(k)) for k in
                                 ("wind_speed","wind_gust","wind_direction"))
        if wind is not None and not 0 <= wind <= 250: wind = None
        if gust is not None and not 0 <= gust <= 250: gust = None
        if direction is not None and not 0 <= direction <= 360: direction = None
        if wind is None and gust is None:
            continue
        gd = finite(s.get("gust_direction"))
        if gd is not None and not 0 <= gd <= 360: gd = None
        height = finite(s.get("sensor_height_ft"))
        if height is not None and height <= 0: height = None
        observed = stamp.timestamp()
        db.execute("""INSERT INTO observations
            (station_id, observed_at, latitude, longitude, network, wind, gust, direction, gust_direction, sensor_height_ft, station_name)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(station_id, observed_at) DO UPDATE SET
            latitude=excluded.latitude, longitude=excluded.longitude,
            network=excluded.network, wind=excluded.wind,
            gust=excluded.gust, direction=excluded.direction,
            gust_direction=excluded.gust_direction, sensor_height_ft=excluded.sensor_height_ft, station_name=excluded.station_name""",
            (sid, observed, lat, lon, s.get("network"), wind, gust, direction, gd, height, s.get("station_name")))
        saved += 1
    db.execute("DELETE FROM observations WHERE observed_at < ?",
               (int(now.timestamp())-24*3600,))
    db.commit()
    return saved

def cached_stations(db, gps, radius, now, history_window):
    cutoff = int(now.timestamp()) - (history_window+2)*60
    rows = db.execute("""SELECT station_id, observed_at, latitude, longitude,
                                network, wind, gust, direction, gust_direction, sensor_height_ft, station_name
                         FROM observations WHERE observed_at >= ?
                         ORDER BY observed_at""", (cutoff,)).fetchall()
    stations = {}
    for sid, epoch, lat, lon, network, wind, gust, direction, gd, height, name in rows:
        if bearing_distance(gps["latitude"],gps["longitude"],lat,lon)[0] > radius:
            continue
        station = stations.setdefault(sid, {
            "id": sid, "name": name or f"{network or 'APRS'} {sid}", "sensor_height_ft":height,
            "latitude":lat, "longitude":lon, "network":network, "samples":[]})
        station["latitude"], station["longitude"] = lat, lon
        station["samples"].append((datetime.fromtimestamp(epoch,timezone.utc),
                                   dict(wind_speed=wind, wind_gust=gust, wind_direction=direction, gust_direction=gd)))
    return list(stations.values())

def analyze(stations, gps, now, args):
    local, ahead = [], []
    stages = [(args.ahead_radius, args.half_angle, "primary")]
    for radius, angle, label in [(40,45,"expanded"),(50,60,"extended")]:
        stage = (min(args.collection_radius,max(args.ahead_radius,radius)), max(args.half_angle,angle), label)
        if stage[:2] != stages[-1][:2]: stages.append(stage)
    max_radius, max_angle, _ = stages[-1]
    counts = dict(stations_received=len(stations), no_recent_wind=0, no_gust_in_window=0)
    for s in stations:
        try:
            lat, lon = float(s["latitude"]), float(s["longitude"])
            if not (math.isfinite(lat) and math.isfinite(lon)):
                continue
        except (KeyError, TypeError, ValueError):
            continue
        dist, bearing = bearing_distance(gps["latitude"], gps["longitude"], lat, lon)
        if dist > max_radius:
            continue
        zone = "local" if dist <= args.local_radius else (
            "ahead" if gps["heading_valid"] and difference(bearing, gps["track"]) <= max_angle else None)
        if not zone:
            continue
        speeds = series(s, "wind_speed")
        gusts = series(s, "wind_gust")
        directions = series(s, "wind_direction")
        # The same API response supplies both 30- and 60-minute histories.
        def age_minutes(t):
            return (now-t).total_seconds()/60
        usable_age = args.awc_max_age if s.get("network") == "AWC" else args.primary_window if s.get("network") == "CoAgMET" else args.max_age
        speeds = [v for v in speeds if -2 <= age_minutes(v[0]) <= max(args.history_window, usable_age)]
        gusts = [v for v in gusts if -2 <= age_minutes(v[0]) <= args.history_window]
        directions = [v for v in directions if -2 <= age_minutes(v[0]) <= max(args.history_window, usable_age)]
        latest_speed = speeds[-1] if speeds else None
        latest_gust = gusts[-1] if gusts else None
        latest_any = max([v[0] for v in (latest_speed, latest_gust) if v], default=None)
        if latest_any is None or age_minutes(latest_any) > usable_age:
            counts["no_recent_wind"] += 1
            continue
        gusts30 = [v for v in gusts if age_minutes(v[0]) <= args.primary_window]
        if not gusts30:
            counts["no_gust_in_window"] += 1

        gust_directions = series(s, "gust_direction")
        def direction_for(t, is_gust=False):
            actual = nearest_direction(gust_directions, t, 0) if is_gust else None
            if actual is not None:
                return actual, "measured"
            fallback = nearest_direction(directions, t, 0 if s.get("network") in ("AWC", "CoAgMET") else 120)
            return fallback, ("sustained_proxy" if is_gust else "measured") if fallback is not None else None

        def wind_stats(samples, is_gust=False):
            peak = max(samples, key=lambda v: v[1]) if samples else None
            cross_values = []
            for t, gust in samples:
                direction, _ = direction_for(t, is_gust)
                if direction is not None and gps["heading_valid"]:
                    cross_values.append((t, abs(gust*math.sin(
                        math.radians(direction-gps["track"])))))
            max_cross = max(cross_values, key=lambda v: v[1]) if cross_values else None
            peak_dir = direction_for(peak[0], is_gust)[0] if peak else None
            peak_cross = (abs(peak[1]*math.sin(math.radians(peak_dir-gps["track"])))
                          if peak and peak_dir is not None and gps["heading_valid"] else None)
            return peak, peak_cross, max_cross

        peak30, peak_cross30, max_cross30 = wind_stats(gusts30, True)
        peak60, peak_cross60, max_cross60 = wind_stats(gusts, True)
        speed30, _, speed_cross30 = wind_stats([v for v in speeds if age_minutes(v[0]) <= args.primary_window])
        speed60, _, speed_cross60 = wind_stats([v for v in speeds if age_minutes(v[0]) <= args.history_window])
        latest_direction = nearest_direction(directions, latest_speed[0], 0) if latest_speed else None
        sustained_cross = abs(latest_speed[1]*math.sin(math.radians(latest_direction-gps["track"]))) if latest_speed and latest_direction is not None and gps["heading_valid"] else None
        name = s.get("name") or ""
        row = dict(
            id=s.get("id"), name=name, latitude=lat, longitude=lon, network=s.get("network"),
            sensor_height_ft=s.get("sensor_height_ft"),
            latest_gust_direction=direction_for(latest_gust[0], True)[0] if latest_gust else None,
            latest_gust_direction_source=direction_for(latest_gust[0], True)[1] if latest_gust else None,
            peak30_gust_direction_source=direction_for(peak30[0], True)[1] if peak30 else None,
            max30_crosswind_direction_source=direction_for(max_cross30[0], True)[1] if max_cross30 else None,
            peak60_gust_direction_source=direction_for(peak60[0], True)[1] if peak60 else None,
            max60_crosswind_direction_source=direction_for(max_cross60[0], True)[1] if max_cross60 else None,
            sustained_crosswind_mph=round(sustained_cross,1) if sustained_cross is not None else None,
            wind_age_min=round(age_minutes(latest_speed[0]),1) if latest_speed else None,
            peak30_wind_mph=speed30[1] if speed30 else None,
            max30_sustained_crosswind_mph=round(speed_cross30[1],1) if speed_cross30 else None,
            peak60_wind_mph=speed60[1] if speed60 else None,
            max60_sustained_crosswind_mph=round(speed_cross60[1],1) if speed_cross60 else None,
            distance_miles=round(dist, 1), bearing=round(bearing),
            _distance=dist, _offset=difference(bearing,gps["track"]) if gps["heading_valid"] else None,
            roadside_hint="RWS" in name.upper() or "RWIS" in name.upper(),
            wind_mph=latest_speed[1] if latest_speed else None,
            latest_gust_mph=latest_gust[1] if latest_gust else None,
            latest_gust_time=latest_gust[0].isoformat() if latest_gust else None,
            peak30_gust_mph=peak30[1] if peak30 else None,
            peak30_crosswind_mph=round(peak_cross30,1) if peak_cross30 is not None else None,
            max30_crosswind_mph=round(max_cross30[1],1) if max_cross30 else None,
            peak60_gust_mph=peak60[1] if peak60 else None,
            peak60_crosswind_mph=round(peak_cross60,1) if peak_cross60 is not None else None,
            max60_crosswind_mph=round(max_cross60[1],1) if max_cross60 else None,
            peak_time=peak30[0].isoformat() if peak30 else None,
            peak60_time=peak60[0].isoformat() if peak60 else None,
            latest_time=latest_any.isoformat(),
            latest_age_min=round(age_minutes(latest_any),1),
            peak_age_min=round(age_minutes(peak30[0]),1) if peak30 else None,
            peak60_age_min=round(age_minutes(peak60[0]),1) if peak60 else None,
            fresh_usable=any(age_minutes(t) <= args.max_age and direction_for(t)[0] is not None for t,v in speeds) or any(age_minutes(t) <= args.max_age and direction_for(t,True)[0] is not None for t,v in gusts30),
            gust_sample_count=len(gusts30),
            gust_sample_count_60=len(gusts))
        (local if zone=="local" else ahead).append(row)
    candidates = ahead
    for radius, angle, stage in stages:
        ahead = [r for r in candidates if r["_distance"] <= radius and r["_offset"] <= angle]
        if not gps["heading_valid"] or sum(r["fresh_usable"] for r in ahead) >= 3: break
    for r in local + candidates:
        r.pop("_distance"); r.pop("_offset")
    def best(rows, field):
        eligible = [r for r in rows if r[field] is not None and (not field.startswith(("peak30", "max30")) or r["network"] != "AWC" or r["fresh_usable"])]
        return max(eligible, key=lambda r:r[field]) if eligible else None
    def zone_summary(rows):
        n=sum(r["fresh_usable"] for r in rows)
        return dict(station_count=len(rows), fresh_usable_count=n,
                    aged_metar=[dict(id=r["id"], age_min=r["latest_age_min"], wind_mph=r["wind_mph"], gust_mph=r["latest_gust_mph"]) for r in rows if r["network"]=="AWC" and r["latest_age_min"]>args.max_age],
                    coverage=("unknown" if n==0 else "limited" if n<3 else "moderate" if n<5 else "good"),
                    max_peak_gust=best(rows,"peak30_gust_mph"),
                    max_sustained_wind=best(rows,"peak30_wind_mph"),
                    max_sustained_crosswind=best(rows,"max30_sustained_crosswind_mph"),
                    max_sustained_wind_60=best(rows,"peak60_wind_mph"),
                    max_sustained_crosswind_60=best(rows,"max60_sustained_crosswind_mph"),
                    network_counts={net:sum(r["network"]==net for r in rows) for net in set(r["network"] or "unknown" for r in rows)},
                    stations=rows,
                    max_crosswind=best(rows,"max30_crosswind_mph"),
                    max_peak_gust_60=best(rows,"peak60_gust_mph"),
                    max_crosswind_60=best(rows,"max60_crosswind_mph"),
                    top_gusts=sorted(rows,key=lambda r:r["peak30_gust_mph"] or -1,reverse=True)[:5])
    return dict(timestamp=now.isoformat(), source="LIVE", units="mph",
                primary_window_minutes=args.primary_window,
                history_window_minutes=args.history_window,
                gps=gps, local=zone_summary(local),
                ahead=dict(zone_summary(ahead), search=dict(stage=stage, min_miles=args.local_radius, max_miles=radius, half_angle=angle)), diagnostics=counts,
                note="Station observations, not measured at RV or guaranteed to lie on route. Crosswind assumes current heading.")

NWS_EVENTS = {
    'Extreme Wind Warning': 'critical', 'High Wind Warning': 'high',
    'High Wind Watch': 'elevated', 'Wind Advisory': 'elevated',
    'Dust Storm Warning': 'critical', 'Blowing Dust Warning': 'high',
    'Blowing Dust Advisory': 'elevated', 'Severe Thunderstorm Warning': 'high',
    'Severe Thunderstorm Watch': 'elevated', 'Tornado Warning': 'critical',
    'Tornado Watch': 'elevated',
}

def destination(lat, lon, heading, miles):
    p, l, b = map(math.radians, (lat, lon, heading))
    d = miles / EARTH_MI
    q = math.asin(math.sin(p)*math.cos(d)+math.cos(p)*math.sin(d)*math.cos(b))
    r = l + math.atan2(math.sin(b)*math.sin(d)*math.cos(p), math.cos(d)-math.sin(p)*math.sin(q))
    return math.degrees(q), (math.degrees(r)+180)%360-180

def nws_points(gps, args):
    lat, lon = gps['latitude'], gps['longitude']
    points = [('current', lat, lon)]
    if gps['heading_valid']:
        for distance in ((args.local_radius+args.ahead_radius)/2, args.ahead_radius):
            for offset in (-args.half_angle, 0, args.half_angle):
                points.append(('ahead', *destination(lat, lon, gps['track']+offset, distance)))
    return points

def fetch_nws(gps, args, stop):
    alerts, errors = {}, []
    points = nws_points(gps, args)
    checked = 0
    for zone, lat, lon in points:
        if stop.is_set():
            break
        try:
            url = 'https://api.weather.gov/alerts/active?' + urlencode({'point': f'{lat:.4f},{lon:.4f}'})
            with urlopen(Request(url, headers={'User-Agent': args.nws_user_agent, 'Accept': 'application/geo+json'}), timeout=8) as response:
                data = json.load(response)
            if not isinstance(data.get('features'), list) or data.get('pagination', {}).get('next'):
                raise ValueError('Incomplete NWS response')
            for feature in data['features']:
                p = feature['properties']
                event = p.get('event')
                if event not in NWS_EVENTS or p.get('status') != 'Actual':
                    continue
                ident = p.get('id') or feature.get('id')
                expires = dt(p.get('expires'))
                if not ident or expires is None:
                    raise ValueError('Missing alert identifier or expiration')
                if expires <= datetime.now(timezone.utc):
                    continue
                if ident not in alerts:
                    alerts[ident] = {k: p.get(k) for k in ('event','severity','urgency','certainty','effective','onset','ends','expires','headline','description','instruction','areaDesc')}
                    alerts[ident].update(id=ident, priority=NWS_EVENTS[event], relevance=[])
                if zone not in alerts[ident]['relevance']:
                    alerts[ident]['relevance'].append(zone)
            checked += 1
        except Exception as e:
            errors.append(f'{zone} {lat:.4f},{lon:.4f}: {e}')
    return dict(alerts=list(alerts.values()), checked=checked, requested=len(points), errors=errors)


RISK_NAMES = ('normal', 'caution', 'high', 'severe')
RISK_FIELDS = (('max_sustained_crosswind','max30_sustained_crosswind_mph'),
               ('max_crosswind','max30_crosswind_mph'),
               ('max_peak_gust','peak30_gust_mph'))

def duration(s):
    import re
    m = re.fullmatch(r'P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?', s)
    if not m:
        raise ValueError('Unsupported duration: '+s)
    d,h,mn,sec = (float(x or 0) for x in m.groups())
    return timedelta(days=d,hours=h,minutes=mn,seconds=sec)

def value_at(series, when):
    for item in series.get('values', []):
        start, span = item['validTime'].split('/')
        start = dt(start)
        end = dt(span) if not span.startswith('P') else start + duration(span)
        if start <= when < end:
            return item['value']
    return None

def mph(value, unit):
    if value is None: return None
    factors = {'km_h-1': 0.621371192, 'm_s-1': 2.23693629, 'kn': 1.15077945, 'mi_h-1': 1}
    return value * factors[unit.split(':')[-1]]


def forecast_changed(a,b):
    return (bearing_distance(a['latitude'],a['longitude'],b['latitude'],b['longitude'])[0]>=5
            or a['heading_valid']!=b['heading_valid'] or (b['heading_valid'] and difference(a['track'],b['track'])>=30))

def forecast_summary(points, requested, args):
    fields=('sustained_crosswind_mph','gust_crosswind_mph','total_gust_mph')
    out={k:max((p[k] for p in points if p.get(k) is not None),default=None) for k in fields}
    complete=sum(all(p.get(k) is not None for k in fields) for p in points)
    rank=max((sum(v>=t for t in ts) for k,ts in zip(fields,(args.sustained_thresholds,args.crosswind_thresholds,args.gust_thresholds)) if (v:=out[k]) is not None),default=0)
    out.update(level=RISK_NAMES[rank] if rank or (requested and complete==requested) else 'unknown',points_requested=requested,points_successful=complete,points=points)
    return out

class GridForecast:
    def __init__(self,args):
        self.args=args
        self.cache={}
        self.stats=dict(http_requests=0,cache_hits=0,cache_misses=0,refreshes=0)
    def get(self,url,ttl):
        now=elapsed_clock()
        self.cache={k:v for k,v in self.cache.items() if now-v[0]<86400}
        if url in self.cache and now-self.cache[url][0]<ttl:
            self.stats["cache_hits"]+=1
            return self.cache[url][1]
        self.stats["cache_misses"]+=1
        self.stats["http_requests"]+=1
        with urlopen(Request(url,headers={'User-Agent':self.args.nws_user_agent,'Accept':'application/geo+json'}),timeout=8) as response:
            data=json.load(response)['properties']
        self.cache[url]=(elapsed_clock(),data)
        return data
    def fetch(self,gps,stop):
        a=self.args; points=[]; errors=[]
        self.stats["refreshes"]+=1
        samples=[('local',0,0)]
        if gps['heading_valid']:
            samples += [('local',a.local_radius,0)] + [('ahead',d,o) for d in ((a.local_radius+a.ahead_radius)/2,a.ahead_radius) for o in (-a.half_angle,0,a.half_angle)]
        for zone,d,o in samples:
            if stop.is_set(): break
            lat,lon=destination(gps['latitude'],gps['longitude'],gps['track']+o,d)
            try:
                point=self.get(f'https://api.weather.gov/points/{lat:.4f},{lon:.4f}',86400)
                url=point['forecastGridData']
                if not url.startswith('https://api.weather.gov/gridpoints/'): raise ValueError('Unexpected grid URL')
                grid=self.get(url,a.forecast_interval)
                points.append(dict(zone=zone,distance_miles=d,latitude=lat,longitude=lon,grid_id=f"{point['gridId']}/{point['gridX']},{point['gridY']}",grid=grid, retrieved=self.cache[url][0]))
            except Exception as e: errors.append(f'{lat:.4f},{lon:.4f}: {e}')
        return dict(points=points,errors=errors,statistics=self.stats.copy(),requested={z:sum(x[0]==z for x in samples) for z in ('local','ahead')})

def forecast_view(batch,gps,args,now,clock):
    out=dict(source='NWS_GRID',status='disabled' if args.no_forecast else 'unknown',errors=batch.get('errors',[]),scope='sampled points; not a route forecast',gust_direction_source='sustained_proxy')
    origin=batch.get('gps'); age=clock-batch.get('fetched',0)
    valid=bool(gps and origin and not forecast_changed(origin,gps) and age<=args.forecast_interval+90)
    out.update(statistics=batch.get('statistics',{}), retrieval_age_seconds=round(age,1) if origin else None, geometry=dict(local_miles=args.local_radius,ahead_miles=args.ahead_radius,half_angle=args.half_angle))
    if origin: out['status']='stale' if not valid else 'ok'
    for z in ('local','ahead'):
        rows=[]; requested=batch.get('requested',{}).get(z,0)
        for p in batch.get('points',[]) if valid else []:
            if p['zone']!=z: continue
            try:
                grid=p['grid']; updated=dt(grid['updateTime']); hours=(now-updated).total_seconds()/3600
                if not -0.1<=hours<=24: continue
                distance,bearing=bearing_distance(gps['latitude'],gps['longitude'],p['latitude'],p['longitude'])
                if z=='ahead' and (distance<=args.local_radius or distance>args.ahead_radius+5 or difference(bearing,gps['track'])>args.half_angle+15): continue
                if z=='local' and distance>args.local_radius+5: continue
                eta=now+timedelta(hours=distance/max(gps['speed_mph'],1)) if gps['heading_valid'] and z=='ahead' else now
                def speed(key):
                    series=grid.get(key,{}); v=value_at(series,eta)
                    return finite(mph(v,series['uom'])) if v is not None else None
                w,g= speed('windSpeed'),speed('windGust'); direction=finite(value_at(grid.get('windDirection',{}),eta))
                def cross(v):
                    return abs(v*math.sin(math.radians(direction-gps['track']))) if gps['heading_valid'] and v is not None and direction is not None else None
                rows.append(dict(**{k:v for k,v in p.items() if k not in ('grid','retrieved')},actual_distance_miles=round(distance,2),retrieval_age_seconds=round(clock-p.get('retrieved',batch['fetched']),1),eta=eta.isoformat(),update_time=updated.isoformat(),update_age_hours=round(hours,2),wind_mph=w,direction=direction,sustained_crosswind_mph=cross(w),gust_crosswind_mph=cross(g),total_gust_mph=g))
            except (ValueError,TypeError,KeyError,AttributeError): continue
        out[z]=forecast_summary(rows,requested,args)
    if valid:
        n=sum(out[z]['points_successful'] for z in ('local','ahead')); total=sum(out[z]['points_requested'] for z in ('local','ahead'))
        out['status']='ok' if n==total and total else 'partial' if any(out[z]['points'] for z in ('local','ahead')) else 'error'
        if batch.get('errors') and out['status']=='ok': out['status']='partial'
        if out['status']=='ok' and any(p['update_age_hours']>=12 for z in ('local','ahead') for p in out[z]['points']): out['status']='aged'
    return out

def retain_forecast_warning(view, history, now):
    for z in ('local','ahead'):
        r=view[z]
        complete=r['points_requested']>0 and r['points_successful']==r['points_requested']
        if r['level'] in ('high','severe'):
            history[z]=dict(level=r['level'],gust_crosswind_mph=r['gust_crosswind_mph'],timestamp=now.isoformat())
        elif complete:
            history.pop(z,None)
        r['historical_warning']=history.get(z) if not complete else None
    return view

class RiskEngine:
    def __init__(self, args):
        self.args = args
        self.thresholds = (args.sustained_thresholds, args.crosswind_thresholds, args.gust_thresholds)
        self.state = {z: dict(level=0, since=None) for z in ('local','ahead')}

    def update(self, result, clock):
        output = {}
        previous = getattr(self,"last_clock",None)
        self.last_clock = clock
        if previous is not None and clock-previous > 15:
            for state in self.state.values(): state["since"] = None
        for zone, state in self.state.items():
            summary = result[zone]
            values = [finite((summary.get(key) or {}).get(field)) for key,field in RISK_FIELDS]
            raw = max(sum(v >= t for t in ts) if v is not None else 0
                      for v,ts in zip(values,self.thresholds))
            complete = (summary['fresh_usable_count'] > 0 and summary['coverage'] != 'unknown'
                        and all(v is not None for v in values) and result['gps']['heading_valid'])
            old = state['level']
            if raw > old:
                state.update(level=raw, since=None)
            elif raw < old and complete and all(v < ts[old-1]-self.args.clear_margin for v,ts in zip(values,self.thresholds)):
                if state['since'] is None: state['since'] = clock
                if clock-state['since'] >= self.args.clear_seconds:
                    state.update(level=raw, since=None)
            else:
                state['since'] = None
            level = state['level']
            output[zone] = dict(level=RISK_NAMES[level] if level or complete else 'unknown',
                                raw_level=RISK_NAMES[raw] if raw or complete else 'unknown',
                                data_complete=complete, coverage=summary['coverage'],
                                sustained_crosswind_mph=values[0], gust_crosswind_mph=values[1],
                                total_gust_mph=values[2], held=level>raw,
                                clearing_seconds_remaining=max(0,self.args.clear_seconds-(clock-state['since'])) if state['since'] is not None else None)
        nws = result.get('nws_alerts', {})
        priorities = {'elevated':1,'high':2,'critical':3}
        output['official'] = dict(status=nws.get('status','unknown'),
            priority=max((a.get('priority') for a in nws.get('alerts',[]) if a.get('priority') in priorities),key=priorities.get,default=None))
        output['experimental'] = True
        return output


def self_test(args):
    now = datetime(2026,1,1,tzinfo=timezone.utc)
    gps = dict(latitude=40.05,longitude=-105.05,track=90,heading_valid=True,speed_mph=55)
    def station(gust=10, direction=0, wind=5, miles=2, age=1):
        lat,lon=destination(gps['latitude'],gps['longitude'],90,miles)
        return dict(id='test',latitude=lat,longitude=lon,network='CoAgMET',samples=[(now-timedelta(minutes=age),dict(wind_speed=wind,wind_gust=gust,wind_direction=direction,gust_direction=direction))])
    def run(stations, engine=None, clock=0, alerts=None, heading=90, failed=False):
        result=analyze(stations,dict(gps,track=heading),now,args)
        if failed:
            for z in ('local','ahead'): result[z]['coverage']='unknown'
        result['nws_alerts']=dict(status='ok',alerts=alerts or [])
        return (engine or RiskEngine(args)).update(result,clock)
    def check(name, actual, expected):
        if actual != expected: raise AssertionError(f'{name}: {actual!r} != {expected!r}')
        print('PASS:',name)
    for gust,expected in [(10,'normal'),(25,'caution'),(35,'high'),(45,'severe')]:
        check(f'{gust} mph crosswind',run([station(gust)])['local']['level'],expected)
    check('45 mph headwind',run([station(45,90)])['local']['level'],'high')
    check('ahead warning',run([station(45,miles=20)])['ahead']['level'],'severe')
    check('missing direction',run([station(45,None)])['local']['level'],'high')
    check('missing direction crosswind',run([station(45,None)])['local']['gust_crosswind_mph'],None)
    check('no observations',run([])['local']['level'],'unknown')
    check('stale calm observations',run([station(age=25)])['local']['level'],'unknown')
    check('official warning independent',run([station()],alerts=[dict(priority='high')])['official']['priority'],'high')
    check('heading change',run([station(45)],heading=0)['local']['level'],'high')
    check('provider failure',run([station()],failed=True)['local']['level'],'unknown')
    e=RiskEngine(args)
    check('immediate escalation',run([station(35)],e,0)['local']['level'],'high')
    check('margin prevents clearing',run([station(29)],e,200)['local']['level'],'high')
    check('clearing starts',run([station()],e,201)['local']['level'],'high')
    for tick in range(206,320,5): run([station()],e,tick)
    check('hold before timeout',run([station()],e,320)['local']['level'],'high')
    check('clear at timeout',run([station()],e,321)['local']['level'],'normal')
    run([station(45)],e,322)
    check('missing data retains hazard',run([],e,500)['local']['level'],'severe')
    fix=dict(gps,gps_time=now.isoformat())
    st=dict(gps=fix,received=100)
    check('GPS fresh',gps_snapshot(st,30,110,now+timedelta(seconds=10))[1]['status'],'ok')
    check('GPS timeout',gps_snapshot(st,30,131,now+timedelta(seconds=31))[0],None)
    check('old fix despite recent receipt',gps_snapshot(st,30,101,now+timedelta(seconds=31))[0],None)
    check('GPS startup',gps_snapshot(dict(gps=None,received=0),30,100,now)[1]['status'],'unknown')
    check('GPS recovery',gps_snapshot(dict(gps=dict(fix,gps_time=(now+timedelta(seconds=32)).isoformat()),received=132),30,132,now+timedelta(seconds=32))[1]['status'],'ok')
    empty=analyze([],dict(heading_valid=False),now,args)
    check('GPS loss retains severe warning',e.update(empty,501)['local']['level'],'severe')
    check('GPS loss invalidates normal',RiskEngine(args).update(empty,501)['local']['level'],'unknown')
    check('expanded window',analyze([station(miles=35)],gps,now,args)['ahead']['search']['stage'],'extended')
    check('extended station included',analyze([station(miles=45)],gps,now,args)['ahead']['fresh_usable_count'],1)
    check('primary sufficient',analyze([station(miles=m) for m in (15,20,25,45)],gps,now,args)['ahead']['search']['stage'],'primary')
    check('expanded sufficient',analyze([station(miles=m) for m in (15,20,35)],gps,now,args)['ahead']['search']['stage'],'expanded')
    aged=station(age=25); aged['network']='AWC'
    check('aged METAR supplemental',len(analyze([aged],gps,now,args)['local']['aged_metar']),1)
    check('aged METAR excluded from primary',analyze([aged],gps,now,args)['local']['max_peak_gust'],None)
    e=RiskEngine(args); run([station(45)],e,0); run([station()],e,5)
    check('suspend does not clear warning',run([station()],e,500)['local']['level'],'severe')
    print('All offline risk and GPS tests passed.')


def gps_snapshot(state, timeout, clock, now):
    fix = state['gps']
    age = max(0, clock-state['received']) if fix else None
    fix_age = max(0, (now-dt(fix['gps_time'])).total_seconds()) if fix else None
    valid = fix is not None and max(age, fix_age) <= timeout
    return (fix.copy() if valid else None, dict(status='ok' if valid else 'stale' if fix else 'unknown',
            age_seconds=round(age,1) if age is not None else None,
            fix_age_seconds=round(fix_age,1) if fix_age is not None else None,
            last_fix=fix.copy() if fix else None))


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--broker", default="localhost")
    p.add_argument("--port", type=int, default=1883)
    p.add_argument("--gps-topic", default="GPS")
    p.add_argument("--output-topic", default="WEATHER/WIND/RV")
    p.add_argument("--interval", type=int, default=180)
    p.add_argument("--awc-interval", type=int, default=300)
    p.add_argument("--awc-max-age", type=int, default=75)
    p.add_argument("--collection-radius", type=float, default=50)
    p.add_argument("--coagmet-interval", type=int, default=300)
    p.add_argument("--no-coagmet", action="store_true")
    p.add_argument("--no-awc", action="store_true")
    p.add_argument("--database", default="rvwind_history_v12.sqlite3")
    p.add_argument("--fetch-max-age", type=int, default=60,
                   help="WxAlerts max station observation age (minutes)")
    p.add_argument("--primary-window", type=int, default=30)
    p.add_argument("--history-window", type=int, default=60)
    p.add_argument("--max-age", type=int, default=20)
    p.add_argument("--local-radius", type=float, default=10)
    p.add_argument("--ahead-radius", type=float, default=30)
    p.add_argument("--half-angle", type=float, default=30)
    p.add_argument("--min-heading-speed", type=float, default=5)
    p.add_argument("--simulate", action="store_true")
    p.add_argument("--lat", type=float, default=40.0503)
    p.add_argument("--lon", type=float, default=-105.0494)
    p.add_argument("--speed", type=float, default=55)
    p.add_argument("--heading", type=float, default=90)
    p.add_argument("--no-mqtt", action="store_true", help="Standalone simulation")
    p.add_argument("--nws-interval", type=int, default=300)
    p.add_argument("--no-nws", action="store_true")
    p.add_argument("--nws-user-agent", default="RVWind/0.16 (personal RV weather monitor)")
    p.add_argument('--self-test', action='store_true', help='Offline deterministic risk tests')
    p.add_argument('--sustained-thresholds', nargs=3, type=float, default=(15,25,35))
    p.add_argument('--crosswind-thresholds', nargs=3, type=float, default=(20,30,40))
    p.add_argument('--gust-thresholds', nargs=3, type=float, default=(30,40,50))
    p.add_argument('--clear-margin', type=float, default=3)
    p.add_argument('--clear-seconds', type=float, default=120)
    p.add_argument('--gps-timeout', type=float, default=30)
    p.add_argument('--log-level', choices=['DEBUG','INFO','WARNING','ERROR'], default='INFO')
    p.add_argument("--no-forecast", action="store_true")
    p.add_argument("--forecast-interval", type=int, default=600)
    args=p.parse_args()
    if args.forecast_interval<60: p.error("Forecast interval must be >=60 seconds")
    logging.basicConfig(level=args.log_level, format='%(asctime)s %(levelname)s %(message)s')
    if not math.isfinite(args.gps_timeout) or args.gps_timeout <= 0: p.error('Invalid GPS timeout')
    for ts in (args.sustained_thresholds,args.crosswind_thresholds,args.gust_thresholds):
        if not all(math.isfinite(t) for t in ts) or not 0 <= args.clear_margin < ts[0] < ts[1] < ts[2]:
            p.error('Thresholds must be finite, increasing and above clearing margin')
    if not math.isfinite(args.clear_seconds) or args.clear_seconds < 0: p.error('Invalid clearing duration')
    if args.self_test:
        # Fixed defaults make regression tests independent of CLI tuning.
        args=p.parse_args([])
        self_test(args)
        return
    risk_engine=RiskEngine(args)
    if args.nws_interval < 60: p.error("NWS interval must be at least 60 seconds")
    if args.no_mqtt and not args.simulate:
        p.error("--no-mqtt requires --simulate")
    if not (-90<=args.lat<=90 and -180<=args.lon<=180 and math.isfinite(args.heading) and 0<=args.speed<200 and args.interval>0):
        p.error("Invalid simulation parameters or interval")
    if args.awc_interval < 60 or args.awc_max_age < args.max_age:
        p.error("Invalid AWC interval or age")
    if args.history_window < args.primary_window:
        p.error("--history-window must be >= --primary-window")
    if not 0 < args.local_radius <= args.ahead_radius <= args.collection_radius or args.coagmet_interval < 60:
        p.error("Invalid radii or CoAgMET interval")
    db=open_database(args.database)
    lock=threading.Lock()
    state={"gps":None, "received":0, "stations":None, "fetched":0, "fetch_lat":None, "fetch_lon":None}
    def on_connect(client, userdata, flags, rc, properties=None):
        if rc == 0:
            if not args.simulate: client.subscribe(args.gps_topic)
            logging.info(f"Connected to {args.broker}; subscribed to {args.gps_topic}")
        else:
            logging.warning(f"MQTT connection error: {rc}")
    def on_disconnect(client, userdata, rc):
        if rc: logging.warning('MQTT disconnected: %s; reconnecting', rc)
    def on_message(client, userdata, msg):
        if args.simulate or msg.retain: return
        try:
            packet=json.loads(msg.payload)
            lat=float(packet["latitude"])
            lon=float(packet["longitude"])
            speed=float(packet["speed"])  # User's feed already uses mph
            track=float(packet["track"])
            if not all(map(math.isfinite,(lat,lon,speed,track))) or not(-90<=lat<=90 and -180<=lon<=180 and 0<=speed<200):
                return
            if packet.get("mode") not in ("2D","3D"):
                return
            fix_time=dt(packet.get("dateTime"))
            if fix_time is None or not -5 <= (datetime.now(timezone.utc)-fix_time).total_seconds() <= args.gps_timeout:
                return
            gps=dict(latitude=lat,longitude=lon,speed_mph=speed,track=track%360,
                     heading_valid=speed>=args.min_heading_speed,
                     gps_time=fix_time.isoformat())
            with lock:
                if state["gps"] and fix_time < dt(state["gps"]["gps_time"]): return
                state["gps"]=gps
                state["received"]=elapsed_clock()
        except (ValueError,TypeError,KeyError,json.JSONDecodeError):
            pass
    # Compatible with Paho 1.x (Ubuntu apt) and Paho 2.x legacy callbacks.
    if mqtt is None and not args.no_mqtt:
        p.error("Install paho-mqtt or use --simulate --no-mqtt")
    if args.no_mqtt:
        client=None
    elif hasattr(mqtt, "CallbackAPIVersion"):
        client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION1,client_id="rvwind-monitor")
    else:
        client=mqtt.Client(client_id="rvwind-monitor")
    if not args.no_mqtt:
        client.on_connect=on_connect
        client.on_message=on_message
        client.on_disconnect=on_disconnect
        client.reconnect_delay_set(min_delay=1,max_delay=60)
        client.connect_async(args.broker,args.port,keepalive=60)
        client.loop_start()
    logging.info("Simulation active." if args.simulate else "Waiting for fresh GPS. Ctrl+C to stop.")
    stop = threading.Event()
    providers = {"WxAlerts": (args.interval, lambda g: fetch_wxalerts(g["latitude"],g["longitude"],args.collection_radius,args.fetch_max_age))}
    if not args.no_awc:
        providers["AWC"] = (args.awc_interval, lambda g: fetch_awc(g["latitude"],g["longitude"],args.collection_radius))
    if not args.no_coagmet:
        providers["CoAgMET"] = (args.coagmet_interval, CoAgMET(args.collection_radius))
    health = {name: dict(status="unknown", error=None, consecutive_failures=0, fetched=0) for name in providers}
    def current_snapshot():
        if args.simulate:
            fix = dict(latitude=args.lat,longitude=args.lon,speed_mph=args.speed,track=args.heading%360,heading_valid=args.speed>=args.min_heading_speed,gps_time=datetime.now(timezone.utc).isoformat())
            return fix, dict(status='simulated',age_seconds=0,fix_age_seconds=0,last_fix=fix)
        with lock:
            return gps_snapshot(state,args.gps_timeout,elapsed_clock(),datetime.now(timezone.utc))
    def current_gps():
        return current_snapshot()[0]
    def wait_for_collection(gps, start, interval):
        # A 15-mile displacement consumes most of the 20-mile collection buffer.
        # Rate-limit early requests to once per 60 seconds per provider.
        while not stop.is_set():
            elapsed = elapsed_clock() - start
            if elapsed >= interval:
                return
            g = current_gps()
            if g and elapsed >= 60 and bearing_distance(
                    gps['latitude'], gps['longitude'], g['latitude'], g['longitude'])[0] >= 15:
                logging.info("GPS moved at least 15 miles; refreshing weather collection")
                return
            stop.wait(min(1, interval - elapsed))
    def worker(name, interval, fetch):
        connection = open_database(args.database)
        try:
            while not stop.is_set():
                gps = current_gps()
                if not gps:
                    stop.wait(1)
                    continue
                start = elapsed_clock()
                try:
                    fresh = fetch(gps)
                    if fresh is None:
                        with lock:
                            health[name].update(status="out_of_coverage",error=None,consecutive_failures=0,fetched=0)
                        wait_for_collection(gps, start, interval)
                        continue
                    n = save_observations(connection,fresh,datetime.now(timezone.utc))
                    with lock:
                        health[name].update(status="ok",error=None,consecutive_failures=0,fetched=elapsed_clock())
                    logging.info(f"{name}: {len(fresh)} returned, {n} saved")
                except Exception as e:
                    connection.rollback()
                    with lock:
                        health[name].update(status="error",error=str(e),consecutive_failures=health[name]["consecutive_failures"]+1)
                    logging.warning(f"{name}: request failed: {e}")
                wait_for_collection(gps, start, interval)
        finally:
            connection.close()
    threads = [threading.Thread(target=worker,args=(name,*config),daemon=True) for name,config in providers.items()]
    nws_state = dict(status="disabled" if args.no_nws else "unknown", alerts=[], checked=0, requested=0, errors=[], fetched=0, gps=None)
    def nws_worker():
        while not stop.is_set():
            gps = current_gps()
            if not gps:
                stop.wait(1)
                continue
            start = elapsed_clock()
            batch = fetch_nws(gps, args, stop)
            with lock:
                # Preserve unexpired prior alerts on partial or failed requests.
                if batch['checked'] < batch['requested']:
                    merged = {a['id']: dict(a, cached=True) for a in nws_state['alerts']}
                    merged.update({a['id']: a for a in batch['alerts']})
                    batch['alerts'] = list(merged.values())
                nws_state.update(batch, gps=gps, fetched=elapsed_clock(), status='ok' if batch['checked']==batch['requested'] else 'partial' if batch['checked'] else 'error')
            logging.info(f"NWS: {batch['checked']}/{batch['requested']} points checked, {len(batch['alerts'])} alerts")
            for error in batch['errors']: logging.warning('NWS: %s', error)
            while not stop.wait(1):
                g = current_gps()
                if elapsed_clock()-start >= args.nws_interval: break
                if g and (bearing_distance(gps['latitude'],gps['longitude'],g['latitude'],g['longitude'])[0]>=5 or gps['heading_valid']!=g['heading_valid'] or (g['heading_valid'] and difference(gps['track'],g['track'])>=30)) and elapsed_clock()-start>=60: break
    if not args.no_nws: threads.append(threading.Thread(target=nws_worker, daemon=True))
    forecast_state={}
    forecast_history={}
    def forecast_worker():
        grid=GridForecast(args)
        while not stop.is_set():
            gps=current_gps()
            if not gps:
                stop.wait(1); continue
            start=elapsed_clock()
            batch=grid.fetch(gps,stop)
            with lock:
                forecast_state.update(batch,gps=gps,fetched=elapsed_clock(),consecutive_failures=(forecast_state.get("consecutive_failures",0)+1 if batch["errors"] else 0))
            logging.info('Forecast: %s/%s grids retrieved; cumulative %s',len(batch['points']),sum(batch['requested'].values()),batch['statistics'])
            for error in batch['errors']: logging.warning('Forecast: %s',error)
            while not stop.wait(1):
                g=current_gps(); elapsed=elapsed_clock()-start
                if elapsed>=args.forecast_interval or (g and elapsed>=60 and forecast_changed(gps,g)): break
    if not args.no_forecast: threads.append(threading.Thread(target=forecast_worker,daemon=True))
    for thread in threads: thread.start()
    last_publish=0
    last_status=None
    try:
        while True:
            gps,gps_status=current_snapshot()
            if elapsed_clock()-last_publish>=5:
                history=cached_stations(db,gps,args.collection_radius,
                                        datetime.now(timezone.utc),max(args.history_window,args.awc_max_age)) if gps else []
                result=analyze(history,gps or dict(heading_valid=False),datetime.now(timezone.utc),args)
                result['gps_status']=gps_status
                result["provider"]=" + ".join(providers)
                result["history_note"]="CWOP history accumulates; AWC and CoAgMET supply historical observations. Missing gusts remain null."
                result["source"]="SIMULATED_GPS" if args.simulate else "LIVE"
                with lock:
                    h = {name: info.copy() for name,info in health.items()}
                for name, info in h.items():
                    fetched=info.pop("fetched")
                    info["age_seconds"]=round(elapsed_clock()-fetched,1) if fetched else None
                    if info["status"]=="ok" and info["age_seconds"] > providers[name][0]+90: info["status"]="stale"
                statuses=[v["status"] for v in h.values() if v["status"] != "out_of_coverage"]
                status="ok" if all(v=="ok" for v in statuses) else "degraded" if "ok" in statuses else "error" if "error" in statuses else "unknown"
                ages=[v["age_seconds"] for v in h.values() if v["age_seconds"] is not None]
                result["weather_cache_age_seconds"]=min(ages) if ages else None
                result["api_health"]=dict(status=status,providers=h,error="; ".join(v["error"] for v in h.values() if v["error"]) or None,consecutive_failures=sum(v["consecutive_failures"] for v in h.values()))
                if "ok" not in statuses:
                    for zone in ("local","ahead"):
                        result[zone]["coverage"]="unknown"
                with lock:
                    nws = nws_state.copy()
                origin = nws.pop('gps')
                fetched = nws.pop('fetched')
                nws['age_seconds'] = round(elapsed_clock()-fetched,1) if fetched else None
                nws['alerts'] = [a for a in nws['alerts'] if dt(a['expires']) > datetime.now(timezone.utc)]
                if not gps and nws['status'] != 'disabled':
                    nws['status']='stale' if origin else 'unknown'
                if gps and origin and (bearing_distance(origin['latitude'],origin['longitude'],gps['latitude'],gps['longitude'])[0]>=5 or origin['heading_valid']!=gps['heading_valid'] or (gps['heading_valid'] and difference(origin['track'],gps['track'])>=30) or nws['age_seconds']>args.nws_interval+90):
                    nws['status']='stale'
                if nws['status'] in ('stale','partial','error'):
                    nws['alerts']=[dict(a,cached=True) for a in nws['alerts']]
                nws['scope']='sampled points only; not full area coverage'
                nws['location_basis']='current_fix' if gps and nws['status']=='ok' else 'last_checked_position'
                result['nws_alerts']=nws
                logging.debug(f"NWS: {nws['status']} | {len(nws['alerts'])} relevant alerts")
                for alert in nws['alerts']:
                    logging.debug(f"  {alert['event']} | {', '.join(alert['relevance'])} | {alert['headline']}")
                with lock:
                    forecast_batch=forecast_state.copy()
                result['forecast']=forecast_view(forecast_batch,gps,args,datetime.now(timezone.utc),elapsed_clock())
                retain_forecast_warning(result['forecast'],forecast_history,datetime.now(timezone.utc))
                if not args.no_forecast:
                    f=result['forecast']; h['NWS_GRID']=dict(status=f['status'],error='; '.join(f['errors']) or None,consecutive_failures=forecast_batch.get('consecutive_failures',0),age_seconds=f['retrieval_age_seconds'])
                    statuses=[v['status'] for v in h.values() if v['status']!='out_of_coverage']
                    status='ok' if all(v=='ok' for v in statuses) else 'degraded' if any(v in ('ok','partial','aged') for v in statuses) else 'error' if 'error' in statuses else 'unknown'
                    result['api_health'].update(status=status,error='; '.join(v['error'] for v in h.values() if v['error']) or None,consecutive_failures=sum(v['consecutive_failures'] for v in h.values()))
                result['risk']=risk_engine.update(result,elapsed_clock())
                status_key=(gps_status['status'],status,nws['status'],result['risk']['local']['level'],result['risk']['ahead']['level'])
                if status_key != last_status:
                    logging.log(logging.WARNING if gps_status['status'] in ('unknown','stale') or status!='ok' or any(result['risk'][z]['level'] in ('high','severe') for z in ('local','ahead')) else logging.INFO,'GPS=%s API=%s NWS=%s local=%s ahead=%s',*status_key)
                    last_status=status_key
                logging.debug('Risk: '+ ' | '.join(f"{z}={result['risk'][z]['level']} ({result['risk'][z]['coverage']})" for z in ('local','ahead')))
                for zone in ('local','ahead'):
                    result['risk'][zone]['historical_warning'] = not result['risk'][zone]['data_complete'] and result['risk'][zone]['held']
                if not gps: result['gps']=None
                payload=json.dumps(result,separators=(",",":"),allow_nan=False)
                if not args.no_mqtt and client.is_connected():
                    rc=client.publish(args.output_topic,payload,qos=0,retain=False).rc
                    if rc != mqtt.MQTT_ERR_SUCCESS: logging.warning('MQTT publish failed: %s',rc)
                def headline(zone):
                    x=result[zone]
                    g=x["max_peak_gust"]
                    c=x["max_crosswind"]
                    return (f'{zone}: {x["station_count"]} stations | peak '
                            f'{g["peak30_gust_mph"]:.1f} mph ({g["id"]})' if g else
                            f'{zone}: {x["station_count"]} stations | no gust data') + (
                            f' | max crosswind {c["max30_crosswind_mph"]:.1f} mph ({c["id"]})' if c else '')
                provider_status = ', '.join(name+':'+info['status'] for name,info in h.items())
                logging.debug(headline("local")+f' [{result["local"]["coverage"]}]; '+headline("ahead")+f' [{result["ahead"]["coverage"]}] API={result["api_health"]["status"]} {provider_status}')
                for zone in ("local","ahead"):
                    z=result[zone]
                    c=z["max_sustained_crosswind"]
                    logging.debug(f"  {zone}: {z['network_counts']} | sustained crosswind " + (f"{c['max30_sustained_crosswind_mph']:.1f} mph ({c['id']})" if c else "--"))
                last_publish=elapsed_clock()
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("\nStopping.")
    finally:
        stop.set()
        for thread in threads: thread.join(timeout=32)
        if not args.no_mqtt:
            client.loop_stop()
            client.disconnect()
        db.close()

if __name__=="__main__":
    main()
