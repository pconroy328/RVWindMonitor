#!/bin/bash
#
#
# RV Wind Monitor - Simulate Driving
# Copyright (c) 2026 Patrick Conroy - DoNotFreezeSoftware.com
# SPDX-License-Identifier: MIT
#
#
set -euo pipefail
BROKER="${1:-localhost}"
LOCATION="${2:-cheyenne}"
MINUTES="${3:-30}"
SPEED="${4:-60}"
case "$LOCATION" in
 cheyenne) LAT=41.1400; LON=-104.8200; TRACK=0;;
 seattle) LAT=47.6062; LON=-122.3321; TRACK=180;;
 yellowstone) LAT=44.6621; LON=-111.1041; TRACK=0;;
 boise) LAT=43.6150; LON=-116.2023; TRACK=90;;
 saltlake) LAT=40.7608; LON=-111.8910; TRACK=270;;
 santafe) LAT=35.6870; LON=-105.9378; TRACK=180;;
 *) echo "Usage: $0 [broker] [cheyenne|seattle|yellowstone|boise|saltlake|santafe] [minutes] [mph]" >&2; exit 2;;
esac
exec python3 - "$BROKER" "$LOCATION" "$LAT" "$LON" "$TRACK" "$MINUTES" "$SPEED" <<'PY'
import sys, math, time, json, subprocess
from datetime import datetime
broker, location, *values = sys.argv[1:]
lat, lon, heading, minutes, speed = map(float, values)
if not all(map(math.isfinite, (minutes,speed))) or minutes<=0 or speed<0:
    raise SystemExit('Invalid duration or speed')
interval=5
start=time.monotonic()
while time.monotonic()-start < minutes*60:
    elapsed=time.monotonic()-start
    d=speed*elapsed/3600/3958.76
    p,l,h=map(math.radians,(lat,lon,heading))
    q=math.asin(math.sin(p)*math.cos(d)+math.cos(p)*math.sin(d)*math.cos(h))
    r=l+math.atan2(math.sin(h)*math.sin(d)*math.cos(p),math.cos(d)-math.sin(p)*math.sin(q))
    msg=dict(topic='GPS',version='2.0',dateTime=datetime.now().astimezone().isoformat(timespec='seconds'),mode='3D',latitude=math.degrees(q),longitude=(math.degrees(r)+180)%360-180,speed=speed,track=heading)
    subprocess.run(['mosquitto_pub','-h',broker,'-t','GPS','-m',json.dumps(msg)],check=True,timeout=10)
    print(f'{location}: {msg["latitude"]:.6f}, {msg["longitude"]:.6f} | {heading:g}° | {speed:g} mph',flush=True)
    time.sleep(interval)
PY
