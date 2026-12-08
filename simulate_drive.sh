#!/bin/bash

BROKER="${1:-localhost}"
LAT=41.1200
LON=-104.9000
SPEED=60.0
TRACK=270.0

for ((i=0; i<120; i++)); do
    mosquitto_pub -h "$BROKER" -t GPS -m "{
        \"topic\": \"GPS\",
        \"version\": \"2.0\",
        \"dateTime\": \"$(date --iso-8601=seconds)\",
        \"mode\": \"3D\",
        \"latitude\": $LAT,
        \"longitude\": $LON,
        \"speed\": $SPEED,
        \"track\": $TRACK
    }"

    printf "GPS: %s, %s | Heading: %s | Speed: %s mph\n" \
        "$LAT" "$LON" "$TRACK" "$SPEED"

    LON=$(awk -v lon="$LON" 'BEGIN {printf "%.7f", lon-0.001602}')
    sleep 5
done
