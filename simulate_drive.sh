#!/bin/bash

BROKER="${1:-localhost}"
LAT=40.0503
LON=-105.0494

for ((i=0; i<120; i++)); do
    mosquitto_pub -h "$BROKER" -t GPS -m "{
        \"topic\": \"GPS\",
        \"version\": \"2.0\",
        \"dateTime\": \"$(date --iso-8601=seconds)\",
        \"mode\": \"3D\",
        \"latitude\": $LAT,
        \"longitude\": $LON,
        \"speed\": 60.0,
        \"track\": 0.0
    }"

    printf "GPS: %s, %s\n" "$LAT" "$LON"

    LAT=$(awk -v lat="$LAT" 'BEGIN {printf "%.7f", lat+0.001207}')

    sleep 5
done
