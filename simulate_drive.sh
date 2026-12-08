#!/bin/bash

BROKER="${1:-localhost}"

# Starting position: Cheyenne, Wyoming
LAT=41.1400
LON=-104.8200

SPEED=60.0
TRACK=0.0

# Simulation settings
INTERVAL=5
ITERATIONS=360

for ((i=0; i<ITERATIONS; i++)); do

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

    printf "[%3d/%d] GPS: %s, %s | Heading: %s | Speed: %s mph\n" \
        "$((i+1))" "$ITERATIONS" "$LAT" "$LON" "$TRACK" "$SPEED"

    # Move north approximately 440 feet every 5 seconds
    LAT=$(awk -v lat="$LAT" 'BEGIN {printf "%.7f", lat+0.001207}')

    sleep "$INTERVAL"
done

echo "Simulation complete."

