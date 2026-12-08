# RV Wind Monitor

A GPS-aware wind monitoring and advisory system designed for
recreational vehicles and other high-profile vehicles.

## Features

- Real-time GPS input via MQTT
- Local wind assessment within 10 miles
- Forward-looking wind assessment from 10 to 30 miles
- Sustained and gust crosswind calculations
- Rolling 30-minute and 60-minute wind history
- SQLite observation storage
- Configurable risk thresholds and hysteresis
- GPS loss detection and automatic recovery
- Weather provider failure handling
- MQTT automatic reconnection
- Standalone browser-based tablet dashboard
- Offline testing and GPS simulation

## Weather Data Sources

- WxAlerts (CWOP/APRS weather stations)
- Aviation Weather Center (METAR)
- Colorado Agricultural Meteorological Network (CoAgMET)
- National Weather Service alerts

## Requirements

- Python 3
- Paho MQTT
- MQTT broker
- MQTT WebSocket listener for the dashboard
- sqlite3

## Installation

    pip install -r requirements.txt

## Running

    python3 rvwind.py --broker localhost

## Simulation

    python3 rvwind.py --simulate --broker localhost

## Self Tests

    python3 rvwind.py --self-test

## MQTT Topics

- GPS input: GPS
- Wind assessment output: WEATHER/WIND/RV

## Dashboard

Serve the dashboard using an HTTP server:

    python3 -m http.server 8080

Open rvwind_dashboard.html in a web browser and configure
the MQTT WebSocket connection.

## Disclaimer

This is an experimental supplemental weather awareness tool.
Weather station observations may not represent actual road
conditions. Risk thresholds have not been validated as safe
driving limits. NWS alert sampling does not guarantee complete
geographic coverage.

This software is not a substitute for official weather warnings,
road closures, or driver judgment.
