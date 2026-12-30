#!/bin/bash
# 24/7: keep the score feed, the 98c pair bot and the RN1 paper bot running.
cd "$(dirname "$0")"
./run_feed.sh
./run_pair98.sh
./run_rn1.sh
timeout 40 python3 -W ignore odds_scan.py | tail -1   # paper only: DraftKings odds vs Kalshi
