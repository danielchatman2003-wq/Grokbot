#!/bin/bash
# 24/7: keep the score feed, the 98c pair bot, the RN1 paper bot, the LIVE odds bot, the paper market making bot and the LIVE books-jump-first bot running.
cd "$(dirname "$0")"
./run_feed.sh
./run_pair98.sh
./run_rn1.sh
[ -e data/all_stop ] || timeout 40 python3 -W ignore odds_scan.py | tail -1   # paper only: DraftKings odds vs Kalshi
./run_odds.sh
./run_mm.sh
./run_jump.sh
