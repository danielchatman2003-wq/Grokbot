#!/bin/bash
# 24/7: keep the score feed, the crypto mean reversion bot and the 98c sports pair bot running.
cd "$(dirname "$0")"
./run_feed.sh
./run_mr.sh
./run_pair98.sh
