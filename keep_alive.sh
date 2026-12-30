#!/bin/bash
# 24/7: keep the score feed and the 98c sports pair bot running.
cd "$(dirname "$0")"
./run_feed.sh
./run_pair98.sh
