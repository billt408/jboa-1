#!/usr/bin/env bash
set -euo pipefail

dir="/home/billt/jboa-1/src"
find "$dir" -type f -name '*.2026*' -print -delete
dir="/home/jboa"
sudo find "$dir" -type f -name '*.2026*' -print -delete