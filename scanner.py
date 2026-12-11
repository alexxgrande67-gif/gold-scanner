#!/usr/bin/env python3
"""GOLD SCANNER scheduled backend. Optimized OKX/Gate.io scanner."""

from __future__ import annotations

import json
import html
import math
import os
import time
import threading
import struct
import zlib
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from requests.adapters import HTTPAdapter


# ============================================================
# CONFIGURATION
# ============================================================

OKX = "https://www.okx.com"
GATE = "https://api.gateio.ws/api/v4"

STATE_FILE = Path("state.json")

# Daily candles cache (independent to this scanner project).
DAILY_CACHE_FILE = Path("daily_cache.json")
DAILY_CACHE_VERSION = 1
DAILY_CACHE_LIMIT = 700

_daily_cache = {
    "version": DAILY_CACHE_VERSION,
    "exchange": None,
    "symbols": {}
}
_daily_cache_lock = threading.Lock()

# Separate 4H cache. It never shares files with the first scanner project.
FOUR_HOUR_CACHE_FILE = Path("four_hour_cache.json")
FOUR_HOUR_CACHE_VERSION = 1
FOUR_HOUR_CACHE_LIMIT = 240

_four_hour_cache = {
    "version": FOUR_HOUR_CACHE_VERSION,
    "exchange": None,
    "symbols": {}
}
_four_hour_cache_lock = threading.Lock()

# False-breakout parameters. 1D and 4H can be configured independently
# through GitHub Actions workflow_dispatch inputs. Scheduled/external runs
# receive the persisted workflow defaults automatically.
FB_DEFAULTS = {
    "swing": 1,
    "minSwingAtr": 1.0,
    "mergeAtr": 0.5,
    "leaveAtr": 0.5,
}


def _fb_env_number(name, default, minimum, maximum, integer=False):
    raw = os.getenv(name)
    try:
        value = float(raw) if raw not in (None, "") else float(default)
    except (TypeError, ValueError):
        value = float(default)
    value = min(maximum, max(minimum, value))
    return int(round(value)) if integer else value


FB_1D = {
    "swing": _fb_env_number("FB_1D_SWING", FB_DEFAULTS["swing"], 1, 20, True),
    "minSwingAtr": _fb_env_number("FB_1D_MIN_SWING_ATR", FB_DEFAULTS["minSwingAtr"], 0.25, 10),
    "mergeAtr": _fb_env_number("FB_1D_MERGE_ATR", FB_DEFAULTS["mergeAtr"], 0, 5),
    "leaveAtr": _fb_env_number("FB_1D_LEAVE_ATR", FB_DEFAULTS["leaveAtr"], 0, 5),
}

FB_4H = {
    "swing": _fb_env_number("FB_4H_SWING", FB_DEFAULTS["swing"], 1, 20, True),
    "minSwingAtr": _fb_env_number("FB_4H_MIN_SWING_ATR", FB_DEFAULTS["minSwingAtr"], 0.25, 10),
    "mergeAtr": _fb_env_number("FB_4H_MERGE_ATR", FB_DEFAULTS["mergeAtr"], 0, 5),
    "leaveAtr": _fb_env_number("FB_4H_LEAVE_ATR", FB_DEFAULTS["leaveAtr"], 0, 5),
}

# Order Blocks: defaults copied from the supplied Pine Script v6 indicator.
OB_INPUT_RANGE = 25
OB_SHOW_BEARISH_BOS = True
OB_SHOW_BULLISH_BOS = True
OB_USE_MITIGATED_BLOCKS = False
OB_MAX_DRAWN_BOXES = 50  # TradingView's default object limit when max_boxes_count is omitted.
CHART_DAILY_CANDLES = 90
CHART_4H_CANDLES = 72
