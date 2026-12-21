#!/usr/bin/env python3
"""GOLD SCANNER scheduled backend. Optimized OKX/Gate.io scanner."""

from __future__ import annotations

import json
import html
import math
import os
import time
import threading
from io import BytesIO
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from requests.adapters import HTTPAdapter
from PIL import Image, ImageDraw, ImageFont


# ============================================================
# CONFIGURATION
# ============================================================

OKX = "https://www.okx.com"
GATE = "https://api.gateio.ws/api/v4"

STATE_FILE = Path("state.json")
SUBSCRIBERS_FILE = Path("subscribers.json")

# Daily candles cache
DAILY_CACHE_FILE = Path("daily_cache.json")
DAILY_CACHE_VERSION = 1

_daily_cache = {
    "version": DAILY_CACHE_VERSION,
    "exchange": None,
    "symbols": {}
}
_daily_cache_lock = threading.Lock()
