#!/usr/bin/env python3
"""
CBERS-4A WPM at 1 m: registration, restoration and PCA fusion of the WPM bands (TerraLib TCLT) for a Brazil
Data Cube (BDC) tile, a polygon or a point. For a BDC tile, the scenes around a date of interest are combined
into one cloud-reduced mosaic cut exactly to the tile.

    python wpm_download.py check                              # libraries, TCLT, resources, network
    python wpm_download.py search                             # list the scenes
    python wpm_download.py clouds                             # cloud masks and mosaic plans only (no TCLT)
    python wpm_download.py process                            # process (reuses the cloud masks in CLOUD_DIR)
    python wpm_download.py process --tile 020025 --date 2026-07-28
"""

# =============================== CONFIGURATION ===============================

TCLT_HOME = "/home/jovyan/tclt"            # folder with bin/ lib/ share/
TCLT_EXE = None                            # None = TCLT_HOME/bin/tclt_exe
TCLT_RUNTIME = "auto"                      # Ubuntu 24.04 runtime: "auto", a path or None

OUTPUT_DIR = "/home/jovyan/wpm_output"     # mosaics and date maps
TEMP_DIR = "/home/jovyan/wpm_tmp"          # work files (deleted at the end)
FAST_TEMP_DIR = "auto"                     # "auto": local disk when TEMP_DIR is a network disk; None = TEMP_DIR
LOG_DIR = "/home/jovyan/wpm_output/logs"   # one log per image; None = no logs
CLOUD_DIR = "/home/jovyan/wpm_output/cloud"  # cloud masks (reused) and mosaic plans

# ----- Region: leave only ONE option uncommented (--tile on the command line overrides it) -----

# Option 1 - Brazil Data Cube tiles "hhhvvv" (one mosaic per tile, one after the other; --tile runs just one)
BDC_TILES = ["020025"]
SKIP_DONE_TILES = True                     # skip a tile whose mosaic is already in OUTPUT_DIR
BDC_CLIP_TO_TILE = True                    # True = cut to the tile (mosaic); False = whole scenes
BDC_GRID = "BDC_SM_V2"                     # BDC_SM_V2 (105.6 km), BDC_MD_V2 (211.2 km), BDC_LG_V2 (422.4 km)

# Option 2 - polygon file (gpkg, shp, geojson...)
# ROI_FILE = "/home/jovyan/area.gpkg"

# Option 3 - square of ROI_SIZE_KM around a point
# ROI_LAT = -7.641964
# ROI_LON = -63.366138
# ROI_SIZE_KM = 10                         # 10-40 km

PROCESS_ENTIRE_TILE = True                 # options 2 and 3: True = whole scenes touching the area; False = only the area
# -----------------------------------------------------------------------------------------------

BLOCK_SIZE_KM = None                       # 10-40 km; None = automatic

# No tie points in a block: reuse those of neighbouring blocks of the same pass, then retry over a larger area
EXPAND_ON_FAIL = True
EXPAND_KM = None                           # growth per attempt; None = ROI_SIZE_KM (10)
EXPAND_STEPS = 2
SHARE_TIE_POINTS = True

# ----- BDC tile mosaic (option 1 with BDC_CLIP_TO_TILE = True) -----
# Each part of the tile comes from the image closest in time to the date of interest; older or newer images are
# used only where no closer one has image, until the tile is covered. The dates are aligned onto each other.
MOSAIC_DATES = True
MOSAIC_DATE = "2026-07-28"                 # date of interest "YYYY-MM-DD" (Sentinel-2 cube)
MOSAIC_SEARCH_DAYS = 1095                  # farthest image allowed (days from the date)
MOSAIC_SIDE = "before"                     # "both", "before" or "after" the date
MOSAIC_FAR_DAYS = 60                       # warn when part of the tile is farther than this
MOSAIC_ALIGN = True                        # align the dates (pixel values unchanged)
MOSAIC_CLOUD_DAYS = 120                    # clouds of a closer date are replaced by a cloud-free image up to this many
                                           # days from the date of interest; 0 = clouds do not change the plan
MOSAIC_MIN_PATCH_KM2 = 2.0                 # smaller cloud replacements are not made (no patchwork of tiny pieces)
CLOUD_MASK = "omnicloudmask"               # "omnicloudmask" (clouds, thin clouds, shadows) or "toa" (bright pixels)
CLOUD_DEVICE = "auto"                      # omnicloudmask on "cuda" (~15 s per scene) or "cpu" (~5 min); auto = GPU
CLOUD_BUFFER_M = 300.0                     # margin around clouds and shadows
MOSAIC_DATE_MAP = True                     # _DATES.gpkg next to the image: one polygon per date of the mosaic
# -----------------------------------------------------------------------------------------------

SCENE_IDS = "mosaic"                       # "mosaic" | [] = ask | list of IDs | "all" | "latest" | "earliest"

GENERATE_RGB = True                        # 8-bit RGB
GENERATE_NRGB = False                      # int16 NIR/R/G/B
OUTPUT_FORMAT = "JP2"                      # "JP2" or "TIFF"
KEEP_AUX_XML = True                        # .aux.xml next to the JP2 (holds no-data = 0)
LOSSLESS = True                            # JP2
JP2_QUALITY = 100                          # when LOSSLESS = False
OUTPUT_CRS = None                          # None = UTM of the scene; "EPSG:4674"; "BDC" = BDC Albers grid

# Performance (None = detected)
MAX_CPUS = None
MAX_RAM_GB = None
PARALLEL_JOBS = None

CONTRAST_STRETCH = 800
ROI_BUFFER_KM = 2.0
SAVE_THUMBNAILS = True
SHOW_TCLT_OUTPUT = False                   # TCLT output on screen too (always in the log)
KEEP_TEMP = False
CONTINUE_ON_ERROR = False

DEFAULT_ACTION = "check"                   # used when no action is given

# ==============================================================================

import argparse
import collections
import gc
import glob
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor as _ThreadPoolExecutor
from concurrent.futures import as_completed, wait, FIRST_COMPLETED, CancelledError
from datetime import datetime, timedelta
from types import SimpleNamespace


# Use this Python's own PROJ/GDAL data even if another conda env is active (e.g. "(base)").
def _use_own_data(names, marker, folder):
    own = os.path.join(sys.prefix, "share", folder)
    if os.path.isfile(os.path.join(own, marker)):
        for name in names:
            if os.environ.get(name) and os.path.normpath(os.environ[name]) != own:
                os.environ[name] = own


_use_own_data(("PROJ_DATA", "PROJ_LIB"), "proj.db", "proj")
_use_own_data(("GDAL_DATA",), "gdalvrt.xsd", "gdal")
# GDAL loads some drivers (JP2OpenJPEG among them) as plugins: use this environment's plugin folder, not another
# installation's (with the base conda's GDAL_DRIVER_PATH the JP2 driver was missing and GeoTIFF was written).
_own_plugins = os.path.join(sys.prefix, "lib", "gdalplugins")
if os.path.isdir(_own_plugins):
    os.environ["GDAL_DRIVER_PATH"] = _own_plugins


# -------------------------------------------------------------------- resources

def _read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def detect_cpus():
    """CPUs this process may use (affinity and cgroup quota aware, e.g. a 32-vCPU pod on a big host)."""
    n = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else (os.cpu_count() or 1)
    quotas = []
    v2 = _read("/sys/fs/cgroup/cpu.max")
    if v2 and not v2.startswith("max"):
        quotas.append(v2.split()[:2])
    v1 = (_read("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"), _read("/sys/fs/cgroup/cpu/cpu.cfs_period_us"))
    if v1[0] and v1[1] and int(v1[0]) > 0:
        quotas.append(v1)
    for quota, period in quotas:
        n = min(n, max(1, math.ceil(int(quota) / int(period))))
    if MAX_CPUS:
        n = min(n, int(MAX_CPUS))
    return max(1, n)


def detect_ram_gb():
    """Available RAM in GB (cgroup memory limit aware)."""
    avail = None
    meminfo = _read("/proc/meminfo") or ""
    m = re.search(r"MemAvailable:\s+(\d+) kB", meminfo)
    if m:
        avail = int(m.group(1)) * 1024
    limit, usage = _read("/sys/fs/cgroup/memory.max"), _read("/sys/fs/cgroup/memory.current")
    if not limit:
        limit, usage = (_read("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
                        _read("/sys/fs/cgroup/memory/memory.usage_in_bytes"))
    if limit and limit.isdigit() and usage and int(limit) < 1 << 60:
        stat = _read("/sys/fs/cgroup/memory.stat") or _read("/sys/fs/cgroup/memory/memory.stat") or ""
        cache = re.search(r"^(?:total_)?inactive_file (\d+)", stat, re.M)
        used = int(usage) - (int(cache.group(1)) if cache else 0)
        free = int(limit) - used
        avail = free if avail is None else min(avail, free)
    gb = (avail or 8 * 1024 ** 3) / 1024 ** 3
    if MAX_RAM_GB:
        gb = min(gb, float(MAX_RAM_GB))
    return gb


# GDAL settings for fast remote (COG) reads and a shared block cache. Set before rasterio loads;
# not passed on to TCLT. Directory listing is disabled only around remote reads (see REMOTE_ENV).
_GDAL_KEYS_SET = []
for _key, _value in {
    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS": ".tif,.tiff,.TIF,.TIFF",
    "GDAL_HTTP_MULTIRANGE": "YES",
    "GDAL_HTTP_MERGE_CONSECUTIVE_RANGES": "YES",
    "GDAL_HTTP_VERSION": "2",
    "GDAL_HTTP_MAX_RETRY": "5",
    "GDAL_HTTP_RETRY_DELAY": "2",
    "GDAL_HTTP_CONNECTTIMEOUT": "30",
    "GDAL_HTTP_LOW_SPEED_TIME": "60",       # a connection stalled for 60 s is dropped and retried
    "GDAL_HTTP_LOW_SPEED_LIMIT": "1",
    "VSI_CACHE": "TRUE",
    "VSI_CACHE_SIZE": str(64 * 1024 * 1024),
    "GDAL_CACHEMAX": str(int(min(8192, max(512, detect_ram_gb() * 1024 * 0.05)))),
}.items():
    if _key not in os.environ:
        os.environ[_key] = _value
        _GDAL_KEYS_SET.append(_key)
REMOTE_ENV = {"GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR"}

MISSING_LIBS = []
try:
    import numpy as np
except ImportError:
    MISSING_LIBS.append("numpy")
try:
    import requests
except ImportError:
    MISSING_LIBS.append("requests")
try:
    import geopandas as gpd
except ImportError:
    MISSING_LIBS.append("geopandas")
try:
    import rasterio
    import rasterio.shutil
    from rasterio import Affine
    from rasterio.crs import CRS
    from rasterio.features import geometry_mask
    from rasterio.fill import fillnodata
    from rasterio.io import MemoryFile
    from rasterio.mask import mask as rio_mask, raster_geometry_mask
    from rasterio.merge import merge as rio_merge
    from rasterio.transform import array_bounds
    from rasterio.vrt import WarpedVRT
    from rasterio.warp import calculate_default_transform, reproject, Resampling
    from rasterio.windows import Window, transform as window_transform
except ImportError:
    MISSING_LIBS.append("rasterio")
try:
    from shapely.geometry import Polygon, box, mapping, shape
    from shapely.ops import unary_union
except ImportError:
    MISSING_LIBS.append("shapely")

STAC_URL = "https://data.inpe.br/bdc/stac/v1/"
COLLECTION = "CB4A-WPM-L4-DN-1"
RUNTIME_NAME = "tclt_runtime_ubuntu2404"
MORAVEC_LADDER = [0.25, 0.15, 0.10, 0.06]   # tie-point correlation thresholds, strict -> tolerant
MIN_COVERAGE = 0.98
ROI_SIZE_RANGE_KM = (10, 40)
PAN_PIXEL_M2 = 4.0                           # BAND0 (pan) is 2 m
RAM_BYTES_PER_PAN_PIXEL = 24                 # peak RAM of band preparation per pan pixel
TCLT_RAM_BYTES_PER_PAN_PIXEL = 256           # peak RAM of one TCLT run (BDC: two 30 km blocks fit in
                                             # 181 GB, three were killed by the OOM killer)
TP_RAM_BYTES_PER_PAN_PIXEL = 48              # extra RAM per pan pixel of a grown tie-point area
DISK_BYTES_PER_PAN_PIXEL = 200               # TCLT temporary files up to the fusion (~140 measured on BDC + margin;
                                             # ~400 when the post-fusion steps also ran in TCLT)
TP_DISK_BYTES_PER_PAN_PIXEL = 72             # extra tie-point area: pan clip + 3 restored bands (+20%)
TP_BANDS = (0, 4, 2)                         # bands used by the tie-point locators
THREADS_PER_DATE_MIN = 2                     # TCLT threads per block: TCLT barely uses more (20 km block: 79 s with 1
                                             # thread, 69 s with 2, 62 s with 8 or 32) - more blocks at a time instead
EXPORT_BLOCK_ROWS = 1024
# The 5 per-pixel steps after the PCA fusion (no-data flags, RGB recompose, square-root and linear
# contrast) took 50-90% of each TCLT run (TerraLib rewrites the whole 1 m image to disk at every step).
# False = computed by build_products with the same formulas (checked equal to TCLT's output).
POSTFUSION_IN_TCLT = False
# The steps between the band registration and the fusion output (RGB-NIR recompose, pan x 2, PCA fusion
# with the fixed matrix) took ~70% of the remaining TCLT time and wrote ~25 GB per block. False = computed
# by build_products, reproducing TerraLib bit for bit (its inverse-distance "bilinear" interpolation and
# float32 storage between steps were measured on TCLT's own outputs).
FUSION_IN_TCLT = False
FUSION_SUB_ROWS = 128                        # rows computed at a time inside each written chunk (RAM)
if FUSION_IN_TCLT:                           # TCLT temporary files: ~40 bytes per pan pixel up to the registration
    DISK_BYTES_PER_PAN_PIXEL = 200 if not POSTFUSION_IN_TCLT else 480
else:
    DISK_BYTES_PER_PAN_PIXEL = 80
    TCLT_RAM_BYTES_PER_PAN_PIXEL = 40         # TCLT up to the registration: 13-18 measured on 20-40 km blocks
# TCLT's tie-point search grows much faster than the block area (BDC logs: ~0.5 min for 20 km blocks, 6-22 min
# for 30-38 km blocks), so the automatic block size stops at 20 km.
AUTO_BLOCK_MAX_KM = 20
EXPORT_WORKERS_MAX = 8                      # threads writing products (disk bound; more only costs RAM)
# Brazil Data Cube grids V2: same Albers projection and origin, square tiles (checked against the
# S2-16D-2, LANDSAT-16D-1 and CBERS4-WFI-16D-2 STAC items)
BDC_CRS = "+proj=aea +lat_0=-12 +lon_0=-54 +lat_1=-2 +lat_2=-22 +x_0=5000000 +y_0=10000000 +ellps=GRS80 +units=m +no_defs"
BDC_ORIGIN = (2624000.0, 11953600.0)        # upper-left corner of tile 000000 (x min, y max)
BDC_TILE_SIZE_M = {"BDC_SM_V2": 105600.0, "BDC_MD_V2": 211200.0, "BDC_LG_V2": 422400.0}
PCA_DIRECT_MATRIX = ("0.56744643403671413;0.51869586796396927;0.45771024318085091;0.4466099801207401;"
                     "-0.81958938283057925;0.33064924537518092;0.26527989286495773;0.38544895709519045;"
                     "0.078342475037743664;-0.40052355311853272;-0.42936005778122865;0.80566325520304494;"
                     "-0.011842493629609555;-0.67912190105108083;0.73196847781238716;0.05362225607353481")


class PipelineError(Exception):
    pass


class TiePointError(PipelineError):
    """Band registration found no tie points (e.g. only water or dense forest)."""


class TiePointDeferred(TiePointError):
    """No tie points yet; retry once the other blocks of the scene are done (their tie points can be shared)."""


class Cancelled(Exception):
    pass


# ------------------------------------------------------- logging & run control

_TLS = threading.local()                # per-thread log tag (the date being processed)
_PRINT_LOCK = threading.Lock()
_GEO_LOCK = threading.Lock()            # geopandas/pyproj calls from worker threads
CANCEL = threading.Event()
_PROCS = set()                          # running TCLT processes
_WORK_DIRS = set()                      # temp dirs to clean on interrupt
_TCLT_TMPS = set()                      # TerraLib temp folders of running TCLT processes


class RamBudget:
    """TCLT runs reserve their estimated RAM before starting and wait while it is not available, so
    parallel blocks, retries and neighbour runs never add up to more than the machine has."""

    def __init__(self):
        self.cond = threading.Condition()
        self.total, self.used = None, 0.0

    def reset(self, total_gb):
        with self.cond:
            self.total, self.used = total_gb, 0.0

    def reserve(self, gb):
        with self.cond:
            if self.total is None:
                self.total = detect_ram_gb() * 0.9
            gb = min(gb, self.total)                       # a run larger than the budget runs alone
            waited = False
            while self.used + gb > self.total + 1e-6:
                if not waited:
                    log("  Waiting for RAM (~{:.0f} GB needed, {:.0f} of {:.0f} GB in use)".format(
                        gb, self.used, self.total))
                    waited = True
                self.cond.wait(30)
                check_cancel()
            self.used += gb
            return gb

    def release(self, gb):
        with self.cond:
            self.used = max(0.0, self.used - gb)
            self.cond.notify_all()

    def hold(self, gb):
        """with RAM_BUDGET.hold(gb): ... - reserve for the duration of the block."""
        budget = self

        class _Hold:
            def __enter__(self):
                self.gb = budget.reserve(gb)
                return self.gb

            def __exit__(self, *exc):
                budget.release(self.gb)
        return _Hold()


RAM_BUDGET = RamBudget()
_RAM_STATS = []                         # (peak RAM bytes, pan pixels) of completed TCLT runs
_SELECTED_IDS = set()                   # scenes selected in this run
_TP_FAILED = {}                         # TCLT analysis tag -> tie-point attempts that already failed


class ThreadPoolExecutor(_ThreadPoolExecutor):
    """Worker threads inherit the caller's log tag and log file."""

    def submit(self, fn, *args, **kwargs):
        tag, key = getattr(_TLS, "tag", None), getattr(_TLS, "log_key", None)

        def run(*a, **k):
            _TLS.tag, _TLS.log_key = tag, key
            return fn(*a, **k)
        return super().submit(run, *args, **kwargs)


def log(*args, to_file=True):
    stamp = datetime.now().strftime("%H:%M:%S")
    tag = getattr(_TLS, "tag", None)
    prefix = "[{}]{} ".format(stamp, " [{}]".format(tag) if tag else "")
    lines = [prefix + line for line in " ".join(str(a) for a in args).splitlines() or [""]]
    with _PRINT_LOCK:
        for line in lines:
            print(line, flush=True)
    if to_file:
        _log_record(lines, getattr(_TLS, "log_key", None))


# Process logs: every line of a `process` run goes to LOG_DIR/<image name>.log of the image it belongs
# to (lines not tied to one image - settings, scene list, resources, summary - go to every log).
# Lines are written as they happen, so the log is there even if the run is killed.
_LOG = {"active": False, "files": {}, "names": {}, "start": {}, "global": [], "failed": False, "alias": {}}
_LOG_LOCK = threading.Lock()
LOGGED_SETTINGS = ("TCLT_HOME", "OUTPUT_DIR", "TEMP_DIR", "CLOUD_DIR", "BDC_TILE", "BDC_TILES", "BDC_GRID", "ROI_FILE", "ROI_LAT", "ROI_LON", "ROI_SIZE_KM",
                   "PROCESS_ENTIRE_TILE", "BLOCK_SIZE_KM", "MOSAIC_DATE", "MOSAIC_SEARCH_DAYS",
                   "MOSAIC_SIDE", "MOSAIC_ALIGN", "MOSAIC_CLOUD_DAYS", "MOSAIC_MIN_PATCH_KM2", "CLOUD_MASK",
                   "CLOUD_DEVICE", "CLOUD_BUFFER_M", "SCENE_IDS", "EXPAND_ON_FAIL",
                   "EXPAND_KM", "EXPAND_STEPS", "OUTPUT_FORMAT")


def start_logs():
    with _LOG_LOCK:
        _LOG.update(active=bool(LOG_DIR), files={}, names={}, start={}, failed=False, started=datetime.now(), alias={})
        _LOG["global"] = []


def _log_path(key):
    name = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(_LOG["names"].get(key, key)))
    return os.path.join(make_dir(full_path(LOG_DIR), "LOG_DIR"), name + ".log")


def _log_file(key):
    f = _LOG["files"].get(key)
    if f is None:
        f = open(_log_path(key), "w", encoding="utf-8")
        f.write("WPM 1 m - process log\n")
        f.write("Started: {}\n".format(_LOG["started"].strftime("%Y-%m-%d %H:%M:%S")))
        f.write("Script: {}\n".format(os.path.abspath(globals().get("__file__", "wpm_download.py"))))
        for name in LOGGED_SETTINGS:
            f.write("  {} = {!r}\n".format(name, globals().get(name)))
        f.write("\n".join([""] + _LOG["global"] + [""]))
        _LOG["files"][key] = f
        _LOG["start"][key] = len(_LOG["global"])
    return f


def _log_record(lines, key):
    if not _LOG["active"]:
        return
    with _LOG_LOCK:
        try:
            key = _LOG["alias"].get(key, key)            # mosaic: every scene writes to the mosaic's log
            if key is None:
                _LOG["global"].extend(lines)
            else:
                f = _log_file(key)
                f.write("\n".join(lines) + "\n")
                f.flush()
        except Exception as exc:                 # a log problem must never stop the processing
            if not _LOG["failed"]:
                _LOG["failed"] = True
                with _PRINT_LOCK:
                    print("WARNING: cannot write the process log ({})".format(exc), flush=True)


def log_detail(title, text):
    """Long text (TCLT output) for the process log only."""
    _log_record(["---- {} ----".format(title)] + text.splitlines() + ["---- end of {} ----".format(title)],
                getattr(_TLS, "log_key", None))


def set_log_name(name):
    """Name the current unit's log after its image (ROI mode: known only once the scenes are read)."""
    key = getattr(_TLS, "log_key", None)
    if key is None or not _LOG["active"]:
        return
    with _LOG_LOCK:
        try:
            if key in _LOG["files"]:
                old = _log_path(key)
                _LOG["files"].pop(key).close()
                _LOG["names"][key] = name
                os.replace(old, _log_path(key))
                _LOG["files"][key] = open(_log_path(key), "a", encoding="utf-8")
            else:
                _LOG["names"][key] = name
        except OSError:
            pass


def close_logs():
    """End of `process`: add the run summary to every log and close them."""
    if not _LOG["active"]:
        return
    with _LOG_LOCK:
        _LOG["active"] = False
        try:
            if not _LOG["files"] and _LOG["global"]:          # stopped before any image: one run log
                _LOG["names"]["run"] = "process_" + _LOG["started"].strftime("%Y%m%d_%H%M%S")
                _log_file("run")
            for key, f in _LOG["files"].items():
                rest = _LOG["global"][_LOG["start"][key]:]
                f.write("\n".join(["", "---- end of run ----"] + rest + [""]))
                f.close()
        except Exception:
            pass
        _LOG["files"] = {}


class log_key:
    """with log_key(key): lines logged inside go to that unit's log."""

    def __init__(self, key):
        self.key = key

    def __enter__(self):
        self.old = getattr(_TLS, "log_key", None)
        _TLS.log_key = self.key

    def __exit__(self, *exc):
        _TLS.log_key = self.old


def check_cancel():
    if CANCEL.is_set():
        raise Cancelled("Cancelled.")


def stop_everything():
    """Stop all running TCLT processes (whole process group, so helper processes stop too)."""
    import signal
    CANCEL.set()
    for proc in list(_PROCS):
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except OSError:
            pass


def full_path(path):
    return os.path.abspath(os.path.expanduser(path))


def make_dir(path, setting):
    """Create the configured folder, but only inside a folder that already exists (or inside OUTPUT_DIR):
    a mistyped path to a mounted volume must not silently fill another disk."""
    if not os.path.isdir(path):
        parent = os.path.dirname(path)
        if not os.path.isdir(parent) and parent != full_path(OUTPUT_DIR):
            raise PipelineError("{}: folder '{}' does not exist. Check the path (full path, e.g. /home/jovyan/...)."
                                .format(setting, parent))
        os.makedirs(path, exist_ok=True)
    return path


def output_dir():
    return make_dir(full_path(OUTPUT_DIR), "OUTPUT_DIR")


NETWORK_FS = ("nfs", "nfs4", "cifs", "smb3", "smbfs", "ceph", "glusterfs", "lustre", "fuse.sshfs", "fuse.s3fs",
              "fuse.gcsfuse", "fuse.rclone", "9p")
FAST_TEMP_MIN_GB = 100                         # local disk space needed to use it for the work files
_TEMP_CHOICE = {}


def filesystem_type(path):
    """File system type of the mount holding `path` (from /proc/mounts), or None."""
    path = os.path.realpath(path)
    while not os.path.exists(path):
        path = os.path.dirname(path)
    best, fstype = "", None
    for line in (_read("/proc/mounts") or "").splitlines():
        parts = line.split()
        if len(parts) >= 3:
            mnt = parts[1].replace("\\040", " ")
            if (path == mnt or path.startswith(mnt.rstrip("/") + "/")) and len(mnt) > len(best):
                best, fstype = mnt, parts[2]
    return fstype


def configured_temp():
    return full_path(TEMP_DIR or os.path.join(tempfile.gettempdir(), "wpm_tmp"))


def temp_base():
    """Folder for this run's work files and the search thumbnails: TEMP_DIR, or (FAST_TEMP_DIR) a local disk."""
    path = configured_temp()
    fast = setting("FAST_TEMP_DIR")
    if fast and path not in _TEMP_CHOICE:
        choice = path
        if str(fast).lower() != "auto":
            choice = full_path(fast)
        elif filesystem_type(path) in NETWORK_FS:
            local = os.path.join(tempfile.gettempdir(), "wpm_tmp")
            try:
                free = shutil.disk_usage(tempfile.gettempdir()).free / 1024 ** 3
            except OSError:
                free = 0
            if filesystem_type(local) not in NETWORK_FS and free >= FAST_TEMP_MIN_GB:
                choice = local
                log("TEMP_DIR is on a network disk ({}): work files go to the local disk {} ({:.0f} GB free), "
                    "much faster for TCLT. FAST_TEMP_DIR = None keeps them in TEMP_DIR.".format(
                        filesystem_type(path), local, free))
        _TEMP_CHOICE[path] = choice
    path = _TEMP_CHOICE.get(path, path)
    if os.path.dirname(path) == full_path(OUTPUT_DIR):
        output_dir()
    if path == configured_temp():
        return make_dir(path, "TEMP_DIR")
    os.makedirs(path, exist_ok=True)
    return path


_RUN_DIR = None
_RUN_LOCK = threading.Lock()
LEGACY_TEMP_PREFIXES = ("wpm_", "tile_", "plan_", "search_")


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def clean_stale_temp(base):
    """Remove leftovers of earlier runs that were killed or crashed (never those of a running process)."""
    sys_tmp = tempfile.gettempdir()
    for name in os.listdir(sys_tmp):
        m = re.match(r"wpm_tclt_(\d+)_", name)
        if m and int(m.group(1)) != os.getpid() and not _pid_alive(int(m.group(1))):
            shutil.rmtree(os.path.join(sys_tmp, name), ignore_errors=True)
    keep = full_path(OUTPUT_DIR)
    for name in os.listdir(base):
        path = os.path.join(base, name)
        if not os.path.isdir(path) or keep == path or keep.startswith(path + os.sep):
            continue
        m = re.match(r"run_(\d+)_", name)
        if m:
            stale = int(m.group(1)) != os.getpid() and not _pid_alive(int(m.group(1)))
        else:                                    # folders left by older versions of this script
            stale = name.startswith(LEGACY_TEMP_PREFIXES) and time.time() - os.path.getmtime(path) > 6 * 3600
        if stale:
            shutil.rmtree(path, ignore_errors=True)


def temp_root():
    """This run's private temporary folder inside TEMP_DIR (deleted when the run ends)."""
    global _RUN_DIR
    with _RUN_LOCK:
        if _RUN_DIR is None or not os.path.isdir(_RUN_DIR):
            base = temp_base()
            clean_stale_temp(base)
            if base != configured_temp() and os.path.isdir(configured_temp()):
                clean_stale_temp(configured_temp())             # leftovers of earlier runs there
            _RUN_DIR = os.path.join(base, "run_{}_{}".format(os.getpid(), datetime.now().strftime("%Y%m%d%H%M%S")))
            os.makedirs(_RUN_DIR, exist_ok=True)
        return _RUN_DIR


def cleanup_temp(remove_thumbnails):
    """End of run: delete this run's folder, the thumbnails (after processing) and TEMP_DIR if empty."""
    global _RUN_DIR
    if KEEP_TEMP:
        if _RUN_DIR:
            log("Temporary files kept (KEEP_TEMP = True): {}".format(_RUN_DIR))
        return
    with _RUN_LOCK:
        if _RUN_DIR:
            shutil.rmtree(_RUN_DIR, ignore_errors=True)
            _RUN_DIR = None
    base = _TEMP_CHOICE.get(configured_temp(), configured_temp())
    if remove_thumbnails:
        shutil.rmtree(os.path.join(base, "thumbnails"), ignore_errors=True)
    try:
        os.rmdir(base)                           # only if nothing else is left in it
    except OSError:
        pass


# ------------------------------------------------------------------------ TCLT

def find_tclt_homes(roots, max_depth=4):
    """Folders that contain bin/tclt_exe* and lib/."""
    found = []
    for root in map(full_path, roots):
        if not os.path.isdir(root):
            continue
        base = root.rstrip(os.sep).count(os.sep)
        for dirpath, dirnames, _ in os.walk(root):
            dirnames[:] = [d for d in dirnames if not d.startswith(".") and d not in ("share", "include", "_tmp")]
            if dirpath.count(os.sep) - base >= max_depth:
                dirnames[:] = []
            if os.path.isdir(os.path.join(dirpath, "lib")) and glob.glob(os.path.join(dirpath, "bin", "tclt_exe*")):
                if dirpath not in found:
                    found.append(dirpath)
                dirnames[:] = []
    return found


def fix_zip_symlinks(folder):
    """Unzipping can turn symlinks into tiny text files holding the target name; restore them."""
    fixed = []
    for name in os.listdir(folder):
        path = os.path.join(folder, name)
        if os.path.islink(path) or not os.path.isfile(path) or os.path.getsize(path) > 255:
            continue
        try:
            with open(path, encoding="ascii") as f:
                target = f.read().strip()
        except (UnicodeDecodeError, OSError):
            continue
        if target and target != name and "/" not in target and os.path.isfile(os.path.join(folder, target)):
            os.remove(path)
            os.symlink(target, path)
            fixed.append("{} -> {}".format(name, target))
    return fixed


def locate_tclt():
    """Return (exe, home)."""
    home = full_path(TCLT_HOME)
    if not (os.path.isdir(os.path.join(home, "bin")) and os.path.isdir(os.path.join(home, "lib"))):
        found = find_tclt_homes([home, "~"])
        if len(found) != 1:
            raise PipelineError("TCLT not found at {}. Set TCLT_HOME to the full path of the folder with bin/ and lib/.{}"
                                .format(home, " Candidates: " + ", ".join(found) if found else ""))
        log("  TCLT_HOME has no bin/ and lib/; using {} (set TCLT_HOME to it).".format(found[0]))
        home = found[0]

    for sub in ("bin", "lib"):
        for item in fix_zip_symlinks(os.path.join(home, sub)):
            log("  Symlink restored: {}/{}".format(sub, item))

    exe = full_path(TCLT_EXE) if TCLT_EXE else os.path.join(home, "bin", "tclt_exe")
    if not os.path.isfile(exe):
        candidates = sorted(c for c in glob.glob(os.path.join(home, "bin", "tclt_exe*")) if os.path.isfile(c))
        if not candidates:
            raise PipelineError("TCLT executable not found in {}/bin".format(home))
        exe = candidates[-1]

    real = os.path.realpath(exe)
    if not os.access(real, os.X_OK):
        try:
            os.chmod(real, os.stat(real).st_mode | 0o755)
        except OSError as exc:
            log("  Warning: cannot make {} executable: {}".format(real, exc))
    return exe, home


def runtime_loader(runtime):
    return os.path.join(runtime, "lib", "ld-linux-x86-64.so.2")


def extract_runtime(archive):
    log("  Extracting {} (first run only)...".format(archive))
    dest = os.path.dirname(archive)
    with tarfile.open(archive) as tf:
        try:
            tf.extractall(dest, filter="tar")
        except TypeError:
            tf.extractall(dest)
    runtime = os.path.join(dest, RUNTIME_NAME)
    os.chmod(runtime_loader(runtime), 0o755)
    return runtime


def locate_runtime(home):
    """Ubuntu 24.04 runtime folder (glibc 2.39, Boost 1.83, GDAL 3.8...) or None."""
    if not TCLT_RUNTIME:
        return None
    if str(TCLT_RUNTIME).lower() != "auto":
        path = full_path(TCLT_RUNTIME)
        if os.path.isfile(path):
            folder = os.path.join(os.path.dirname(path), RUNTIME_NAME)
            path = folder if os.path.isfile(runtime_loader(folder)) else extract_runtime(path)
        if not os.path.isfile(runtime_loader(path)):
            raise PipelineError("TCLT_RUNTIME is not a valid runtime folder: {}".format(path))
        return path

    bases = [os.path.expanduser("~"), os.path.dirname(home), home, os.getcwd()]
    if "__file__" in globals():
        bases.append(os.path.dirname(os.path.abspath(__file__)))
    bases = list(dict.fromkeys(bases))
    for base in bases:
        folder = os.path.join(base, RUNTIME_NAME)
        if os.path.isfile(runtime_loader(folder)):
            return folder
    for base in bases:
        for ext in (".tar.xz", ".tar.gz", ".tgz"):
            archive = os.path.join(base, RUNTIME_NAME + ext)
            if os.path.isfile(archive):
                return extract_runtime(archive)
    return None


def tclt_command(tclt, target, args, list_deps=False):
    """Return (cmd, env). With the runtime, TCLT starts through the runtime's loader and
    uses only TCLT's own libraries plus the runtime's (nothing from the host system)."""
    env = {k: v for k, v in os.environ.items() if k not in _GDAL_KEYS_SET}
    env["TERRALIB_HOME"] = tclt.home
    if tclt.runtime:
        rt = tclt.runtime
        env.pop("LD_LIBRARY_PATH", None)
        env.pop("LD_PRELOAD", None)
        env.update(GDAL_DATA=os.path.join(rt, "share", "gdal"),
                   PROJ_DATA=os.path.join(rt, "share", "proj"),
                   PROJ_LIB=os.path.join(rt, "share", "proj"),
                   GCONV_PATH=os.path.join(rt, "lib", "gconv"),
                   LC_ALL="C.UTF-8")
        lib_path = os.pathsep.join([os.path.join(tclt.home, "lib"), os.path.join(rt, "lib")])
        cmd = [runtime_loader(rt), "--library-path", lib_path] + (["--list"] if list_deps else [])
        return cmd + [os.path.realpath(target)] + list(args), env

    env["LD_LIBRARY_PATH"] = os.pathsep.join(p for p in [os.path.join(tclt.home, "lib"), env.get("LD_LIBRARY_PATH")] if p)
    proj = os.path.join(tclt.home, "share", "proj")
    if os.path.isdir(proj):
        env["PROJ_DATA"] = env["PROJ_LIB"] = proj
    return (["ldd", target] if list_deps else [target] + list(args)), env


def get_tclt():
    exe, home = locate_tclt()
    return SimpleNamespace(exe=exe, home=home, runtime=locate_runtime(home))


TCLT_HANG_MINUTES = 10                  # a TCLT process using no CPU at all for this long is stuck: stop and rerun


def run_tclt(tclt, project_file, work_dir, log_file, threads):
    """Run TCLT directly (no shell, no .bat). Returns (exit_code, output_text). A run that hangs (no CPU use
    for TCLT_HANG_MINUTES - seen once, at start-up) is stopped and started again (once)."""
    cmd, env = tclt_command(tclt, tclt.exe, ["--threads_number={}".format(int(threads)),
                                             "--project_file_name={}".format(project_file),
                                             "--output_directory={}".format(work_dir)])
    # TCLT runs in its own session (Ctrl+C stops it cleanly); setpriv makes it receive SIGTERM if this Python
    # process dies in any way (kill -9, Jupyter kernel stop), so it is never left running on its own.
    setpriv = shutil.which("setpriv")
    if setpriv:
        cmd = [setpriv, "--pdeathsig", "TERM", "--"] + cmd
    for attempt in (1, 2):
        # TerraLib temporary files: each TCLT run gets its own folder inside this run's TEMP_DIR folder
        # (same large disk as the work files), deleted when TCLT ends.
        tclt_tmp = tempfile.mkdtemp(prefix="wpm_tclt_{}_".format(os.getpid()), dir=temp_root())
        _TCLT_TMPS.add(tclt_tmp)
        for key in ("TMPDIR", "TMP", "TEMP", "CPL_TMPDIR"):
            env[key] = tclt_tmp
        try:
            code, output, hung = _run_tclt_process(cmd, env, work_dir, log_file)
        finally:
            if not KEEP_TEMP:
                shutil.rmtree(tclt_tmp, ignore_errors=True)
            _TCLT_TMPS.discard(tclt_tmp)
        if not hung:
            return code, output
        log("  TCLT was stuck (no CPU use for {} min){}".format(
            TCLT_HANG_MINUTES, " - starting it again" if attempt == 1 else ""))
        log_detail("TCLT output of the stuck run", output)
        for folder in glob.glob(os.path.join(work_dir, "An_*")):     # partial outputs of the stuck run
            shutil.rmtree(folder, ignore_errors=True)
    raise PipelineError("TCLT got stuck twice (no CPU use for {} min).".format(TCLT_HANG_MINUTES))


def _cpu_ticks(pid):
    stat = _read("/proc/{}/stat".format(pid)) or ""
    fields = stat.rsplit(")", 1)[-1].split()
    try:
        return int(fields[11]) + int(fields[12])          # utime + stime (all threads)
    except (IndexError, ValueError):
        return None


def _run_tclt_process(cmd, env, work_dir, log_file):
    """Returns (exit_code, output_text, hung)."""
    check_cancel()
    proc = subprocess.Popen(cmd, cwd=work_dir, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL, text=True, encoding="utf-8", errors="replace", bufsize=1,
                            start_new_session=True)
    _PROCS.add(proc)
    if CANCEL.is_set():                 # stop requested while this process was starting
        stop_everything()
    peak = {"bytes": 0}
    hung = {"flag": False}

    def watch():                        # VmHWM = peak resident memory; CPU time to detect a stuck process
        last_ticks, last_change = None, time.time()
        while proc.poll() is None:
            status = _read("/proc/{}/status".format(proc.pid)) or ""
            m = re.search(r"VmHWM:\s+(\d+) kB", status)
            if m:
                peak["bytes"] = max(peak["bytes"], int(m.group(1)) * 1024)
            ticks = _cpu_ticks(proc.pid)
            if ticks is not None and ticks != last_ticks:
                last_ticks, last_change = ticks, time.time()
            elif time.time() - last_change > TCLT_HANG_MINUTES * 60:
                hung["flag"] = True
                try:
                    os.killpg(proc.pid, 15)
                except OSError:
                    pass
                return
            time.sleep(2)
    threading.Thread(target=watch, daemon=True).start()
    try:
        with open(log_file, "w", encoding="utf-8") as lf:
            for line in proc.stdout:
                lf.write(line)
                if SHOW_TCLT_OUTPUT and line.strip():
                    log("    [TCLT] " + line.rstrip("\n"))
        proc.wait()
    finally:
        _PROCS.discard(proc)
        _TLS.tclt_peak = peak["bytes"]
    check_cancel()
    with open(log_file, encoding="utf-8", errors="replace") as f:
        return proc.returncode, f.read(), hung["flag"]


# ------------------------------------------------------------------- TCLT graph

def _vertex(name, vtype, resources=(), connections=(), params=(), extra=()):
    lines = ["  VERTICE_START", '    VERTICE_NAME "{}"'.format(name), '    VERTICE_TYPE "{}"'.format(vtype)]
    lines += ['    VERTICE_RESOURCE "{}" "{}"'.format(a, b) for a, b in resources]
    lines += ['    VERTICE_CONNECTION "{}" "{}"'.format(a, b) for a, b in connections]
    lines += ['    VERTICE_PARAM "{}" "{}"'.format(k, v) for k, v in params]
    lines += ["    " + e for e in extra]
    return "\n".join(lines + ["  VERTICE_END"])


def write_tclt_project(path, bands, roi_path, analysis, moravec, tp=None, tp_files=None):
    """TCLT graph: clip -> restoration -> tie points + registration -> PCA fusion (-> contrast, only with
    POSTFUSION_IN_TCLT; otherwise the contrast chain is computed by build_products, same formulas).
    tp = ({band: path}, clip_path): the tie points are located on these bands (a larger area, same
    restoration and locator parameters) and applied to the registration of `bands`.
    tp_files = {4: tpf, 2: tpf}: tie-point files already located by TCLT (other blocks of the same scene)
    are given to the registration directly, instead of locating them again. Without tp / tp_files the
    graph is the standard one."""
    cs = CONTRAST_STRETCH
    uri = lambda p: "file://" + p
    sensors = {4: ("CBERS_4_MUX", 8), 3: ("CBERS_4_MUX", 7), 2: ("CBERS_4_MUX", 6),
               1: ("CBERS_4_MUX", 5), 0: ("CBERS2B_HRC", 1)}
    tie_point_params = [
        ("EXEC_MODE", 1), ("TP_LOC_ALGO", "MORAVEC"), ("BAND_1", 0), ("BAND_2", 0), ("MAX_TIE_POINTS", 1000),
        ("PIXEL_SIZE_RELATION", 0), ("TRANS_NAME", "Affine"), ("MAX_ERROR", 10), ("MIN_TP_AREA_PERCENT", 5),
        ("MIN_TP_NUMBER_FACTOR", 5), ("ENABLE_SUBSAMPLE_OPT", "YES"), ("MORAVEC_CORR_WINDOW_W", 21),
        ("MORAVEC_WINDOW_W", 21), ("MORAVEC_FILTER_IT", 1), ("MORAVEC_MIN_ABS_CORR", moravec),
        ("ENABLE_AUTO_REPROJ", "YES")]
    register_params = [
        ("OUT_SRID", 0), ("OUT_RES_X", 2), ("OUT_RES_Y", 2), ("INTERP_METHOD", "BILINEAR_INTERP"),
        ("OUT_NO_DATA_VALUE", -10000), ("TRANS_NAME", "Affine"), ("TP_REF_SRID_PROP_NAME", "SRID_1"),
        ("TP_REF_X_PROP_NAME", "X_1"), ("TP_REF_Y_PROP_NAME", "Y_1"), ("TP_ADJ_SRID_PROP_NAME", "SRID_2"),
        ("TP_ADJ_X_PROP_NAME", "X_2"), ("TP_ADJ_Y_PROP_NAME", "Y_2")]
    order = [4, 3, 2, 1, 0]

    v = [_vertex("POLYGONS_vertice", "URI", resources=[("vector resource 2", "URI_ALIAS")],
                 params=[("OUTPUT_TYPE", "VECTOR_URI_IO_TYPE")]),
         _vertex("POLYGONS_FINAL_vertice", "URI", resources=[("vector resource 3", "URI_ALIAS")],
                 params=[("OUTPUT_TYPE", "VECTOR_URI_IO_TYPE")])]
    v += [_vertex("RASTER_B_{}ToClip_vertice".format(b), "URI", resources=[("raster resource B_{}".format(b), "URI_ALIAS")],
                  params=[("OUTPUT_TYPE", "RASTER_URI_IO_TYPE")]) for b in order]
    v += [_vertex("Clipped_by_polygons_imageB_{}_vertice".format(b), "RASTERCLIPPING",
                  connections=[("RASTER_B_{}ToClip_vertice".format(b), "RASTER"), ("POLYGONS_vertice", "POLYGONS")])
          for b in order]
    v += [_vertex("restore_B{}_vertice".format(b), "RASTER_RESTORATION",
                  connections=[("Clipped_by_polygons_imageB_{}_vertice".format(b), "INPUT_RASTER")],
                  params=[("SENSOR_TYPE", sensors[b][0]), ("SENSOR_BAND_DESIGNATIONS", sensors[b][1]),
                          ("RASTER_BANDS", 0), ("SAMPLING_FACTOR", "SAMPLING_FACTOR_1_BY_2")]) for b in order]

    src = "restore_B{}_vertice"
    if tp:
        v.append(_vertex("POLYGONS_TP_vertice", "URI", resources=[("vector resource tp", "URI_ALIAS")],
                         params=[("OUTPUT_TYPE", "VECTOR_URI_IO_TYPE")]))
        for b in TP_BANDS:
            v.append(_vertex("RASTER_TP_B_{}ToClip_vertice".format(b), "URI",
                             resources=[("raster resource TP_B_{}".format(b), "URI_ALIAS")],
                             params=[("OUTPUT_TYPE", "RASTER_URI_IO_TYPE")]))
            v.append(_vertex("Clipped_by_polygons_TP_imageB_{}_vertice".format(b), "RASTERCLIPPING",
                             connections=[("RASTER_TP_B_{}ToClip_vertice".format(b), "RASTER"),
                                          ("POLYGONS_TP_vertice", "POLYGONS")]))
            v.append(_vertex("restore_TP_B{}_vertice".format(b), "RASTER_RESTORATION",
                             connections=[("Clipped_by_polygons_TP_imageB_{}_vertice".format(b), "INPUT_RASTER")],
                             params=[("SENSOR_TYPE", sensors[b][0]), ("SENSOR_BAND_DESIGNATIONS", sensors[b][1]),
                                     ("RASTER_BANDS", 0), ("SAMPLING_FACTOR", "SAMPLING_FACTOR_1_BY_2")]))
        src = "restore_TP_B{}_vertice"

    def tie_points(b):
        if tp_files:                             # same tie-point file format TPLOCATOR writes
            return _vertex("TiePointsB{}_Vertice".format(b), "URI", resources=[("tie points B{}".format(b), "URI_ALIAS")],
                           params=[("OUTPUT_TYPE", "FILE_URI_IO_TYPE")])
        return _vertex("TiePointsB{}_Vertice".format(b), "TPLOCATOR",
                       connections=[(src.format(0), "INPUT_1"), (src.format(b), "INPUT_2")],
                       params=tie_point_params)

    def register(b, tp):
        return _vertex("RegisterB{}_UsingAdjXY_Vertice".format(b), "REGISTER",
                       connections=[("restore_B{}_vertice".format(b), "INPUT_RASTER"),
                                    ("TiePointsB{}_Vertice".format(tp), "INPUT_TIE_POINTS")],
                       params=register_params)

    v += [tie_points(4), register(4, 4), register(3, 4), tie_points(2), register(2, 2), register(1, 4)]
    if FUSION_IN_TCLT:
      v += [
        _vertex("Recomposed_registeredimage_vertice", "RECOMPOSE",
                connections=[("RegisterB{}_UsingAdjXY_Vertice".format(b), "INPUT_RASTER_{}".format(i))
                             for i, b in enumerate([4, 3, 2, 1], start=1)],
                params=[("BANDS_STRING", "INPUT_RASTER_1:0 INPUT_RASTER_2:0 INPUT_RASTER_3:0 INPUT_RASTER_4:0"),
                        ("VIRTUAL", "NO"), ("ALLOW_NO_DATA_PIXELS", "NO")]),
        _vertex("PanT2_vertice", "ARITHMETIC", connections=[("restore_B0_vertice", "INPUT_RASTER_1")],
                params=[("ARITHMETIC_STRING", "( INPUT_RASTER_1:0 * 2.0 )"), ("NORMALIZE_OUTPUT", "NO"),
                        ("INTERP_METHOD", "NN_INTERP"), ("OUT_RST_DATA_TYPE", "FLOAT_TYPE")]),
        _vertex("FUSION_Vertice", "FUSION",
                connections=[("PanT2_vertice", "HR_RASTER"), ("Recomposed_registeredimage_vertice", "LR_RASTER")],
                params=[("FUSION_METHOD", "PCA"), ("INTERP_METHOD", "BILINEAR_INTERP"), ("AUTO_ALIGN_AND_CLIP", "NO"),
                        ("PCA_HISTO_FIT_METHOD", "NO_FIT"), ("LR_BANDS_INDEXES", "0;1;2;3"), ("HR_BAND_IDX", 0),
                        ("OUT_NODATA_VALUE", -10000), ("PCA_DIRECT_MATRIX", PCA_DIRECT_MATRIX),
                        ("PCA_OUT_MIN_VALUE", 1), ("PCA_OUT_MAX_VALUE", 1023)],
                extra=['VERTICE_OUT_CACHE "YES"'])]
    if FUSION_IN_TCLT and POSTFUSION_IN_TCLT:
      v += [
        _vertex("NODATA_NRGB_Image_VERTICE", "RASTERTRANSFORM", connections=[("FUSION_Vertice", "INPUT_RASTER")],
                params=[("BANDS_INDEXES", "0;1;2;3"), ("OPERATIONS", "NODATA_OP_TYPE"), ("OLD_NODATA_VALUE", 0),
                        ("NEW_NODATA_VALUE", -10000), ("UPDATE_PIXEL_VALUES", "NO")]),
        _vertex("Recomposed_RGBimage_vertice", "RECOMPOSE", connections=[("NODATA_NRGB_Image_VERTICE", "INPUT_RASTER_1")],
                params=[("BANDS_STRING", "INPUT_RASTER_1:1 INPUT_RASTER_1:2 INPUT_RASTER_1:3"), ("VIRTUAL", "NO"),
                        ("ALLOW_NO_DATA_PIXELS", "NO")]),
        _vertex("SQUARE_ROOT{}_ContrastRGB_Vertice".format(cs), "CONTRAST",
                connections=[("Recomposed_RGBimage_vertice", "INPUT_RASTER")],
                params=[("BANDS_INDEXES", "0;1;2"), ("CONTRAST_TYPE", "SQUARE_ROOT"), ("OUT_RANGE_MIN", 1),
                        ("OUT_RANGE_MAX", 1023), ("SQUARE_R_MIN_INPUT", "0;0;0"),
                        ("SQUARE_R_MAX_INPUT", "{0};{0};{0}".format(cs))]),
        _vertex("NODATA_SQUARE_ROOT{}_ContrastRGB_Vertice".format(cs), "RASTERTRANSFORM",
                connections=[("SQUARE_ROOT{}_ContrastRGB_Vertice".format(cs), "INPUT_RASTER")],
                params=[("BANDS_INDEXES", "0;1;2"), ("OPERATIONS", "NODATA_OP_TYPE"), ("OLD_NODATA_VALUE", -10000),
                        ("NEW_NODATA_VALUE", 0), ("UPDATE_PIXEL_VALUES", "NO")]),
        _vertex("Linear_Contrast{}_RGB_Vertice".format(cs), "CONTRAST",
                connections=[("NODATA_SQUARE_ROOT{}_ContrastRGB_Vertice".format(cs), "INPUT_RASTER")],
                params=[("BANDS_INDEXES", "0;1;2"), ("CONTRAST_TYPE", "LINEAR"), ("OUT_RANGE_MIN", 1),
                        ("OUT_RANGE_MAX", 255), ("LC_MIN_INPUT", "1;1;1"), ("LC_MAX_INPUT", "1023;1023;1023")]),
    ]

    context = ["CONTEXT_START", '  CONTEXT_NAME "Context_Name_1"']
    context += ['  RESOURCE_URI "raster resource B_{}" "{}"'.format(b, uri(bands[b])) for b in range(5)]
    context += ['  RESOURCE_URI "vector resource 2" "{}"'.format(uri(roi_path)),
                '  RESOURCE_URI "vector resource 3" "{}"'.format(uri(roi_path))]
    if tp_files:
        context += ['  RESOURCE_URI "tie points B{}" "{}"'.format(b, uri(tp_files[b])) for b in (4, 2)]
    if tp:
        context += ['  RESOURCE_URI "raster resource TP_B_{}" "{}"'.format(b, uri(tp[0][b])) for b in TP_BANDS]
        context += ['  RESOURCE_URI "vector resource tp" "{}"'.format(uri(tp[1]))]
    context += ["CONTEXT_END"]
    text = "\n".join(context) + "\n\nGRAPH_START\n  GRAPH_NAME \"Graph_Name_1\"\n\n" + "\n\n".join(v)
    text += '\n\nGRAPH_END\n\nPROJECT_START\n  PROJECT_NAME "Proj_1"\n'
    text += '  ANALYSIS "{}" "Context_Name_1" "Graph_Name_1"\nPROJECT_END\n'.format(analysis)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


# ------------------------------------------------------------------ ROI & STAC

def bbox_around(lat, lon, side_km):
    dlat = side_km / 2 / 111.0
    dlon = side_km / 2 / (111.0 * math.cos(math.radians(lat)))
    return [(lon - dlon, lat - dlat), (lon + dlon, lat - dlat), (lon + dlon, lat + dlat),
            (lon - dlon, lat + dlat), (lon - dlon, lat - dlat)]


def load_roi(work_dir, quiet=False):
    """ROI expanded by ROI_BUFFER_KM as a bounding box. Returns (GeoDataFrame, gpkg_path, area_m2)."""
    roi_file = setting("ROI_FILE") if roi_mode() == "file" else None
    with _GEO_LOCK:
        if roi_file:
            path = full_path(roi_file)
            if not os.path.isfile(path):
                raise PipelineError("ROI_FILE not found: {}".format(path))
            roi = gpd.read_file(path)
            if roi.crs is None:
                raise PipelineError("ROI_FILE has no CRS.")
            label = path
        else:
            lat, lon = float(setting("ROI_LAT")), float(setting("ROI_LON"))
            side = min(max(roi_size_km(), ROI_SIZE_RANGE_KM[0]), ROI_SIZE_RANGE_KM[1])
            roi = gpd.GeoDataFrame({"id": [1]}, geometry=[Polygon(bbox_around(lat, lon, side))], crs=4326)
            label = "{:g} km square at lat {}, lon {}".format(side, lat, lon)

        roi = roi[roi.geometry.notnull() & roi.geometry.is_valid]
        if roi.empty:
            raise PipelineError("ROI has no valid geometry.")
        try:
            utm = roi.estimate_utm_crs()
        except Exception:
            utm = roi.to_crs(4326).estimate_utm_crs()
        x0, y0, x1, y1 = roi.to_crs(utm).total_bounds
        pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0) * 1000.0
        area = (x1 - x0 + 2 * pad) * (y1 - y0 + 2 * pad)
        roi = gpd.GeoDataFrame({"id": [1]}, geometry=[box(x0 - pad, y0 - pad, x1 + pad, y1 + pad)], crs=utm).to_crs(roi.crs)
        path = os.path.join(work_dir, "roi.gpkg")
        roi.to_file(path, driver="GPKG")
    if not quiet:
        log("ROI: {}".format(label))
    return roi, path, area


def mosaic_requested():
    """BDC tile mosaic around a date of interest (SCENE_IDS = "mosaic", or [] = ask)."""
    auto = isinstance(SCENE_IDS, str) and SCENE_IDS.strip().lower() == "mosaic"
    return mosaic_mode() and (auto or not SCENE_IDS)


def mosaic_date():
    d = MOSAIC_DATE or globals().get("DATE_END") or datetime.now().strftime("%Y-%m-%d")
    try:
        return datetime.strptime(d, "%Y-%m-%d")
    except ValueError:
        raise PipelineError("MOSAIC_DATE / DATE_END must be YYYY-MM-DD (got {}).".format(d))


def date_range():
    if mosaic_requested():                       # around the date of interest
        t, days = mosaic_date(), int(MOSAIC_SEARCH_DAYS)
        side = str(MOSAIC_SIDE).strip().lower()
        if side not in ("both", "before", "after"):
            raise PipelineError('MOSAIC_SIDE must be "both", "before" or "after".')
        start = t if side == "after" else t - timedelta(days=days)
        end = t if side == "before" else min(datetime.now(), t + timedelta(days=days))
        return start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
    end = globals().get("DATE_END") or datetime.now().strftime("%Y-%m-%d")
    start = globals().get("DATE_START") or (datetime.strptime(end, "%Y-%m-%d") - timedelta(days=60)).strftime("%Y-%m-%d")
    try:
        if datetime.strptime(end, "%Y-%m-%d") < datetime.strptime(start, "%Y-%m-%d"):
            raise PipelineError("DATE_END is before DATE_START.")
    except ValueError:
        raise PipelineError("Dates must be YYYY-MM-DD (got {} / {}).".format(start, end))
    return start, end


def tile_of(item):
    """PATH_ROW, e.g. CBERS_4A_WPM_20250712_207_133_L4 -> 207_133."""
    props = item.get("properties") or {}
    if props.get("path") is not None and props.get("row") is not None:
        try:
            return "{:03d}_{:03d}".format(int(props["path"]), int(props["row"]))
        except (TypeError, ValueError):
            pass
    m = re.search(r"(?<!\d)(\d{3}_\d{3})(?!\d)", item["id"])
    return m.group(1) if m else None


def date_of(item):
    props = item.get("properties") or {}
    value = props.get("datetime") or props.get("start_datetime")
    return value[:10] if value else None


def thumbnail_of(item):
    assets = item.get("assets") or {}
    for key in ("thumbnail", "browse", "preview"):
        if (assets.get(key) or {}).get("href"):
            return assets[key]["href"]
    for key, asset in assets.items():
        href = (asset or {}).get("href", "")
        if "thumbnail" in ((asset or {}).get("roles") or []) or "thumbnail" in key.lower() or href.lower().endswith(".png"):
            return href
    return None


def band_href(item, band):
    assets = item.get("assets") or {}
    for key in ("BAND{}".format(band), "band{}".format(band), "Band{}".format(band)):
        if (assets.get(key) or {}).get("href"):
            return assets[key]["href"]
    raise PipelineError("Asset BAND{} missing in {}".format(band, item.get("id")))


def vsi(href):
    return "/vsicurl/" + href if href.startswith(("http://", "https://")) else href


TRANSIENT_RETRIES = 3


def with_retries(fn, what):
    """Run fn(); retry transient failures (network/read errors) a few times before giving up."""
    for attempt in range(1, TRANSIENT_RETRIES + 1):
        try:
            return fn()
        except (Cancelled, PipelineError, KeyboardInterrupt):
            raise
        except Exception as exc:
            if attempt == TRANSIENT_RETRIES or CANCEL.is_set():
                raise
            log("  {} failed ({}); retrying in {}s...".format(what, str(exc)[:120], 5 * attempt))
            time.sleep(5 * attempt)


def stac_search(start, end, bbox):
    """All STAC items of the collection between two dates (YYYY-MM-DD) intersecting a lon/lat bbox."""
    url = STAC_URL.rstrip("/") + "/search"
    params = {"collections": COLLECTION, "datetime": "{}T00:00:00Z/{}T23:59:59Z".format(start, end),
              "bbox": "{},{},{},{}".format(*bbox), "limit": 100}
    features = []
    for _ in range(200):
        def get(url=url, params=params):
            resp = requests.get(url, params=params, headers={"Accept": "application/json"}, timeout=60)
            resp.raise_for_status()
            return resp.json()
        data = with_retries(get, "STAC search")
        features += data.get("features", [])
        nxt = next((l for l in data.get("links", []) if l.get("rel") == "next" and l.get("method", "GET") == "GET"), None)
        if not nxt or not data.get("features"):
            break
        url, params = nxt["href"], None
    return features


_ROI_POLYGON = {}
DEFAULT_ROI_SIZE_KM = 10.0
REGION_OPTIONS = {"tile": "option 1: BDC_TILE", "file": "option 2: ROI_FILE", "point": "option 3: ROI_LAT/ROI_LON"}


def setting(name):
    """A region setting, or None when it is commented out (or set to None)."""
    if name == "BDC_TILE" and not globals().get(name) and globals().get("BDC_TILES"):
        return BDC_TILES[0]
    return globals().get(name)


def roi_size_km():
    return float(setting("ROI_SIZE_KM") or DEFAULT_ROI_SIZE_KM)


def roi_mode():
    """'tile', 'file' or 'point': the one region option left uncommented in the configuration."""
    found = [mode for mode, names in (("tile", ("BDC_TILE",)), ("file", ("ROI_FILE",)),
                                      ("point", ("ROI_LAT", "ROI_LON")))
             if any(setting(n) not in (None, "") for n in names)]
    if len(found) != 1:
        raise PipelineError("Region of interest: leave exactly ONE option uncommented ({}); {}.".format(
            " | ".join(REGION_OPTIONS.values()),
            "none is set" if not found else "found " + " and ".join(REGION_OPTIONS[m] for m in found)))
    if found[0] == "point" and (setting("ROI_LAT") is None or setting("ROI_LON") is None):
        raise PipelineError("Option 3 needs both ROI_LAT and ROI_LON.")
    return found[0]


def bdc_grid():
    """BDC_GRID normalized ("sm", "BDC_SM", "bdc_sm_v2" -> "BDC_SM_V2")."""
    name = str(setting("BDC_GRID") or "BDC_SM_V2").strip().upper()
    name = name if name.startswith("BDC_") else "BDC_" + name
    name = name if name.endswith("_V2") else name + "_V2"
    if name not in BDC_TILE_SIZE_M:
        raise PipelineError("BDC_GRID must be one of {} (got {!r}).".format(", ".join(BDC_TILE_SIZE_M),
                                                                            setting("BDC_GRID")))
    return name


def bdc_tile():
    """BDC_TILE as "hhhvvv", or None when option 1 is not the one in use ("034-026", "034_026" accepted)."""
    if roi_mode() != "tile":
        return None
    digits = re.sub(r"\D", "", str(setting("BDC_TILE")))
    if len(digits) != 6:
        raise PipelineError("BDC_TILE must be 6 digits hhhvvv, e.g. \"034026\" (got {!r}).".format(setting("BDC_TILE")))
    return digits


def bdc_tile_bounds():
    """Exact bounds of BDC_TILE in the BDC Albers CRS: (x min, y min, x max, y max)."""
    tile, size = bdc_tile(), BDC_TILE_SIZE_M[bdc_grid()]
    h, v = int(tile[:3]), int(tile[3:])
    x0, y1 = BDC_ORIGIN[0] + h * size, BDC_ORIGIN[1] - v * size
    return x0, y1 - size, x0 + size, y1


def area_mode():
    """Process whole WPM scenes in blocks (a BDC tile always is: it is larger than one TCLT run)."""
    return roi_mode() == "tile" or bool(PROCESS_ENTIRE_TILE)


def area_label():
    if bdc_tile():
        return "BDC tile {} ({}, {:g} km, Albers bounds {:.0f}, {:.0f}, {:.0f}, {:.0f})".format(
            bdc_tile(), bdc_grid(), BDC_TILE_SIZE_M[bdc_grid()] / 1000, *bdc_tile_bounds())
    return full_path(setting("ROI_FILE")) if roi_mode() == "file" else "ROI"


def name_suffix():
    """Added to image/log names in BDC tile mode: one WPM scene can be cut to several BDC tiles."""
    return "_{}_{}".format(bdc_grid().replace("_V2", ""), bdc_tile()) if bdc_tile() and clip_to_area() else ""


def clip_to_area():
    """Cut the processed scenes to the area polygon (ROI_FILE always; BDC tile only with BDC_CLIP_TO_TILE)."""
    return roi_polygon() is not None and (roi_mode() != "tile" or bool(setting("BDC_CLIP_TO_TILE")))


def roi_polygon():
    """The BDC tile or ROI_FILE as one lon/lat polygon (cached), or None in option 3 (point)."""
    if bdc_tile():
        key = (bdc_grid(), bdc_tile())
        with _GEO_LOCK:
            if key not in _ROI_POLYGON:
                square = gpd.GeoSeries([box(*bdc_tile_bounds())], crs=BDC_CRS).segmentize(500.0)
                _ROI_POLYGON[key] = square.to_crs(4326).iloc[0]   # edges stay exact after reprojection
            return _ROI_POLYGON[key]
    if roi_mode() != "file":
        return None
    path = full_path(setting("ROI_FILE"))
    with _GEO_LOCK:
        if path not in _ROI_POLYGON:
            if not os.path.isfile(path):
                raise PipelineError("ROI_FILE not found: {}".format(path))
            gdf = gpd.read_file(path)
            if gdf.crs is None:
                raise PipelineError("ROI_FILE has no CRS.")
            gdf = gdf[gdf.geometry.notnull()]
            _ROI_POLYGON[path] = unary_union(list(gdf.to_crs(4326).geometry.buffer(0)))
        return _ROI_POLYGON[path]


def search_scenes():
    start, end = date_range()
    log("Region: {}".format(REGION_OPTIONS[roi_mode()]))
    polygon_mode = area_mode() and roi_polygon() is not None
    if polygon_mode:
        area = roi_polygon()                     # BDC tile / biome mode: scenes touching the polygon
        log("Area: {}".format(area_label()))
    else:
        work = tempfile.mkdtemp(prefix="search_", dir=temp_root())
        try:
            roi, _, _ = load_roi(work)
        finally:
            shutil.rmtree(work, ignore_errors=True)
        area = unary_union(list(roi.to_crs(4326).geometry))

    log("Searching {} from {} to {}...".format(COLLECTION, start, end))
    t0 = datetime.strptime(start, "%Y-%m-%d")
    scenes = []
    for it in stac_search(start, end, area.bounds):
        day = date_of(it)
        if not day or not shape(it["geometry"]).intersects(area):
            continue
        props = it.get("properties") or {}
        cloud = next((props[k] for k in ("eo:cloud_cover", "cloud_cover") if props.get(k) is not None), None)
        cover = shape(it["geometry"]).intersection(area).area / area.area if polygon_mode else None
        scenes.append({"id": it["id"], "tile": tile_of(it), "date": day, "cloud": cloud, "cover": cover,
                       "days": (datetime.strptime(day, "%Y-%m-%d") - t0).days,
                       "thumbnail": thumbnail_of(it), "item": it})
    scenes.sort(key=lambda s: (s["date"], s["tile"] or ""))
    log("{} scene(s) intersect the {}.".format(len(scenes), "area" if polygon_mode else "ROI"))
    if not scenes:
        nearest_dates(area, start, end, polygon_mode)
    return scenes


def nearest_dates(area, start, end, polygon_mode, months=6):
    """No scene in the period: show the closest dates (up to `months` before/after) that have scenes."""
    t0, t1 = datetime.strptime(start, "%Y-%m-%d"), datetime.strptime(end, "%Y-%m-%d")
    lo, hi = t0 - timedelta(days=31 * months), min(t1 + timedelta(days=31 * months), datetime.now())
    try:
        found = {}
        for it in stac_search(lo.strftime("%Y-%m-%d"), hi.strftime("%Y-%m-%d"), area.bounds):
            geom = shape(it["geometry"])
            if date_of(it) and geom.intersects(area):
                cover = geom.intersection(area).area / area.area
                found.setdefault(date_of(it), []).append("{} ({:.0f}%)".format(tile_of(it), 100 * cover)
                                                         if polygon_mode else tile_of(it))
    except Exception as exc:                     # only a hint: never fail because of it
        log("  (could not look for other dates: {})".format(str(exc)[:120]))
        return
    if not found:
        log("  No scene of {} touches the area from {:%Y-%m-%d} to {:%Y-%m-%d} either.".format(COLLECTION, lo, hi))
        return
    before = sorted(d for d in found if d < start)[-3:]
    after = sorted(d for d in found if d > end)[:3]
    log("  Closest dates with scenes{}:".format(" (% = share of the area covered)" if polygon_mode else ""))
    for day in before + after:
        log("    {}  {}".format(day, ", ".join(sorted(found[day]))))
    log("  Set DATE_START / DATE_END to include them.")


_DAY_CACHE = {}
_DAY_LOCK = threading.Lock()


def same_date_features(day, bounds):
    """STAC items of one date around `bounds` (cached: blocks of a tile share one query)."""
    with _DAY_LOCK:
        cached = _DAY_CACHE.get(day)
        if cached and box(*cached[0]).contains(box(*bounds)):
            return cached[1]
    wide = (bounds[0] - 1.0, bounds[1] - 1.0, bounds[2] + 1.0, bounds[3] + 1.0)
    features = stac_search(day, day, wide)
    with _DAY_LOCK:
        _DAY_CACHE[day] = (wide, features)
    return features


def same_date_tiles(day, area, keep):
    """Scenes of date `day` intersecting `area` (lon/lat geometry), one per tile.
    Tiles already in `keep` ({tile: item}) keep their scene."""
    tiles = dict(keep)
    for it in sorted(same_date_features(day, area.bounds), key=lambda i: i["id"]):
        tile = tile_of(it)
        if tile and tile not in tiles and date_of(it) == day and shape(it["geometry"]).intersects(area):
            tiles[tile] = it
    return tiles


_SUN_CACHE = {}


def sun_elevation(item):
    """Sun elevation from the scene XML metadata (90 if unavailable). Cached: every block of a scene
    needs it."""
    key = item.get("id")
    if key in _SUN_CACHE:
        return _SUN_CACHE[key]
    value = _read_sun_elevation(item)
    if value is not None:                        # only real values are cached (a failed read is retried)
        _SUN_CACHE[key] = value
    return 90.0 if value is None else value


def _read_sun_elevation(item):
    for key, asset in (item.get("assets") or {}).items():
        if (key.lower().endswith("xml") or key.lower() == "metadata") and (asset or {}).get("href"):
            try:
                r = requests.get(asset["href"], timeout=60)
                if r.status_code != 200:
                    continue
                root = ET.fromstring(r.text)
                image = next((c for c in root if "image" in c.tag and "imageMode" not in c.tag), None)
                for child in (image if image is not None else []):
                    if "sunPosition" in child.tag:
                        return float(child[0].text)
            except (requests.RequestException, ET.ParseError, ValueError, IndexError):
                pass
    return None


# -------------------------------------------------------------------- pipeline

def crop_band(href, roi):
    def read():
        with rasterio.Env(**REMOTE_ENV), rasterio.open(vsi(href)) as src:
            nodata = src.nodata if src.nodata is not None else 0
            with _GEO_LOCK:
                geoms = [mapping(g) for g in roi.to_crs(src.crs).geometry]
            # filled right away (same values as filling later) - no masked array kept in RAM
            data, transform = rio_mask(src, geoms, crop=True, filled=True, nodata=nodata, all_touched=True)
            profile = src.profile.copy()
        profile.update(height=data.shape[1], width=data.shape[2], transform=transform, nodata=nodata)
        return data, profile
    return with_retries(read, "Reading " + os.path.basename(href))


def merge_crops(crops):
    """Mosaic crops from several tiles (reprojecting to the first tile's CRS if needed)."""
    def filled(arr, nodata):
        return arr.filled(nodata) if np.ma.isMaskedArray(arr) else np.asarray(arr)

    if len(crops) == 1:
        arr, profile = crops[0]
        return filled(arr, profile["nodata"]), profile

    ref_crs = crops[0][1]["crs"]
    mem_files, datasets = [], []
    try:
        for arr, profile in crops:
            data = filled(arr, profile["nodata"])
            if profile["crs"] != ref_crs:
                transform, w, h = calculate_default_transform(
                    profile["crs"], ref_crs, profile["width"], profile["height"],
                    *array_bounds(profile["height"], profile["width"], profile["transform"]))
                out = np.zeros((data.shape[0], h, w), dtype=data.dtype)
                reproject(source=data, destination=out, src_transform=profile["transform"], src_crs=profile["crs"],
                          dst_transform=transform, dst_crs=ref_crs, src_nodata=profile["nodata"],
                          dst_nodata=profile["nodata"], resampling=Resampling.cubic)
                data, profile = out, dict(profile, crs=ref_crs, transform=transform, width=w, height=h)
            mf = MemoryFile()
            with mf.open(**dict(profile, driver="GTiff", BIGTIFF="YES")) as ds:
                ds.write(data)
            mem_files.append(mf)
            datasets.append(mf.open())
        # keep the first (primary) tile's pixel grid: snap the union bounds outward onto it
        ref = datasets[0]
        rx, ry = ref.res
        def grow(distance, step):
            return max(0, math.ceil(round(distance / step, 6))) * step
        left = ref.bounds.left - grow(ref.bounds.left - min(d.bounds.left for d in datasets), rx)
        top = ref.bounds.top + grow(max(d.bounds.top for d in datasets) - ref.bounds.top, ry)
        right = ref.bounds.right + grow(max(d.bounds.right for d in datasets) - ref.bounds.right, rx)
        bottom = ref.bounds.bottom - grow(ref.bounds.bottom - min(d.bounds.bottom for d in datasets), ry)
        merged, transform = rio_merge(datasets, bounds=(left, bottom, right, top), res=(rx, ry), nodata=ref.nodata)
        profile = datasets[0].profile.copy()
        profile.update(height=merged.shape[1], width=merged.shape[2], transform=transform)
        return merged, profile
    finally:
        for ds in datasets:
            ds.close()
        for mf in mem_files:
            mf.close()


def finish_band(band, crops, work_dir, scene_id, cos_az, threads):
    """Mosaic, fill 1-pixel nodata gaps, sun-elevation correction, 0.75-pixel shift, write GeoTIFF."""
    check_cancel()
    data, profile = merge_crops(crops)
    crops.clear()                                # the raw crops are not needed any more: free them now
    nodata = profile["nodata"]
    valid = (data[0] != nodata).view("uint8")    # 0 = fill, 1 = keep
    image = data[0].astype("float32")
    del data
    out = fillnodata(image, mask=valid, max_search_distance=1, smoothing_iterations=0)
    del image, valid
    for r in range(0, out.shape[0], 2048):      # float64 division in row chunks: exact, low RAM
        out[r:r + 2048] = (out[r:r + 2048] / np.float64(cos_az)).astype("float32")
    t = profile["transform"]
    # Uncompressed, in strips: TerraLib reads the bands row by row; with compressed 512x512 tiles it
    # decompressed the same tiles over and over on wide (pan) bands. Pixel values are unchanged.
    for key in ("compress", "predictor", "blockxsize", "blockysize", "zstd_level", "zlevel", "num_threads"):
        profile.pop(key, None)
    profile.update(count=1, dtype="float32", driver="GTiff", tiled=False, BIGTIFF="IF_SAFER",
                   nodata=nodata, transform=Affine(t.a, t.b, t.c - t.a * 0.75, t.d, t.e, t.f + t.a * 0.75))
    path = os.path.join(work_dir, "{}_BAND{}.tif".format(scene_id, band))
    with rasterio.open(path, "w", **profile) as dst:
        dst.write(out, 1)
    del out
    gc.collect()
    log("  BAND{} ready".format(band))
    return path


def prepare_bands(by_tile, roi, work_dir, scene_id, cos_az, threads, bands=range(5)):
    """Read the bands of every tile in parallel (network I/O), then finish each band in its own thread.
    Returns {band: path}."""
    tiles = list(by_tile)                  # primary tile(s) first: they define the pixel grid
    bands = list(bands)
    keys = [(b, t) for b in bands for t in tiles]
    with ThreadPoolExecutor(min(len(keys), max(4, threads))) as ex:
        futures = {k: ex.submit(crop_band, band_href(by_tile[k[1]], k[0]), roi) for k in keys}
        crops = {k: f.result() for k, f in futures.items()}
    check_cancel()
    log("  Bands downloaded ({} reads)".format(len(keys)))
    with ThreadPoolExecutor(len(bands)) as ex:
        futures = {b: ex.submit(finish_band, b, [crops.pop((b, t)) for t in tiles], work_dir, scene_id, cos_az, threads)
                   for b in bands}
        return {b: f.result() for b, f in futures.items()}


def find_output(work_dir, vertex):
    for root, _, files in os.walk(work_dir):
        for f in files:
            if vertex.lower() in f.lower() and f.lower().endswith((".tif", ".tiff")):
                return os.path.join(root, f)
    raise PipelineError("TCLT output '{}' not found.".format(vertex))


FUSION_NODATA = -10000.0
_PCA_M = None


def pca_matrices():
    global _PCA_M
    if _PCA_M is None:
        m = np.array([float(x) for x in PCA_DIRECT_MATRIX.split(";")], dtype="float64").reshape(4, 4)
        _PCA_M = (m, np.linalg.inv(m))
    return _PCA_M


def _cloop_matmul(a, x):
    """a (4x4) @ x (4, ...) summed left to right in double, as TerraLib's loops do."""
    out = np.empty(x.shape, dtype="float64")
    for i in range(4):
        acc = a[i, 0] * x[0]
        for j in range(1, 4):
            acc = acc + a[i, j] * x[j]
        out[i] = acc
    return out


def tl_interp(lr, colf, rowf, nodata):
    """TerraLib's "bilinear" interpolation (te::rst::Interpolator), reproduced: inverse distance over the 4
    neighbours (min = floor, max = ceil: an integer coordinate uses a single row/column), with TerraLib's
    distance to the (max row, max col) neighbour sqrt(rowDifMax^2 + colDifMax * colDifMin); a neighbour at
    distance 0 gives its own value; if any of the 4 neighbours is no-data, the nearest neighbour's value
    (no-data if it is no-data). lr (bands, h, w); colf/rowf: coordinates in lr pixels. Returns float64."""
    nb, h, w = lr.shape
    c0, r0, c1, r1 = np.floor(colf), np.floor(rowf), np.ceil(colf), np.ceil(rowf)
    cmin, cmax, rmin, rmax = colf - c0, c1 - colf, rowf - r0, r1 - rowf
    dist = (np.sqrt(rmin * rmin + cmin * cmin), np.sqrt(rmin * rmin + cmax * cmax),
            np.sqrt(rmax * rmax + cmin * cmin), np.sqrt(rmax * rmax + cmax * cmin))
    c0i, c1i = np.clip(c0.astype(np.int64), 0, w - 1), np.clip(c1.astype(np.int64), 0, w - 1)
    r0i, r1i = np.clip(r0.astype(np.int64), 0, h - 1), np.clip(r1.astype(np.int64), 0, h - 1)
    num = np.zeros((nb,) + colf.shape)
    den = np.zeros(colf.shape)
    exact = np.zeros(colf.shape, bool)
    exact_val = np.zeros((nb,) + colf.shape)
    anynod = np.zeros(colf.shape, bool)
    for d, (ri, ci) in zip(dist, ((r0i, c0i), (r0i, c1i), (r1i, c0i), (r1i, c1i))):
        vals = lr[:, ri, ci].astype("float64")
        anynod |= (vals == nodata).any(axis=0)
        with np.errstate(divide="ignore"):
            wk = np.where(d == 0, 0.0, 1.0 / d)
        num += wk * vals
        den += wk
        hit = (d == 0) & ~exact
        exact_val[:, hit] = vals[:, hit]
        exact |= hit
    with np.errstate(invalid="ignore", divide="ignore"):
        res = num / den
    res[:, exact] = exact_val[:, exact]
    rn = np.clip(np.floor(rowf + 0.5).astype(np.int64), 0, h - 1)
    cn = np.clip(np.floor(colf + 0.5).astype(np.int64), 0, w - 1)
    res[:, anynod] = lr[:, rn, cn][:, anynod]
    return res


class PythonFusion:
    """TCLT's RECOMPOSE (B4,B3,B2,B1) + ARITHMETIC (pan x 2) + FUSION (PCA, fixed matrix, NO_FIT, "bilinear",
    output range 1-1023, no-data -10000), computed from TCLT's registered bands and restored pan.
      RECOMPOSE: bands on another grid than B4's are taken by geographic nearest neighbour; a pixel with
                 no-data in any band is no-data in all
      FUSION: the LR raster is interpolated at HR pixel (r, c) -> LR (r*(h-1)/(H-1), c*(w-1)/(W-1)) (TerraLib
              resamples it to the HR size by indices: AUTO_ALIGN_AND_CLIP=NO), stored float32; principal
              components with the direct matrix, stored float32; component 1 replaced by the pan; inverse
              matrix; clipped to [1, 1023]; no-data where the interpolated LR or the pan (0) is no-data."""

    def __init__(self, work_dir):
        self.hr_path = find_output(work_dir, "restore_B0_vertice")
        self.reg_paths = [find_output(work_dir, "RegisterB{}_UsingAdjXY_Vertice".format(b)) for b in (4, 3, 2, 1)]
        with rasterio.open(self.hr_path) as hr, rasterio.open(self.reg_paths[0]) as ref:
            self.H, self.W = hr.height, hr.width
            self.h, self.w = ref.height, ref.width
            self.ref_transform = ref.transform
            self.hr_nodata = hr.nodata if hr.nodata is not None else 0.0
        self.sx = (self.w - 1) / (self.W - 1)
        self.sy = (self.h - 1) / (self.H - 1)

    def _lr(self, r0, r1, c0, c1):
        """Recomposed LR raster, window rows r0:r1, cols c0:c1 of B4's grid (float32)."""
        out = np.empty((4, r1 - r0, c1 - c0), dtype="float32")
        t = self.ref_transform
        for i, path in enumerate(self.reg_paths):
            with rasterio.open(path) as src:
                if src.transform == t and src.height == self.h and src.width == self.w:
                    out[i] = src.read(1, window=Window(c0, r0, c1 - c0, r1 - r0))
                    continue
                st = src.transform
                cols = np.arange(c0, c1, dtype="float64")
                rows = np.arange(r0, r1, dtype="float64")
                sc = np.floor((t.c + (cols + 0.5) * t.a - st.c) / st.a).astype(np.int64)
                sr = np.floor((t.f + (rows + 0.5) * t.e - st.f) / st.e).astype(np.int64)
                okc = (sc >= 0) & (sc < src.width)
                okr = (sr >= 0) & (sr < src.height)
                band = np.full((r1 - r0, c1 - c0), FUSION_NODATA, dtype="float32")
                if okc.any() and okr.any():
                    a0, a1 = int(sc[okc].min()), int(sc[okc].max()) + 1
                    b0, b1 = int(sr[okr].min()), int(sr[okr].max()) + 1
                    data = src.read(1, window=Window(a0, b0, a1 - a0, b1 - b0))
                    band[np.ix_(okr, okc)] = data[np.ix_(sr[okr] - b0, sc[okc] - a0)]
                out[i] = band
        out[:, (out == FUSION_NODATA).any(axis=0)] = FUSION_NODATA
        return out

    def compute(self, row0, rows, col0, cols):
        """Fusion output (4 bands, float32) for HR rows row0:row0+rows, cols col0:col0+cols."""
        m, mi = pca_matrices()
        with rasterio.open(self.hr_path) as hr_src:
            hr = hr_src.read(1, window=Window(col0, row0, cols, rows), out_dtype="float64")
        hr = (hr * 2.0).astype("float32")                        # ARITHMETIC ( B0 * 2.0 ), FLOAT_TYPE
        colf = np.arange(col0, col0 + cols, dtype="float64") * self.sx
        rowf = np.arange(row0, row0 + rows, dtype="float64") * self.sy
        lc0, lc1 = max(0, int(np.floor(colf[0]))), min(self.w, int(np.ceil(colf[-1])) + 2)
        lr0, lr1 = max(0, int(np.floor(rowf[0]))), min(self.h, int(np.ceil(rowf[-1])) + 2)
        lr = self._lr(lr0, lr1, lc0, lc1)
        cf, rf = np.meshgrid(colf - lc0, rowf - lr0)
        v = tl_interp(lr, cf, rf, FUSION_NODATA).astype("float32")
        del cf, rf, lr
        nodata = (v == FUSION_NODATA).any(axis=0) | (hr == self.hr_nodata)
        pc = _cloop_matmul(m, v.astype("float64")).astype("float32")
        pc[0] = hr
        del v
        out = np.clip(_cloop_matmul(mi, pc.astype("float64")), 1.0, 1023.0).astype("float32")
        out[:, nodata] = FUSION_NODATA
        return out


def rgb_from_fusion(rgb, contrast=None):
    """TCLT's post-fusion chain, reproduced bit for bit (checked against TCLT's own output on real fusion
    data): TerraLib computes in double and stores float32 between steps. rgb = fusion bands 1, 2, 3
    (R, G, B), float32 (3, rows, cols).
      RASTERTRANSFORM no-data 0 -> -10000 (metadata only: pixel values unchanged)
      RECOMPOSE R,G,B with ALLOW_NO_DATA_PIXELS=NO: a pixel with no-data in any band is no-data in all
      CONTRAST SQUARE_ROOT: sqrt(v - min) * (1023 - 1) / sqrt(max - min), min 0, max CONTRAST_STRETCH;
               no-data stays -10000; not clipped to the output range
      RASTERTRANSFORM no-data -10000 -> 0 (metadata only: -10000 pixels become ordinary values)
      CONTRAST LINEAR: (v - 1) * (255 - 1) / (1023 - 1) + 1, not clipped
    then, as before with TCLT's output, the 8-bit value is clip(round(v), 0, 255).
    Returns uint8 (3, rows, cols); pixels outside the image are set to 0 by the caller."""
    nodata = (rgb == FUSION_NODATA).any(axis=0)
    sq_min, sq_max = 0.0, float(CONTRAST_STRETCH if contrast is None else contrast)
    sq_gain = (1023.0 - 1.0) / math.sqrt(sq_max - sq_min)
    lin_gain = (255.0 - 1.0) / (1023.0 - 1.0)
    out = np.empty(rgb.shape, dtype="uint8")
    for b in range(rgb.shape[0]):                # one band at a time in float64: low RAM
        v = rgb[b].astype("float64")
        v -= sq_min
        with np.errstate(invalid="ignore"):      # sqrt of no-data pixels: replaced right below
            np.sqrt(v, out=v)
        v *= sq_gain
        v[nodata] = FUSION_NODATA
        v = v.astype("float32").astype("float64")    # TCLT stores the square-root output as float32
        v -= 1.0
        v *= lin_gain
        v += 1.0
        v = v.astype("float32")                      # ... and the linear output too
        out[b] = np.clip(np.round(v), 0, 255).astype("uint8")
    return out


_PF_CACHE = {}


def _product_chunk(spec):
    """One chunk of rows of the final products (runs in a worker process, or a thread). Everything it needs is
    in `spec` (worker processes do not see settings changed at run time). Returns (row, rows, result, stats):
    result = {kind: array}; stats = (pixels with image data inside the crop, pixels inside the crop)."""
    (row, rows, col_off, row_off, width, out_transform, geoms, fusion_nodata, work_dir, fusion_path, rgb_path,
     fusion_in_tclt, post_in_tclt, gen_nrgb, gen_rgb, contrast, sub_rows) = spec
    inside = geometry_mask(geoms, out_shape=(rows, width), all_touched=True, invert=True,
                           transform=window_transform(Window(0, row, width, rows), out_transform))
    win = Window(col_off, row_off + row, width, rows)
    if not fusion_in_tclt:
        pf = _PF_CACHE.get(work_dir)
        if pf is None:
            if len(_PF_CACHE) > 16:
                _PF_CACHE.clear()
            pf = _PF_CACHE[work_dir] = PythonFusion(work_dir)
        fusion = np.concatenate([pf.compute(row_off + row + r, min(sub_rows, rows - r), col_off, width)
                                 for r in range(0, rows, sub_rows)], axis=1)
    else:
        need_all = gen_nrgb or (gen_rgb and not post_in_tclt)
        with rasterio.open(fusion_path) as src:
            fusion = src.read(None if need_all else 1, window=win, out_dtype="float32")
    band0 = fusion[0] if fusion.ndim == 3 else fusion
    nodata = (band0 == fusion_nodata) | np.isnan(band0)
    drop = nodata | ~inside
    stats = (int((inside & ~nodata).sum()), int(inside.sum()))
    result = {}
    if gen_nrgb:
        nrgb = np.clip(np.round(fusion), -32768, 32767).astype("int16")
        nrgb[:, drop] = 0
        result["NRGB"] = nrgb
    if gen_rgb and not (post_in_tclt and fusion_in_tclt):
        rgb = rgb_from_fusion(fusion[1:4], contrast)
    elif gen_rgb:
        with rasterio.open(rgb_path) as src:
            rgb = src.read(window=win, out_dtype="float32")
        rgb = np.clip(np.round(rgb), 0, 255).astype("uint8")
    del fusion, band0
    if gen_rgb:
        rgb[:, drop] = 0
        result["RGB"] = rgb
    return row, rows, result, stats


# Worker processes for the products: numpy's work in many threads of one Python process is serialised by the
# GIL (4 blocks x 8 threads ran at the speed of ~1); separate processes use all CPUs. "spawn" (not fork): this
# process has threads. Not in Jupyter (the functions of a notebook cannot be loaded by a worker).
USE_PROCESS_POOL = True
_POOL = {"pool": None}
_POOL_LOCK = threading.Lock()


def _pool_init():
    os.environ["GDAL_CACHEMAX"] = "256"          # per worker (the main process keeps the large cache)
    os.environ["GDAL_NUM_THREADS"] = "1"


def product_pool():
    with _POOL_LOCK:
        if _POOL["pool"] is None and USE_PROCESS_POOL and not in_jupyter():
            import multiprocessing
            from concurrent.futures import ProcessPoolExecutor
            try:
                _POOL["pool"] = ProcessPoolExecutor(max_workers=detect_cpus(), initializer=_pool_init,
                                                    mp_context=multiprocessing.get_context("spawn"))
            except Exception as exc:
                log("  Worker processes unavailable ({}); using threads.".format(exc))
                globals()["USE_PROCESS_POOL"] = False
        return _POOL["pool"]


def shutdown_product_pool(cancel=False):
    with _POOL_LOCK:
        pool, _POOL["pool"] = _POOL["pool"], None
    if pool is not None:
        pool.shutdown(wait=not cancel, cancel_futures=cancel)


_PRODUCT_STATS = {}                            # product path -> (m2 with image data, m2 of the crop)


def build_products(work_dir, roi_path, threads):
    """Crop the TCLT outputs to the ROI block by block (low RAM, parallel) into temporary GeoTIFFs.
    Pixels flagged invalid by the fusion (nodata/NaN) or outside the ROI become 0."""
    pyfusion = None if FUSION_IN_TCLT else PythonFusion(work_dir)
    fusion_path = find_output(work_dir, "FUSION_Vertice") if FUSION_IN_TCLT else pyfusion.hr_path   # same grid
    rgb_path = (find_output(work_dir, "Linear_Contrast{}_RGB_Vertice".format(CONTRAST_STRETCH))
                if GENERATE_RGB and POSTFUSION_IN_TCLT and FUSION_IN_TCLT else None)
    with rasterio.open(fusion_path) as src:
        with _GEO_LOCK:
            geoms = [mapping(g) for g in gpd.read_file(roi_path).to_crs(src.crs).geometry]
        _, out_transform, window = raster_geometry_mask(src, geoms, all_touched=True, crop=True)
        fusion_nodata = (src.nodata if src.nodata is not None else -10000.0) if FUSION_IN_TCLT else FUSION_NODATA
        crs = src.crs
    width, height = int(window.width), int(window.height)
    base = dict(driver="GTiff", width=width, height=height, crs=crs, transform=out_transform, nodata=0, tiled=True,
                blockxsize=512, blockysize=512, compress="zstd", zstd_level=1, BIGTIFF="YES", num_threads=max(1, threads))
    targets = {}
    if GENERATE_NRGB:
        targets["NRGB"] = (os.path.join(work_dir, "product_NRGB.tif"), dict(base, count=4, dtype="int16"))
    if GENERATE_RGB:
        targets["RGB"] = (os.path.join(work_dir, "product_RGB.tif"), dict(base, count=3, dtype="uint8"))

    def spec(row):
        return (row, min(EXPORT_BLOCK_ROWS, height - row), int(window.col_off), int(window.row_off), width,
                out_transform, geoms, fusion_nodata, work_dir, fusion_path, rgb_path, FUSION_IN_TCLT,
                POSTFUSION_IN_TCLT, GENERATE_NRGB, GENERATE_RGB, CONTRAST_STRETCH, FUSION_SUB_ROWS)

    # The Python fusion is CPU work: worker processes. Reading TCLT's fusion (FUSION_IN_TCLT) is disk work: threads.
    pool = product_pool() if not FUSION_IN_TCLT else None
    workers = max(1, min(threads, EXPORT_WORKERS_MAX)) if pool is None else max(1, threads)
    work_bytes = 16 + 1 + (8 if GENERATE_NRGB else 0) + (3 + 24 if GENERATE_RGB else 0)   # fusion + mask + outputs + float64
    if not FUSION_IN_TCLT:                       # + the Python fusion's temporaries for one sub-chunk (~290 B/px measured)
        work_bytes += 16 + 400.0 * FUSION_SUB_ROWS / EXPORT_BLOCK_ROWS
    result_bytes = (8 if GENERATE_NRGB else 0) + (3 if GENERATE_RGB else 0)
    chunk_px = EXPORT_BLOCK_ROWS * width
    ram_gb = 0.5 + chunk_px * (workers * work_bytes + 2 * workers * result_bytes) / 1024 ** 3
    def write_all(pool, workers):
        valid = inside_px = 0
        outs = {k: rasterio.open(path, "w", **prof) for k, (path, prof) in targets.items()}
        own_threads = ThreadPoolExecutor(workers) if pool is None else None
        pending = []
        try:
            submit = (pool or own_threads).submit
            starts = list(range(0, height, EXPORT_BLOCK_ROWS))
            for row in starts:                   # bounded look-ahead keeps RAM low
                check_cancel()
                pending.append(submit(_product_chunk, spec(row)))
                while len(pending) >= 2 * workers or (row == starts[-1] and pending):
                    r0, rows, result, stats = pending.pop(0).result()
                    for k, arr in result.items():
                        outs[k].write(arr, window=Window(0, r0, width, rows))
                    valid += stats[0]
                    inside_px += stats[1]
        finally:
            for f in pending:
                f.cancel()
            if own_threads is not None:
                own_threads.shutdown(wait=True)
            for ds in outs.values():
                ds.close()
        return valid, inside_px

    from concurrent.futures.process import BrokenProcessPool
    with RAM_BUDGET.hold(ram_gb):
        try:
            valid, inside_px = write_all(pool, workers)
        except BrokenProcessPool as exc:         # never lose the block: redo it with threads
            log("  Worker processes failed ({}); writing this block with threads.".format(str(exc)[:100]))
            globals()["USE_PROCESS_POOL"] = False
            shutdown_product_pool(cancel=True)
            valid, inside_px = write_all(None, max(1, min(threads, EXPORT_WORKERS_MAX)))
    products = {k: path for k, (path, _) in targets.items()}
    pixel_m2 = abs(out_transform.a * out_transform.e)
    for path in products.values():
        _PRODUCT_STATS[path] = (valid * pixel_m2, inside_px * pixel_m2)
    return products


def remove_partial(path):
    for p in (path, path + ".aux.xml"):
        try:
            os.remove(p)
        except OSError:
            pass


def bdc_grid_transform(src, dst_crs, res):
    """Output grid in the BDC Albers CRS: pixel edges on the BDC grid (they line up with the Sentinel-2
    16D cube pixels) and, with BDC_TILE, never outside the tile."""
    from rasterio.warp import transform_bounds
    left, bottom, right, top = transform_bounds(src.crs, dst_crs, *src.bounds, densify_pts=101)
    if bdc_tile() and clip_to_area():
        tx0, ty0, tx1, ty1 = bdc_tile_bounds()
        left, bottom, right, top = max(left, tx0), max(bottom, ty0), min(right, tx1), min(top, ty1)
    rx, ry = res
    ox, oy = BDC_ORIGIN
    snap = lambda value, origin, step, up: origin + (math.ceil if up else math.floor)(round((value - origin) / step, 6)) * step
    left, right = snap(left, ox, rx, False), snap(right, ox, rx, True)
    bottom, top = snap(bottom, oy, ry, False), snap(top, oy, ry, True)
    w, h = max(1, int(round((right - left) / rx))), max(1, int(round((top - bottom) / ry)))
    return Affine(rx, 0.0, left, 0.0, -ry, top), w, h


def export(tmp_path, dst_path, threads):
    """Final image: optional reprojection, then JP2 (lossless/lossy) or GeoTIFF (ZSTD).
    JP2 keeps nodata=0 in its .aux.xml sidecar (JPEG2000 cannot store nodata itself); with KEEP_AUX_XML = False
    the sidecar is deleted."""
    with rasterio.open(tmp_path) as src:
        source = src
        if OUTPUT_CRS:
            res = (abs(src.transform.a), abs(src.transform.e))
            if str(OUTPUT_CRS).strip().upper() == "BDC":
                dst_crs = CRS.from_proj4(BDC_CRS)
                transform, w, h = bdc_grid_transform(src, dst_crs, res)
            else:
                dst_crs = CRS.from_epsg(OUTPUT_CRS) if isinstance(OUTPUT_CRS, int) else CRS.from_string(OUTPUT_CRS)
                transform, w, h = calculate_default_transform(src.crs, dst_crs, src.width, src.height, *src.bounds,
                                                              resolution=res)
            source = WarpedVRT(src, crs=dst_crs, transform=transform, width=w, height=h,
                               resampling=Resampling.cubic, src_nodata=0, nodata=0)
        try:
            if OUTPUT_FORMAT.upper() == "JP2":
                opts = dict(REVERSIBLE="YES", QUALITY=100) if LOSSLESS else dict(REVERSIBLE="NO", QUALITY=int(JP2_QUALITY))
                try:
                    with rasterio.Env(GDAL_NUM_THREADS=str(max(1, threads))):
                        rasterio.shutil.copy(source, dst_path, driver="JP2OpenJPEG", **opts)
                    if not KEEP_AUX_XML and os.path.exists(dst_path + ".aux.xml"):
                        os.remove(dst_path + ".aux.xml")
                    return dst_path
                except Exception as exc:
                    remove_partial(dst_path)
                    log("  JP2 unavailable ({}); writing GeoTIFF.".format(exc))
            dst_path = os.path.splitext(dst_path)[0] + ".tif"
            try:
                with rasterio.Env(GDAL_PAM_ENABLED="NO"):
                    rasterio.shutil.copy(source, dst_path, driver="GTiff", COMPRESS="ZSTD", ZSTD_LEVEL=9, PREDICTOR=2,
                                         TILED="YES", BIGTIFF="IF_SAFER", NUM_THREADS=str(max(1, threads)))
            except BaseException:
                remove_partial(dst_path)
                raise
            return dst_path
        finally:
            if source is not src:
                source.close()


def new_work_dir(prefix="wpm_"):
    work = tempfile.mkdtemp(prefix=prefix, dir=temp_root())
    _WORK_DIRS.add(work)
    return work


def drop_work_dir(work):
    if KEEP_TEMP:
        log("Temporary files kept: {}".format(work))
    else:
        shutil.rmtree(work, ignore_errors=True)
    _WORK_DIRS.discard(work)


def folder_gb(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total / 1024 ** 3


def scene_info(items):
    """One scene per tile. Returns (by_tile, scene_id, tag) - tag = date_tiles."""
    by_tile = {}
    for it in items:
        tile = tile_of(it)
        if tile is None:
            raise PipelineError("Cannot read the tile of {}".format(it.get("id")))
        if tile in by_tile and by_tile[tile]["id"] != it["id"]:
            raise PipelineError("Two scenes for tile {} on the same date; select only one.".format(tile))
        by_tile[tile] = it
    tag = "{}_{}".format(min(date_of(it) for it in by_tile.values()).replace("-", ""), "_".join(sorted(by_tile)))
    return by_tile, "CBERS_4A_WPM_{}_L4".format(tag), tag


def footprint_of(by_tile):
    return unary_union([shape(it["geometry"]) for it in by_tile.values()])


def write_clip_in_raster_crs(clip, raster_path, path):
    """Clip polygon for TCLT in the same CRS as the bands (densified so its edges keep their shape),
    so TerraLib does not have to reproject while clipping."""
    with rasterio.open(raster_path) as src:
        raster_crs = src.crs
    with _GEO_LOCK:
        if clip.crs == raster_crs:                        # already in the bands' CRS: same polygon as before
            clip.to_file(path, driver="GPKG")
            return
        step = 0.0005 if clip.crs.is_geographic else 50.0
        dense = clip.copy()
        dense["geometry"] = dense.geometry.segmentize(step)
        dense.to_crs(raster_crs).to_file(path, driver="GPKG")


# ---------------------------------------------------------------- shared tie points

TPF_HEADER = "SRID_1;COL_1;ROW_1;X_1;Y_1;SRID_2;COL_2;ROW_2;X_2;Y_2"
MIN_SHARED_TIE_POINTS = 15                     # TPLOCATOR minimum for an affine (3 points x MIN_TP_NUMBER_FACTOR 5)
MIN_SHARED_TP_AREA = 0.05                      # tie points must spread over >= 5% of the area (MIN_TP_AREA_PERCENT)
_TP_POOL = {}                                  # (date, orbit path) -> [{4: tpf, 2: tpf}, ...]
_TP_POOL_LOCK = threading.Lock()
_EPSG_CACHE = {}


def pass_key(by_tile):
    """Tie points are shared inside one pass of the satellite: same date and orbit path."""
    item = next(iter(by_tile.values()))
    return date_of(item), (tile_of(item) or "?").split("_")[0]


def save_tie_points(by_tile, work, tag):
    """Keep the tie-point files TPLOCATOR wrote for this run (B4 and B2 locators) for other blocks."""
    found = {}
    for root, _, files in os.walk(work):
        for f in files:
            for b in (4, 2):
                if f.endswith(".tpf") and "TiePointsB{}_Vertice".format(b) in f:
                    found[b] = os.path.join(root, f)
    if len(found) < 2:
        return
    key = pass_key(by_tile)
    folder = os.path.join(temp_root(), "tiepoints", "{}_{}".format(*key))
    os.makedirs(folder, exist_ok=True)
    kept = {}
    for b, path in found.items():
        kept[b] = os.path.join(folder, "{}_{}_B{}.tpf".format(tag, os.getpid(), b))
        shutil.copyfile(path, kept[b])
    with _TP_POOL_LOCK:
        _TP_POOL.setdefault(key, []).append(kept)


def scene_epsg(item):
    """EPSG of the scene's bands (the SRID of its tie points), or None if it cannot be identified."""
    if item["id"] not in _EPSG_CACHE:
        def read():
            with rasterio.Env(**REMOTE_ENV), rasterio.open(vsi(band_href(item, 0))) as src:
                epsg = src.crs.to_epsg()
                if epsg is None:                 # GDAL may not identify it (PROJ data of another install)
                    from pyproj import CRS as ProjCRS
                    epsg = ProjCRS.from_wkt(src.crs.to_wkt()).to_epsg(min_confidence=20)
                return epsg
        try:
            _EPSG_CACHE[item["id"]] = with_retries(read, "Reading the CRS of " + item["id"])
        except Exception:
            _EPSG_CACHE[item["id"]] = None
    return _EPSG_CACHE[item["id"]]


def shared_tie_points(by_tile, area, dest):
    """Tie points already located by other blocks of the same pass that fall inside `area` (GeoDataFrame),
    merged into one file per locator. Returns ({4: tpf, 2: tpf}, {4: n, 2: n}) or (None, counts)."""
    import shapely
    with _TP_POOL_LOCK:
        entries = list(_TP_POOL.get(pass_key(by_tile), []))
    counts = {4: 0, 2: 0}
    if not entries:
        return None, counts
    parsed = {4: [], 2: []}
    srids = collections.Counter()
    for b in (4, 2):
        for entry in entries:
            with open(entry[b], encoding="utf-8", errors="replace") as f:
                for line in f.read().splitlines()[1:]:
                    try:
                        values = [float(x) for x in line.split(";")]
                    except ValueError:
                        continue
                    if len(values) == 10 and values[0] == values[5]:
                        parsed[b].append((values, line))
                        srids[int(values[0])] += 1
    if not srids:
        return None, counts
    # the SRID written by TCLT in the tie-point files (the scene's CRS when it can be read, else the most common)
    epsg = scene_epsg(next(iter(by_tile.values())))
    if epsg not in srids:
        epsg = srids.most_common(1)[0][0]
    with _GEO_LOCK:
        poly = unary_union(list(area.to_crs("EPSG:{}".format(epsg)).geometry))
    files = {}
    for b in (4, 2):
        rows = {}
        for values, line in parsed[b]:
            if int(values[0]) == epsg:
                rows.setdefault((values[3], values[4], values[8], values[9]), line)   # blocks overlap: dedupe
        if not rows:
            return None, counts
        xy = np.array([(k[0], k[1]) for k in rows])
        inside = shapely.contains_xy(poly, xy[:, 0], xy[:, 1])
        lines = [line for line, keep in zip(rows.values(), inside) if keep]
        counts[b] = len(lines)
        if len(lines) < MIN_SHARED_TIE_POINTS:
            return None, counts
        hull = shapely.MultiPoint(xy[inside]).convex_hull
        if hull.area < MIN_SHARED_TP_AREA * poly.area:
            return None, counts
        files[b] = os.path.join(dest, "shared_tie_points_B{}.tpf".format(b))
        with open(files[b], "w", encoding="utf-8") as f:
            f.write("\n".join([TPF_HEADER] + lines) + "\n")
    return files, counts


def run_scene(by_tile, scene_id, tag, tclt, work, threads, clip, crop, tp_tiles=None, tp_area=None,
              ladder=None, info=None, tp_files=None):
    """Bands -> TCLT -> products. `clip` (GeoDataFrame) limits what TCLT processes,
    `crop` is the final extent. With `tp_area`, the tie points are searched there (bands of `tp_tiles`)
    instead of inside `clip`. With `tp_files` ({4: tpf, 2: tpf}) the registration uses those tie points
    (located by TCLT in other blocks). Returns {kind: temporary GeoTIFF}."""
    clip_path, crop_path = os.path.join(work, "clip.gpkg"), os.path.join(work, "crop.gpkg")
    with _GEO_LOCK:
        crop.to_file(crop_path, driver="GPKG")
        area = unary_union(list(clip.to_crs(4326).geometry))
    outside = [t for t, it in by_tile.items() if not shape(it["geometry"]).intersects(area)]
    if outside:
        raise PipelineError("Scene(s) do not intersect the area: " + ", ".join(outside))

    elevation = sun_elevation(next(iter(by_tile.values())))
    cos_az = math.cos(math.radians(90.0 - elevation))
    log("Sun elevation: {:.2f} deg".format(elevation))
    # Band preparation reserves its RAM too (before, only TCLT did: a block preparing its bands could
    # meet the TCLT runs of other blocks that had taken the whole budget)
    with RAM_BUDGET.hold(0.5 + pan_pixels(clip) * RAM_BYTES_PER_PAN_PIXEL / 1024 ** 3):
        bands = prepare_bands(by_tile, clip, work, scene_id, cos_az, threads)
    write_clip_in_raster_crs(clip, bands[0], clip_path)
    tp = None
    if tp_area is not None:
        tp_dir = os.path.join(work, "tie_point_area")
        os.makedirs(tp_dir, exist_ok=True)
        log("  Tie-point area: preparing bands {}".format(", ".join(map(str, TP_BANDS))))
        with RAM_BUDGET.hold(0.5 + pan_pixels(tp_area) * RAM_BYTES_PER_PAN_PIXEL / 1024 ** 3):
            tp_bands = prepare_bands(tp_tiles, tp_area, tp_dir, scene_id + "_TP", cos_az, threads, bands=TP_BANDS)
        tp_clip = os.path.join(tp_dir, "tp_clip.gpkg")
        write_clip_in_raster_crs(tp_area, tp_bands[0], tp_clip)
        tp = (tp_bands, tp_clip)

    project = os.path.join(work, "wpm_1m.txt")
    tclt_log = os.path.join(work, "tclt_log.txt")
    ladder = list(ladder or MORAVEC_LADDER)
    if tp_files:
        ladder = ladder[:1]                      # no tie-point search in this run
    rate = TCLT_RAM_BYTES_PER_PAN_PIXEL
    if _RAM_STATS:                               # measured peaks of finished runs (+15%), if higher
        rate = max(rate, 1.15 * max(p / x for p, x in _RAM_STATS if x))
    ram_gb = 1.0 + (pan_pixels(clip) * rate
                    + (pan_pixels(tp_area) * TP_RAM_BYTES_PER_PAN_PIXEL if tp_area is not None else 0)) / 1024 ** 3
    for i, moravec in enumerate(ladder):
        write_tclt_project(project, bands, clip_path, "An_WPM_PCA_RGB321_" + tag, moravec, tp, tp_files)
        reserved = RAM_BUDGET.reserve(ram_gb)
        try:
            log("Running TCLT ({} threads, MORAVEC_MIN_ABS_CORR={})...".format(threads, moravec))
            _TLS.tclt_peak = 0
            code, output = run_tclt(tclt, project, work, tclt_log, threads)
        finally:
            RAM_BUDGET.release(reserved)
        peak = getattr(_TLS, "tclt_peak", 0)
        if not SHOW_TCLT_OUTPUT:
            log_detail("TCLT output (MORAVEC_MIN_ABS_CORR={})".format(moravec), output)
        tie_point_failure = "Unable to locate tie-points" in output
        if code == 0 or not tie_point_failure:
            break
        if i < len(ladder) - 1:
            log("Not enough tie points at {} (normal over water/forest); retrying with {}.".format(moravec, ladder[i + 1]))

    failed = [l for l in output.splitlines() if "Status:FAIL" in l]
    if code != 0 or failed:
        if not SHOW_TCLT_OUTPUT and not tie_point_failure:     # real errors: show the TCLT output
            log(output, to_file=False)
        if tie_point_failure:
            raise TiePointError("Band registration failed: not enough tie points (no recognizable features).")
        if code is not None and code < 0:
            raise PipelineError("TCLT was killed by signal {} (out of memory?) - peak RAM {:.1f} GB, ~{:.0f} GB "
                                "reserved for it.".format(-code, peak / 1024 ** 3, ram_gb))
        raise PipelineError("TCLT failed (exit code {}). The first 'Status:FAIL' line in the TCLT output is the cause."
                            .format(code))
    if info is not None:
        info["moravec"] = moravec
    px = pan_pixels(clip)
    if peak and tp_area is None:
        _RAM_STATS.append((peak, px))
    if SHARE_TIE_POINTS and not tp_files:
        save_tie_points(by_tile, work, tag)
    log("TCLT finished ({:.1f} GB of temporary files, peak RAM {:.1f} GB for {:.0f} M pan pixels = {:.0f} bytes "
        "per pan pixel). Writing images...".format(folder_gb(work), peak / 1024 ** 3, px / 1e6, peak / px if px else 0))
    return build_products(work, crop_path, threads)


def product_name(kind, scene_id):
    ext = ".jp2" if OUTPUT_FORMAT.upper() == "JP2" else ".tif"
    scene_id += name_suffix()                    # e.g. CBERS_4A_WPM_20260705_207_133_L4_BDC_SM_034026
    return scene_id + "_NRGB" + ext if kind == "NRGB" else "{}_RGB_{}_8bit{}".format(scene_id, CONTRAST_STRETCH, ext)


def export_products(products, scene_id, threads):
    share = max(1, threads // max(1, len(products)))
    with ThreadPoolExecutor(max(1, len(products))) as ex:
        futures = [ex.submit(export, tmp, os.path.join(output_dir(), product_name(k, scene_id)), share)
                   for k, tmp in products.items()]
        outputs = [f.result() for f in futures]
    for path in outputs:
        log("Saved: {}".format(path))
    return outputs


def grow_area(by_tile, clip, margin_m):
    """Clip area grown by `margin_m`, plus the same-date scenes (neighbouring tiles) it reaches."""
    day = date_of(next(iter(by_tile.values())))
    with _GEO_LOCK:
        utm = clip.estimate_utm_crs()
        grown = unary_union(list(clip.to_crs(utm).geometry)).buffer(margin_m, join_style=2)
        grown = gpd.GeoSeries([grown], crs=utm).to_crs(4326).iloc[0]
    tiles = same_date_tiles(day, grown, by_tile)
    area = grown.intersection(footprint_of(tiles))
    if area_mode() and clip_to_area():
        area = area.union(unary_union(list(clip.to_crs(4326).geometry)))   # never smaller than before
    with _GEO_LOCK:
        return tiles, gpd.GeoDataFrame({"id": [1]}, geometry=[area], crs=4326)


def pan_pixels(gdf):
    """Pan (2 m) pixels in the bounding box of a GeoDataFrame."""
    with _GEO_LOCK:
        g = gdf.to_crs(gdf.estimate_utm_crs()) if gdf.crs.is_geographic else gdf
        x0, y0, x1, y1 = g.total_bounds
    return (x1 - x0) * (y1 - y0) / PAN_PIXEL_M2


def free_disk_bytes():
    return shutil.disk_usage(temp_root()).free


def split_area(clip, crop, k):
    """Split `crop` into k x k pieces; each piece gets its own clip (piece + ROI_BUFFER_KM, inside `clip`)."""
    if k == 1:
        return [(clip, crop)]
    pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0) * 1000.0
    with _GEO_LOCK:
        utm = crop.estimate_utm_crs() if crop.crs.is_geographic else crop.crs
        crop_g = unary_union(list(crop.to_crs(utm).geometry))
        clip_g = unary_union(list(clip.to_crs(utm).geometry))
        x0, y0, x1, y1 = crop_g.bounds
        dx, dy = (x1 - x0) / k, (y1 - y0) / k
        pieces = []
        for j in range(k):
            for i in range(k):
                cell = box(x0 + i * dx, y1 - (j + 1) * dy, x0 + (i + 1) * dx, y1 - j * dy)
                core = cell.intersection(crop_g)
                if core.area < 1.0:
                    continue
                pieces.append((gpd.GeoDataFrame({"id": [1]}, geometry=[cell.buffer(pad, join_style=2).intersection(clip_g)], crs=utm),
                               gpd.GeoDataFrame({"id": [1]}, geometry=[core], crs=utm)))
    return pieces


def run_expanding(by_tile, scene_id, tag, tclt, work, threads, clip, crop):
    """run_scene; on tie-point failure, retry with the tie points searched in an area grown by EXPAND_KM
    (then 2x, ...), bringing in neighbouring tiles of the same date. Only the tie-point search grows: the
    image is still processed over `clip` and cropped to `crop`, so the temporary disk stays small. If the
    disk is still short, the image is processed in pieces that all use the same tie-point area."""
    done = _TP_FAILED.get(tag, 0)                 # attempts that already failed in an earlier try
    error = TiePointError("Band registration failed: not enough tie points (no recognizable features).")
    if done == 0:
        attempt = os.path.join(work, "try0")
        os.makedirs(attempt, exist_ok=True)
        try:
            return run_scene(by_tile, scene_id, tag, tclt, attempt, threads, clip, crop)
        except TiePointError as exc:
            error = exc
            _TP_FAILED[tag] = 1
            if not KEEP_TEMP:
                shutil.rmtree(attempt, ignore_errors=True)
    else:
        log("No tie points in earlier attempts - continuing from there")
    if not EXPAND_ON_FAIL:
        raise error
    step = float(EXPAND_KM or roi_size_km())
    if SHARE_TIE_POINTS:
        for n in range(1, int(EXPAND_STEPS) + 1):
            with _GEO_LOCK:
                g = clip.to_crs(clip.estimate_utm_crs()) if clip.crs.is_geographic else clip
                grown = gpd.GeoDataFrame({"id": [1]}, geometry=[unary_union(list(g.geometry)).buffer(
                    step * n * 1000.0, join_style=2)], crs=g.crs)
            attempt = os.path.join(work, "shared{}".format(n))
            os.makedirs(attempt, exist_ok=True)
            try:
                files, counts = shared_tie_points(by_tile, grown, attempt)
            except Exception as exc:              # only a shortcut: never fail because of it
                log("  Shared tie points unavailable ({})".format(str(exc)[:120]))
                shutil.rmtree(attempt, ignore_errors=True)
                break
            if files:
                log("No tie points - using the {} (B4) / {} (B2) tie points already located by neighbouring "
                    "block(s) of this pass within {:g} km".format(counts[4], counts[2], step * n))
                return run_scene(by_tile, scene_id, tag, tclt, attempt, threads, clip, crop, tp_files=files)
            shutil.rmtree(attempt, ignore_errors=True)
        if getattr(_TLS, "may_defer", False):
            raise TiePointDeferred("no tie points yet - waiting for the other blocks of the scene")
    for k, margin in enumerate([step * n for n in range(1, int(EXPAND_STEPS) + 1)], start=1):
        if k < done:
            continue
        try:
            tiles, area = grow_area(by_tile, clip, margin * 1000.0)
        except Exception as exc:                              # STAC unavailable: cannot grow
            log("  Could not grow the area ({}).".format(str(exc)[:120]))
            break
        extra = [t for t in tiles if t not in by_tile]
        tp_disk = pan_pixels(area) * TP_DISK_BYTES_PER_PAN_PIXEL
        free = free_disk_bytes() * 0.9
        pieces = None
        for n in (1, 2, 3, 4):
            candidate = split_area(clip, crop, n)
            need = tp_disk + max(pan_pixels(c) for c, _ in candidate) * DISK_BYTES_PER_PAN_PIXEL
            if need <= free:
                pieces = candidate
                break
        if pieces is None:
            error = TiePointError("Band registration failed: not enough tie points, and growing the tie-point area "
                                  "by {:g} km needs ~{:.0f} GB of temporary disk ({:.0f} GB free). Point TEMP_DIR to a "
                                  "larger disk.".format(margin, need / 1024 ** 3, free / 0.9 / 1024 ** 3))
            log("  " + str(error))
            break
        log("No tie points - searching tie points in the area grown by {:g} km{}{}".format(
            margin, " + same-date tile(s) " + ", ".join(extra) if extra else "",
            " (image in {} pieces to fit the disk)".format(len(pieces)) if len(pieces) > 1 else ""))
        attempt = os.path.join(work, "try{}".format(k))
        info, results = {}, []
        try:
            for i, (piece_clip, piece_crop) in enumerate(pieces):
                piece_dir = os.path.join(attempt, "piece{}".format(i))
                os.makedirs(piece_dir, exist_ok=True)
                ladder = MORAVEC_LADDER[MORAVEC_LADDER.index(info["moravec"]):] if "moravec" in info else None
                products = run_scene(by_tile, scene_id, tag, tclt, piece_dir, threads, piece_clip, piece_crop,
                                     tp_tiles=tiles, tp_area=area, ladder=ladder, info=info)
                if len(pieces) == 1:
                    return products
                kept = {}
                for kind, path in products.items():               # keep the piece, free the TCLT files
                    kept[kind] = os.path.join(attempt, "piece{}_{}.tif".format(i, kind))
                    shutil.move(path, kept[kind])
                if not KEEP_TEMP:
                    shutil.rmtree(piece_dir, ignore_errors=True)
                results.append(kept)
                if len(pieces) > 1:
                    log("  Piece {}/{} done".format(i + 1, len(pieces)))
            return {kind: mosaic([r[kind] for r in results], os.path.join(attempt, "pieces_{}.tif".format(kind)), threads)
                    for kind in results[0]}
        except TiePointError as exc:
            error = exc
            _TP_FAILED[tag] = k + 1
            if not KEEP_TEMP:
                shutil.rmtree(attempt, ignore_errors=True)
    raise error


def process_roi(items, tclt, threads):
    """ROI mode: one TCLT run for the ROI of one date (several tiles of the date are mosaicked)."""
    work = new_work_dir()
    try:
        roi, _, _ = load_roi(work, quiet=True)
        by_tile, scene_id, tag = scene_info(items)
        set_log_name(scene_id)
        log("Scene(s): {}".format(", ".join(it["id"] for _, it in sorted(by_tile.items()))))
        with _GEO_LOCK:
            area = unary_union(list(roi.to_crs(4326).geometry))
        covered = area.intersection(footprint_of(by_tile)).area / area.area
        if covered < MIN_COVERAGE:
            # complete the ROI with neighbouring tiles of the same date
            tiles = same_date_tiles(date_of(items[0]), area, by_tile)
            extra = [t for t in tiles if t not in by_tile]
            if extra:
                by_tile = tiles
                covered = area.intersection(footprint_of(by_tile)).area / area.area
                log("ROI crosses the tile edge - added same-date tile(s): {}".format(", ".join(extra)))
        if covered < MIN_COVERAGE:
            raise PipelineError("Only {:.0%} of the ROI is covered by scenes of this date ({:.0%} required) and no "
                                "neighbouring tile of the same date was found. Move the ROI inside the scene "
                                "or set PROCESS_ENTIRE_TILE = True.".format(covered, MIN_COVERAGE))
        products = run_expanding(by_tile, scene_id, tag, tclt, work, threads, roi, roi)
        return export_products(products, scene_id, threads)
    finally:
        drop_work_dir(work)


_AUTO_BLOCK_KM = None


def block_size_km():
    """BLOCK_SIZE_KM, or (None) the size that processes the most area per hour: blocks run in parallel
    as far as CPUs and the free temporary disk allow, and smaller blocks waste more on their margins."""
    global _AUTO_BLOCK_KM
    if BLOCK_SIZE_KM:
        return min(max(float(BLOCK_SIZE_KM), ROI_SIZE_RANGE_KM[0]), ROI_SIZE_RANGE_KM[1])
    if _AUTO_BLOCK_KM is None:
        cpus, ram = detect_cpus(), detect_ram_gb() * 0.9
        free = shutil.disk_usage(temp_root()).free / 1024 ** 3
        pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0)
        best = None
        for km in range(ROI_SIZE_RANGE_KM[0], min(ROI_SIZE_RANGE_KM[1], AUTO_BLOCK_MAX_KM) + 1):
            side = km + 2 * pad
            px = (side * 1000.0) ** 2 / PAN_PIXEL_M2
            disk = px * DISK_BYTES_PER_PAN_PIXEL / 1024 ** 3
            ram_job = 2.0 + px * (RAM_BYTES_PER_PAN_PIXEL + TCLT_RAM_BYTES_PER_PAN_PIXEL) / 1024 ** 3
            jobs = min(max(1, cpus // THREADS_PER_DATE_MIN), int(free // disk), int(ram // ram_job))
            if jobs < 1:
                continue
            rate = jobs * km * km / (side * side)          # useful area processed at the same time
            if best is None or rate > best[0] + 1e-9:
                best = (rate, km, jobs, disk)
        _AUTO_BLOCK_KM = best[1] if best else ROI_SIZE_RANGE_KM[0]
        if best:
            log("Automatic block size: {} km ({} block(s) at a time, ~{:.0f} GB temporary disk each, {:.0f} GB free)"
                .format(best[1], best[2], best[3], free))
    return float(_AUTO_BLOCK_KM)


def trim_cell(cell, core, min_side):
    """Bounding box of `core`, widened to at least `min_side` per axis without leaving `cell`."""
    def widen(a, b, lo, hi):
        if b - a < min_side:
            grow = (min_side - (b - a)) / 2.0
            a, b = max(lo, a - grow), min(hi, b + grow)
            if b - a < min_side:                 # hit one edge of the cell: grow on the other side
                a, b = (a, min(hi, a + min_side)) if a <= lo else (max(lo, b - min_side), b)
        return a, b
    bx0, by0, bx1, by1 = cell.bounds
    cx0, cy0, cx1, cy1 = core.bounds
    x0, x1 = widen(cx0, cx1, bx0, bx1)
    y0, y1 = widen(cy0, cy1, by0, by1)
    return box(x0, y0, x1, y1)


def tile_blocks(item, exclude=None, own=None, patch=None, given=None):
    """Full-tile mode: a grid of BLOCK_SIZE_KM squares over the scene footprint (clipped to the
    ROI_FILE polygon when set). Small slivers at the edges are merged into the neighbouring block,
    so the whole area is covered. Returns (crs, footprint, target, [{"core", "cell"}]):
    core = part kept in the mosaic, cell = square(s) the block is built from."""
    by_tile, _, _ = scene_info([item])
    area = footprint_of(by_tile)
    if clip_to_area():
        area = area.intersection(roi_polygon())
    if area.is_empty:
        return None, None, None, []
    # roi_polygon() takes _GEO_LOCK itself: read it before taking the lock
    tile_poly = roi_polygon() if _MOSAIC.get("active") and MOSAIC_ALIGN and clip_to_area() else None
    with _GEO_LOCK:
        fp = gpd.GeoDataFrame({"id": [1]}, geometry=[footprint_of(by_tile)], crs=4326)
        crs = fp.estimate_utm_crs()
        fp = fp.to_crs(crs).geometry.iloc[0]
        target = gpd.GeoSeries([area], crs=4326).to_crs(crs).iloc[0]
        if tile_poly is not None:
            # mosaic: MOSAIC_EDGE_M beyond the tile, so that a date shifted onto the main one still reaches the
            # tile edge; the final image is cut exactly to the tile
            tile_utm = gpd.GeoSeries([tile_poly], crs=4326).to_crs(crs).iloc[0]
            target = fp.intersection(tile_utm.buffer(MOSAIC_EDGE_M, join_style=2))
        if own is not None and not own.is_empty:            # mosaic: only where the scene really has image data
            target = target.intersection(gpd.GeoSeries([own], crs=4326).to_crs(crs).iloc[0].buffer(2000.0))
        full = target
        if exclude is not None and not exclude.is_empty:    # mosaic: overlap MOSAIC_OVERLAP_M with the scenes before
            covered = gpd.GeoSeries([exclude], crs=4326).to_crs(crs).iloc[0].buffer(-MOSAIC_OVERLAP_M)
            target = target.difference(covered)
        if given is not None and not given.is_empty:        # its clouds replaced by another date: not processed there
            target = target.difference(gpd.GeoSeries([given], crs=4326).to_crs(crs).iloc[0].buffer(-MOSAIC_OVERLAP_M))
        if patch is not None and not patch.is_empty:        # it replaces the clouds of a closer date: processed there
            target = target.union(full.intersection(
                gpd.GeoSeries([patch], crs=4326).to_crs(crs).iloc[0].buffer(MOSAIC_OVERLAP_M)))
        target = target if target.area > 0.5e6 else target.buffer(0).intersection(box(0, 0, 0, 0))
    if target.is_empty:
        return None, None, None, []
    step = block_size_km() * 1000.0
    x0, y0, x1, y1 = target.bounds
    # Same number of blocks as BLOCK_SIZE_KM squares, but all of the same size (e.g. a 105.6 km BDC tile
    # with 30 km: 4 x 26.4 km instead of 3 x 30 + 15.6 km): smaller largest block = less RAM and disk per
    # job (more jobs fit at a time) and no small leftover block paying the full margin and start-up cost.
    nx, ny = max(1, math.ceil(round((x1 - x0) / step, 6))), max(1, math.ceil(round((y1 - y0) / step, 6)))
    dx, dy = (x1 - x0) / nx, (y1 - y0) / ny
    blocks, slivers = [], []
    for j in range(ny):
        for i in range(nx):
            cell = box(x0 + i * dx, y1 - (j + 1) * dy, x0 + (i + 1) * dx, y1 - j * dy)
            core = cell.intersection(target)
            if core.area < 1.0:                              # nothing there
                continue
            # TCLT processes cell + margin: a cell much larger than the part it keeps (edge of the tile or
            # of the scene) is trimmed to that part, keeping >= 10 km per side for the tie-point search
            if core.area < 0.9 * cell.area:
                cell = trim_cell(cell, core, ROI_SIZE_RANGE_KM[0] * 1000.0)
            (slivers if core.area < 0.05 * dx * dy else blocks).append({"core": core, "cell": cell})
    for piece in slivers:                                    # attach each sliver to the block it touches most
        touching = [(piece["core"].buffer(1.0).intersection(b["core"]).area, b) for b in blocks]
        touching = [t for t in touching if t[0] > 0]
        if touching:
            host = max(touching, key=lambda t: t[0])[1]
            host["core"] = host["core"].union(piece["core"])
            host["cell"] = host["cell"].union(piece["cell"])
        else:
            blocks.append(piece)
    return crs, fp, target, blocks


def process_block(item, tclt, threads, crs, fp, block, dest, index, total):
    """Full-tile mode: one block. Products are cropped to the block core and kept in `dest`.
    The block is processed with the selected scene (registration failures grow the area into
    neighbouring tiles of the same date). Edge blocks that still have pixels without data are then
    completed with the same-date neighbouring tiles. A block that cannot be processed is left as a gap."""
    work = new_work_dir()
    try:
        by_tile, scene_id, tag = scene_info([item])
        pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0) * 1000.0
        cell = block["cell"].buffer(pad, join_style=2)
        with _GEO_LOCK:
            clip_gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[cell.intersection(fp)], crs=crs)
            core_gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[block["core"]], crs=crs)
        name = "{}_b{:03d}".format(tag, index)
        products = run_expanding(by_tile, scene_id, name, tclt, work, threads, clip_gdf, core_gdf)
        _TLS.may_defer = False                               # the block has its image: no more waiting
        if not block["core"].within(fp.buffer(-pad)):        # edge block
            products = fill_from_neighbours(item, by_tile, scene_id, name, tclt, work, threads, crs, cell,
                                            core_gdf, products, "Block {}/{}".format(index, total))
        first = next(iter(products.values()))
        stats = _PRODUCT_STATS.pop(first, None) or block_stats(first, block["core"], crs)
        kept = {"_stats": stats}                             # (m2 with image data, m2 of the block core)
        for kind, path in products.items():
            _PRODUCT_STATS.pop(path, None)
            kept[kind] = os.path.join(dest, "block{:03d}_{}.tif".format(index, kind))
            shutil.move(path, kept[kind])
        log("Block {}/{} done".format(index, total))
        return kept
    except TiePointDeferred as exc:
        return {"defer": True, "error": str(exc)}
    except PipelineError as exc:
        log("Block {}/{} failed: {}".format(index, total, exc))
        return {"error": str(exc), "retry": not isinstance(exc, TiePointError)}
    finally:
        drop_work_dir(work)


def fill_from_neighbours(item, by_tile, scene_id, name, tclt, work, threads, crs, cell, core_gdf, products, label):
    """If the block still has pixels without data, reprocess it with the neighbouring tiles of the same
    date (the selected scene keeps priority) and keep that result only if it covers more."""
    core = core_gdf.geometry.iloc[0]
    share, empty = coverage(next(iter(products.values())), core, crs)
    if share >= 0.999:
        return products
    try:
        with _GEO_LOCK:
            cell84 = gpd.GeoSeries([cell], crs=crs).to_crs(4326).iloc[0]
        tiles = same_date_tiles(date_of(item), cell84, by_tile)
    except Exception as exc:                                  # STAC unavailable
        log("{}: neighbour lookup failed ({}); keeping this result.".format(label, str(exc)[:120]))
        return products
    extra = [t for t in tiles if t not in by_tile]
    if not extra:
        log("{}: {:.2f} km2 without data and no same-date neighbour tile.".format(label, empty))
        return products
    selected = {t: tiles[t] for t in extra if tiles[t]["id"] in _SELECTED_IDS}
    if selected:
        with _GEO_LOCK:
            own = gpd.GeoSeries([shape(item["geometry"])], crs=4326).to_crs(crs).iloc[0]
            others = gpd.GeoSeries([footprint_of(selected)], crs=4326).to_crs(crs).iloc[0]
            gap = core.difference(own)
            covered = gap.is_empty or gap.difference(others).area <= 0.01 * gap.area
        if covered:
            log("{}: {:.2f} km2 without data - covered by the selected same-date scene(s) {} (processed on "
                "their own); not repeated here.".format(label, empty, ", ".join(sorted(selected))))
            return products
    log("{}: {:.2f} km2 without data - completing with same-date tile(s) {}".format(label, empty, ", ".join(extra)))
    with _GEO_LOCK:
        union_fp = gpd.GeoSeries([footprint_of(tiles)], crs=4326).to_crs(crs).iloc[0]
        clip = gpd.GeoDataFrame({"id": [1]}, geometry=[cell.intersection(union_fp)], crs=crs)
    alt = os.path.join(work, "with_neighbours")
    os.makedirs(alt, exist_ok=True)
    try:
        filled = run_expanding(tiles, scene_id, name + "n", tclt, alt, threads, clip, core_gdf)
    except PipelineError as exc:
        log("{}: neighbour attempt failed ({}); keeping the selected-scene result.".format(label, exc))
        return products
    share2, empty2 = coverage(next(iter(filled.values())), core, crs)
    if share2 > share:
        log("{}: empty area {:.2f} -> {:.2f} km2".format(label, empty, empty2))
        # Pixels the selected scene already produced are kept exactly as they are; the neighbour run
        # only fills the pixels that were empty.
        return {kind: mosaic([path, products[kind]], os.path.join(alt, "filled_{}.tif".format(kind)), threads)
                if kind in products else path for kind, path in filled.items()}
    log("{}: no improvement; keeping the selected-scene result.".format(label))
    return products


def mosaic(paths, dst, threads):
    """Stream block images into one GeoTIFF (blocks share the same pixel grid; 0 = empty)."""
    srcs = [rasterio.open(p) for p in paths]
    try:
        ref = srcs[0]
        rx, ry = ref.res
        left, top = min(s.bounds.left for s in srcs), max(s.bounds.top for s in srcs)
        right, bottom = max(s.bounds.right for s in srcs), min(s.bounds.bottom for s in srcs)
        profile = dict(driver="GTiff", width=int(round((right - left) / rx)), height=int(round((top - bottom) / ry)),
                       count=ref.count, dtype=ref.dtypes[0], crs=ref.crs, transform=Affine(rx, 0, left, 0, -ry, top),
                       nodata=0, tiled=True, blockxsize=512, blockysize=512, compress="zstd", zstd_level=1,
                       BIGTIFF="YES", num_threads=max(1, threads))
        with rasterio.open(dst, "w+", **profile) as out:
            for s in srcs:
                col, row = (s.transform.c - left) / rx, (top - s.transform.f) / ry
                if abs(col - round(col)) > 0.01 or abs(row - round(row)) > 0.01:
                    log("  Warning: {} is off the common pixel grid by ({:.2f}, {:.2f}) px".format(
                        os.path.basename(s.name), col - round(col), row - round(row)))
                col, row = int(round(col)), int(round(row))
                for r in range(0, s.height, EXPORT_BLOCK_ROWS):
                    n = min(EXPORT_BLOCK_ROWS, s.height - r)
                    data = s.read(window=Window(0, r, s.width, n))
                    target = Window(col, row + r, s.width, n)
                    current = out.read(window=target)
                    take = (data != 0).any(axis=0)
                    current[:, take] = data[:, take]
                    out.write(current, window=target)
    finally:
        for s in srcs:
            s.close()
    return dst


GDAL_TYPE_NAMES = {"uint8": "Byte", "int8": "Int8", "uint16": "UInt16", "int16": "Int16", "uint32": "UInt32",
                   "int32": "Int32", "float32": "Float32", "float64": "Float64"}


def mosaic_vrt(paths, dst, values=None, shifts=None):
    """Same result as mosaic(), as a VRT: no pixel is copied, the final export reads the blocks directly
    (saves writing and re-reading the whole scene image and its temporary disk). Later blocks are drawn
    over earlier ones where they have data (0 = empty).
    shifts: (columns, rows) per path, whole pixels added to its position (alignment of dates; values unchanged).
    values: one per path -> a one-band UInt32 VRT whose pixel is the value of the path it comes from (where its
    band 1 != 0), e.g. the date YYYYMMDD of each mosaic layer."""
    from xml.sax.saxutils import escape
    srcs = [rasterio.open(p) for p in paths]
    try:
        ref = srcs[0]
        rx, ry = ref.res
        ox, oy = ref.transform.c, ref.transform.f
        places = []
        for i, s in enumerate(srcs):
            col, row = (s.transform.c - ox) / rx, (oy - s.transform.f) / ry
            if abs(col - round(col)) > 0.01 or abs(row - round(row)) > 0.01:
                log("  Warning: {} is off the common pixel grid by ({:.2f}, {:.2f}) px".format(
                    os.path.basename(s.name), col - round(col), row - round(row)))
            dc, dr = shifts[i] if shifts else (0, 0)
            places.append([os.path.abspath(s.name), int(round(col)) + int(dc), int(round(row)) + int(dr),
                           s.width, s.height])
        c0 = min(p[1] for p in places)
        r0 = min(p[2] for p in places)
        width = max(p[1] + p[3] for p in places) - c0
        height = max(p[2] + p[4] for p in places) - r0
        for p in places:
            p[1] -= c0
            p[2] -= r0
        left, top = ox + c0 * rx, oy - r0 * ry

        def source(p, band, extra=""):
            return ('<ComplexSource><SourceFilename relativeToVRT="0">{}</SourceFilename><SourceBand>{}</SourceBand>'
                    '<SrcRect xOff="0" yOff="0" xSize="{w}" ySize="{h}"/><DstRect xOff="{c}" yOff="{r}" xSize="{w}" '
                    'ySize="{h}"/><NODATA>0</NODATA>{x}</ComplexSource>'.format(escape(p[0]), band, c=p[1], r=p[2],
                                                                               w=p[3], h=p[4], x=extra))
        bands = []
        if values is not None:
            bands.append('<VRTRasterBand dataType="UInt32" band="1"><NoDataValue>0</NoDataValue>{}</VRTRasterBand>'
                         .format("".join(source(p, 1, "<ScaleOffset>{}</ScaleOffset><ScaleRatio>0</ScaleRatio>"
                                                .format(int(v))) for p, v in zip(places, values))))
        else:
            for b in range(1, ref.count + 1):
                bands.append('<VRTRasterBand dataType="{}" band="{}"><NoDataValue>0</NoDataValue>{}</VRTRasterBand>'
                             .format(GDAL_TYPE_NAMES[ref.dtypes[b - 1]], b, "".join(source(p, b) for p in places)))
        text = ('<VRTDataset rasterXSize="{}" rasterYSize="{}"><SRS>{}</SRS><GeoTransform>{!r}, {!r}, 0, {!r}, 0, {!r}'
                '</GeoTransform>{}</VRTDataset>').format(width, height, escape(ref.crs.to_wkt()), left, rx, top, -ry,
                                                        "".join(bands))
    finally:
        for s in srcs:
            s.close()
    with open(dst, "w", encoding="utf-8") as f:
        f.write(text)
    return dst


def coverage(path, target, target_crs, max_width=None):
    """Share of the target area that has image data in the mosaic (0 = empty). With max_width the image is
    read decimated to that width (for a log line on a whole scene: far faster, ~0.01% precision)."""
    with rasterio.open(path) as src:
        with _GEO_LOCK:
            geom = gpd.GeoSeries([target], crs=target_crs).to_crs(src.crs).iloc[0]
        pixel = abs(src.transform.a * src.transform.e)
        geom = geom.buffer(-2 * abs(src.transform.a))      # ignore the outermost 2 pixels (edge rounding)
        if geom.is_empty:
            return 1.0, 0.0
        if max_width and src.width > max_width:
            w, h = int(max_width), max(1, int(round(src.height * max_width / src.width)))
            transform = src.transform * Affine.scale(src.width / w, src.height / h)
            data = src.read(1, out_shape=(h, w), resampling=Resampling.nearest)
            inside = geometry_mask([mapping(geom)], out_shape=(h, w), invert=True, transform=transform)
            filled = int((inside & (data != 0)).sum()) * abs(transform.a * transform.e) / pixel
            del data, inside
            return min(1.0, filled * pixel / geom.area), max(0.0, geom.area - filled * pixel) / 1e6
        filled = 0
        for r in range(0, src.height, EXPORT_BLOCK_ROWS):
            n = min(EXPORT_BLOCK_ROWS, src.height - r)
            win = Window(0, r, src.width, n)
            inside = geometry_mask([mapping(geom)], out_shape=(n, src.width), invert=True,
                                   transform=window_transform(win, src.transform))
            filled += int((inside & (src.read(1, window=win) != 0)).sum())
    return min(1.0, filled * pixel / geom.area), max(0.0, geom.area - filled * pixel) / 1e6


def block_stats(path, core, core_crs):
    """(m2 with image data, m2) of `core` in a block image (for blocks mosaicked from pieces or neighbours)."""
    with rasterio.open(path) as src:
        with _GEO_LOCK:
            geom = gpd.GeoSeries([core], crs=core_crs).to_crs(src.crs).iloc[0]
        pixel = abs(src.transform.a * src.transform.e)
        filled = total = 0
        for r in range(0, src.height, EXPORT_BLOCK_ROWS):
            n = min(EXPORT_BLOCK_ROWS, src.height - r)
            win = Window(0, r, src.width, n)
            inside = geometry_mask([mapping(geom)], out_shape=(n, src.width), all_touched=True, invert=True,
                                   transform=window_transform(win, src.transform))
            filled += int((inside & (src.read(1, window=win) != 0)).sum())
            total += int(inside.sum())
    return filled * pixel, total * pixel


def finish_tile(item, block_results, dest, threads, target=None, target_crs=None):
    """Mosaic the blocks of one scene and write its final images."""
    _, scene_id, _ = scene_info([item])
    done = [r for r in block_results if "error" not in r]
    failed = len(block_results) - len(done)
    if not done:
        raise PipelineError("All {} blocks failed. First error: {}".format(len(block_results), block_results[0]["error"]))
    if failed:
        log("Warning: {} of {} block(s) failed and are left empty in the mosaic.".format(failed, len(block_results)))
    log("Mosaicking {} block(s)...".format(len(done)))
    products = {}
    for kind in ("NRGB", "RGB"):
        paths = [r[kind] for r in done if kind in r]
        if paths:
            products[kind] = mosaic_vrt(paths, os.path.join(dest, "mosaic_{}.vrt".format(kind)))
    if target is not None and products:
        if all(r.get("_stats") for r in done):   # from the blocks (no re-reading of the whole scene image)
            filled = sum(r["_stats"][0] for r in done)
            share, empty_km2 = min(1.0, filled / target.area), max(0.0, target.area - filled) / 1e6
        else:
            share, empty_km2 = coverage(next(iter(products.values())), target, target_crs, max_width=8192)
        log("Coverage: {:.2%} of the area has image data ({:.2f} km2 empty{})".format(
            share, empty_km2, ", {} block(s) failed".format(failed) if failed else ""))
    return export_products(products, scene_id, threads)


# ------------------------------------------------------------------------- CLI

def require_libs():
    if MISSING_LIBS:
        raise PipelineError("Missing Python libraries: {}. Install with: pip install {}"
                            .format(", ".join(MISSING_LIBS), " ".join(MISSING_LIBS)))


def plan_parallelism(n_jobs, pan_px_per_job, disk_gb_per_job=None):
    """Jobs run at the same time and TCLT/GDAL threads per job, from CPU, RAM and disk."""
    cpus, ram = detect_cpus(), detect_ram_gb()
    ram_per_job = 2.0 + pan_px_per_job * (RAM_BYTES_PER_PAN_PIXEL + TCLT_RAM_BYTES_PER_PAN_PIXEL) / 1024 ** 3
    RAM_BUDGET.reset(ram * 0.9)
    limits = [n_jobs, max(1, cpus // THREADS_PER_DATE_MIN), max(1, int(ram * 0.9 // ram_per_job))]
    if disk_gb_per_job:
        free = shutil.disk_usage(temp_root()).free / 1024 ** 3
        log("Disk: ~{:.0f} GB per block (conservative estimate), {:.0f} GB free in TEMP_DIR".format(disk_gb_per_job, free))
        if free < disk_gb_per_job and not PARALLEL_JOBS:
            raise PipelineError("Not enough disk in TEMP_DIR for one block (~{:.0f} GB estimated, {:.0f} GB free). "
                                "Reduce BLOCK_SIZE_KM, point TEMP_DIR to a larger volume, or set PARALLEL_JOBS = 1 "
                                "to try anyway.".format(disk_gb_per_job, free))
        limits.append(max(1, int(free // disk_gb_per_job)))
    parallel = max(1, min(n_jobs, int(PARALLEL_JOBS))) if PARALLEL_JOBS else max(1, min(limits))
    return parallel, max(1, cpus // parallel), cpus, ram, ram_per_job


def cmd_check():
    ok = True
    log("Python {} ({})".format(platform.python_version(), sys.executable))
    for mod in ("numpy", "requests", "geopandas", "rasterio", "shapely"):
        try:
            log("  OK       {:<10} {}".format(mod, getattr(__import__(mod), "__version__", "")))
        except ImportError:
            ok = False
            log("  MISSING  {}".format(mod))
    if "rasterio" not in MISSING_LIBS:
        with rasterio.Env() as env:
            jp2 = "JP2OpenJPEG" in env.drivers()
        log("  GDAL {} - JP2: {}".format(rasterio.__gdal_version__, "yes" if jp2 else "no (GeoTIFF will be used)"))

    log("TCLT")
    try:
        tclt = get_tclt()
    except PipelineError as exc:
        log("  ERROR: {}".format(exc))
        return False
    log("  home:     {}".format(tclt.home))
    log("  exe:      {}".format(os.path.realpath(tclt.exe)))
    log("  runtime:  {}".format(tclt.runtime or "not found (using host libraries)"))

    targets = [os.path.realpath(tclt.exe)] + sorted({os.path.realpath(f) for f in glob.glob(os.path.join(tclt.home, "lib", "*.so*"))
                                                    if os.path.isfile(f)})

    def deps(target):
        cmd, env = tclt_command(tclt, target, [], list_deps=True)
        try:
            r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return ["{}: {}".format(os.path.basename(target), exc)]
        return [re.sub(r"\s*\(required by .*\)", "", l.strip()) for l in (r.stdout + r.stderr).splitlines() if "not found" in l]

    with ThreadPoolExecutor(8) as ex:
        missing = list(dict.fromkeys(m for found in ex.map(deps, targets) for m in found))
    if missing:
        ok = False
        log("  Missing libraries:")
        for item in missing[:30]:
            log("    " + item)
        if any("GLIBC" in m for m in missing) and not tclt.runtime:
            log("  -> Put {}.tar.xz in {} and run check again.".format(RUNTIME_NAME, os.path.expanduser("~")))
    else:
        log("  libraries: all found ({} files checked)".format(len(targets)))

    cmd, env = tclt_command(tclt, tclt.exe, ["--help"])
    try:
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60, cwd=tclt.home)
        out = r.stdout + r.stderr
        load_error = any(s in out for s in ("error while loading shared libraries", "cannot open shared object",
                                            "failed to map segment", "' not found"))
        version = next((l.strip() for l in out.splitlines() if "Version" in l), "")
        if r.returncode in (0, 1) and not load_error:
            log("  run test: OK {}".format("({})".format(version) if version else ""))
        else:
            ok = False
            log("  run test: FAILED (exit code {})".format(r.returncode))
            for line in out.strip().splitlines()[:10]:
                log("    | " + line)
    except (OSError, subprocess.TimeoutExpired) as exc:
        ok = False
        log("  run test: FAILED ({})".format(exc))

    log("Resources")
    cpus, ram = detect_cpus(), detect_ram_gb()
    log("  CPUs: {} | free RAM: {:.0f} GB | GDAL cache: {} MB".format(cpus, ram, os.environ.get("GDAL_CACHEMAX")))
    log("  up to {} job(s) at a time, {} threads each".format(
        max(1, cpus // THREADS_PER_DATE_MIN), max(1, cpus // max(1, cpus // THREADS_PER_DATE_MIN))))
    try:
        log("  temp dir: {} ({:.0f} GB free)".format(temp_base(), shutil.disk_usage(temp_base()).free / 1024 ** 3))
        log("  output:   {}".format(output_dir()))
    except OSError as exc:
        ok = False
        log("  ERROR: {}".format(exc))
    if "requests" not in MISSING_LIBS:
        try:
            log("  STAC: HTTP {}".format(requests.get(STAC_URL, timeout=30).status_code))
        except requests.RequestException as exc:
            ok = False
            log("  STAC: ERROR {}".format(exc))

    log("Region")
    try:
        log("  {}{}".format(REGION_OPTIONS[roi_mode()], " - " + area_label() if roi_mode() == "tile" else ""))
    except PipelineError as exc:
        ok = False
        log("  ERROR: {}".format(exc))

    log("RESULT: {}".format("ready. Next: python wpm_download.py search" if ok else "fix the items above."))
    return ok


def print_scenes(scenes):
    """Scene table. In area mode, "Area" = share of the area (BDC tile / ROI_FILE) the scene covers and, when
    measured on the images, "Cloud" = share of that part under clouds."""
    has_cover = any(s.get("cover") is not None for s in scenes)
    head = "{:>3}  {:<10}  {:<7}  {:>4}  {:>5}  {:>5}  {}" if has_cover else "{:>3}  {:<10}  {:<7}  {:>4}  {:>5}  {}"
    log(head.format(*(["#", "Date", "Tile", "Days"] + (["Area"] if has_cover else []) + ["Cloud", "ID"])))
    for i, s in enumerate(scenes, start=1):
        cloud = "N/A" if s.get("cloud") is None else "{:.0f}%".format(float(s["cloud"]))
        cols = [i, s["date"], s["tile"] or "?", "{:+d}".format(s["dist"]) if "dist" in s else s["days"]]
        if has_cover:
            cols.append("?" if s.get("cover") is None else "{:.0f}%".format(100 * s["cover"]))
        log(head.format(*(cols + [cloud, s["id"]])))
    if any("dist" in s for s in scenes):
        log("Days = days from the date of interest ({}).".format(mosaic_date().strftime("%Y-%m-%d")))
    if has_cover:
        log("Area = share of the {} covered by the scene{}. Scenes under {:.0%} are not worth it; prefer >= {:.0%} "
            "(one scene, or the scenes of one date together).".format(
                area_name(), " (measured on the image: all 5 bands)" if any(s.get("grid") is not None for s in scenes)
                else "", MIN_SCENE_COVER, RECOMMENDED_COVER))
        if any(s.get("grid") is not None for s in scenes):
            log("Cloud = share of the scene's part of the {} under clouds, thin clouds or shadows ({}, with {:g} m "
                "around them); {}.".format(
                    area_name(), "omnicloudmask" if str(CLOUD_MASK).lower() == "omnicloudmask" else
                    "blue and NIR top-of-atmosphere reflectance > {:g} and {:g}".format(CLOUD_BLUE_TOA, CLOUD_NIR_TOA),
                    CLOUD_BUFFER_M, "clouds of closer dates are replaced by cloud-free images up to {} days from "
                    "the date".format(MOSAIC_CLOUD_DAYS) if MOSAIC_CLOUD_DAYS else "shown for information"))


def save_thumbnails(scenes):
    folder = os.path.join(temp_base(), "thumbnails")
    os.makedirs(folder, exist_ok=True)

    def fetch(args):
        i, s = args
        path = os.path.join(folder, "{:03d}_{}_{}.png".format(i, s["date"], s["tile"]))
        if not s["thumbnail"] or os.path.exists(path):
            return
        try:
            r = requests.get(s["thumbnail"], timeout=15)
            r.raise_for_status()
            with open(path, "wb") as f:
                f.write(r.content)
        except requests.RequestException as exc:
            log("  Thumbnail {} failed: {}".format(i, exc))

    with ThreadPoolExecutor(16) as ex:
        list(ex.map(fetch, enumerate(scenes, start=1)))
    log("Thumbnails: {}".format(folder))


def cmd_search():
    require_libs()
    scenes = search_scenes()
    if not scenes:
        log("No scenes found in the period.")
        return
    print_scenes(scenes)
    if SAVE_THUMBNAILS:
        save_thumbnails(scenes)


def in_jupyter():
    return "ipykernel" in sys.modules


def parse_selection(text, n):
    text = text.strip().lower()
    if text in ("all", "*"):
        return list(range(n))
    chosen = []
    for part in re.split(r"[,;\s]+", text):
        if not part:
            continue
        lo, _, hi = part.partition("-")
        for k in range(int(lo), int(hi or lo) + 1):
            if not 1 <= k <= n:
                raise ValueError("{} is not in the list".format(k))
            if k - 1 not in chosen:
                chosen.append(k - 1)
    return chosen


def pick_per_tile(scenes, which):
    """One scene per tile: the latest or earliest date."""
    best = {}
    for sc in scenes:
        cur = best.get(sc["tile"])
        if cur is None or (sc["date"] > cur["date"] if which == "latest" else sc["date"] < cur["date"]):
            best[sc["tile"]] = sc
    return sorted(best.values(), key=lambda sc: (sc["date"], sc["tile"] or ""))


def resolve_selection(choice, scenes):
    """'all', 'latest', 'earliest' or a list of numbers/ranges typed by the user."""
    key = str(choice).strip().lower()
    if key in ("all", "*"):
        return list(scenes)
    if key in ("latest", "earliest"):
        return pick_per_tile(scenes, key)
    return [scenes[i] for i in parse_selection(key, len(scenes))]


MIN_SCENE_COVER = 0.01                         # a selected scene covering less of the area than this: warning
RECOMMENDED_COVER = 0.50                       # ... and the advice: choose scenes covering at least this


def area_name():
    return "BDC tile {}".format(bdc_tile()) if bdc_tile() else "area"


def date_covers(scenes):
    """Share of the area covered by all the scenes of each date together: {date: (share, [tiles])}."""
    area = roi_polygon()
    out = {}
    for day in sorted({s["date"] for s in scenes}):
        same = [s for s in scenes if s["date"] == day]
        union = unary_union([shape(s["item"]["geometry"]) for s in same])
        out[day] = (union.intersection(area).area / area.area, sorted(s["tile"] for s in same))
    return out


def coverage_warnings(chosen, scenes):
    """Warning lines for selected scenes that barely touch the area (BDC tile or ROI_FILE polygon)."""
    if not chosen or chosen[0].get("cover") is None:
        return []
    small = [sc for sc in chosen if sc["cover"] < MIN_SCENE_COVER]
    if not small:
        return []
    whole = bdc_tile() and not clip_to_area()
    lines = []
    for sc in small:
        lines.append("WARNING: {} covers only {:.1%} of the {}{}.".format(
            sc["id"], sc["cover"], area_name(),
            " - the WHOLE WPM scene would be processed for it (BDC_CLIP_TO_TILE = False)" if whole else ""))
    good = [(day, share, tiles) for day, (share, tiles) in date_covers(scenes).items() if share >= RECOMMENDED_COVER]
    lines.append("  Better: choose scene(s) covering at least {:.0%} of the {}.".format(RECOMMENDED_COVER, area_name()))
    if good:
        lines.append("  Dates whose scenes cover >= {:.0%} of it (all scenes of the date together):".format(RECOMMENDED_COVER))
        for day, share, tiles in sorted(good, key=lambda g: -g[1])[:5]:
            nums = [str(i) for i, s in enumerate(scenes, start=1) if s["date"] == day]
            lines.append("    {}  {:.0%}  tiles {}  (numbers {})".format(day, share, " + ".join(tiles), ",".join(nums)))
    else:
        best = sorted(date_covers(scenes).items(), key=lambda kv: -kv[1][0])[:3]
        lines.append("  No date in the period reaches {:.0%}; best: {}. Widen DATE_START / DATE_END.".format(
            RECOMMENDED_COVER, ", ".join("{} {:.0%}".format(day, v[0]) for day, v in best)))
    if whole:
        lines.append("  Or set BDC_CLIP_TO_TILE = True to process only the part of each scene inside the tile.")
    return lines


MOSAIC_OVERLAP_M = 5000.0                      # each date is processed this far into the dates before it
MOSAIC_EDGE_M = 250.0                          # processed beyond the tile edge (room for the alignment shifts)
MOSAIC_MAX_SHIFT_PX = 200                      # larger measured offsets between dates are not applied (warning)
_MOSAIC = {"active": False}


def mosaic_mode():
    return bool(MOSAIC_DATES) and bool(bdc_tile()) and clip_to_area()


# ---------------------------------------------------------------- mosaic planning: real image area and clouds
# Bands read 1 pixel in 64 (~512 m). Image = all 5 bands have data (they start/end up to ~4 km apart along the
# track). Clouds: omnicloudmask (clouds, thin clouds and shadows) on the red, green and NIR bands at 32 m; without
# it, bright in blue and NIR (top-of-atmosphere reflectance).
ANALYSIS_DECIMATION = 64
ANALYSIS_CELLS = 400                    # analysis grid over the tile (105.6 km / 400 = 264 m cells)
ANALYSIS_MARGIN = 8                     # grid cells beyond the tile
ANALYSIS_ERODE = 2                      # covered = 2 cells (~530 m) inside the measured image area
CLOUD_BLUE_TOA = 0.18                   # forest ~0.09, bright soil/towns < 0.16, thin cloud/haze > 0.18
CLOUD_NIR_TOA = 0.22                    # (water and dark targets are excluded by NIR)
WPM_ESUN = {"1": 1958.0, "4": 1045.0}   # exo-atmospheric irradiance, W/(m2 um), blue and NIR
CLOUD_DECIMATION = 4                    # omnicloudmask input: the 8 m bands at 32 m (the model works at 10-50 m)
CLOUD_CELL_SHARE = 0.10                 # a planning cell is cloudy when this share of it is cloud or shadow
CLOUD_HOLE_KM2 = 25.0                   # clear holes inside a cloud up to this size are cloud (saturated cores)
_ANALYSIS = {}                          # scene id -> analysis (kept for the run)
_OCM = {"models": None, "device": None, "failed": None, "lock": threading.Lock()}


def analysis_grid():
    """(transform, shape, crs, inside mask) of the planning grid (BDC Albers), with a margin beyond the tile."""
    area = roi_polygon()
    with _GEO_LOCK:
        g = gpd.GeoSeries([area], crs=4326).to_crs(BDC_CRS).iloc[0]
    x0, y0, x1, y1 = bdc_tile_bounds() if bdc_tile() else g.bounds
    cell = max(x1 - x0, y1 - y0) / ANALYSIS_CELLS
    # margin >= overlap + 1 km, or scenes would seem to end at the grid edge
    pad = max(ANALYSIS_MARGIN, int(math.ceil((MOSAIC_OVERLAP_M + 1000.0) / cell))) * cell
    x0, y0, x1, y1 = x0 - pad, y0 - pad, x1 + pad, y1 + pad
    w, h = max(1, int(math.ceil((x1 - x0) / cell))), max(1, int(math.ceil((y1 - y0) / cell)))
    transform = Affine(cell, 0, x0, 0, -cell, y1)
    inside = geometry_mask([mapping(g)], out_shape=(h, w), transform=transform, invert=True)
    return transform, (h, w), CRS.from_proj4(BDC_CRS), inside


def _band_on_grid(item, band, grid, xml_text=None):
    """One band, decimated, on the planning grid by its own geotransform: (has data, TOA reflectance or None)."""
    with rasterio.open("/vsicurl/" + item["assets"][band]["href"]) as ds:
        f = ANALYSIS_DECIMATION * (4 if band == "BAND0" else 1)        # the pan band has 4x the pixels
        dn = ds.read(1, out_shape=(max(1, ds.height // f), max(1, ds.width // f)), resampling=Resampling.nearest)
        transform = ds.transform * Affine.scale(ds.width / dn.shape[1], ds.height / dn.shape[0])
        crs = ds.crs
    gt, shape_, gcrs, _ = grid
    if xml_text is None:
        valid = np.zeros(shape_, dtype="uint8")
        reproject((dn > 0).astype("uint8"), valid, src_transform=transform, src_crs=crs, dst_transform=gt,
                  dst_crs=gcrs, src_nodata=0, dst_nodata=0, resampling=Resampling.nearest)
        return valid > 0, None
    b = band[-1]
    elev = float(re.search(r"<elevation>\s*([-\d.]+)\s*</elevation>", xml_text).group(1))
    cal = re.search(r"<absoluteCalibrationCoefficient>(.*?)</absoluteCalibrationCoefficient>", xml_text, re.S).group(1)
    coef = float(re.search(r'name="{}">\s*([-\d.eE+]+)\s*<'.format(b), cal).group(1))
    toa = np.where(dn > 0, math.pi * dn.astype("float32") * coef /
                   (WPM_ESUN[b] * max(0.05, math.sin(math.radians(elev)))), -1.0).astype("float32")
    out = np.full(shape_, -1.0, dtype="float32")
    reproject(toa, out, src_transform=transform, src_crs=crs, dst_transform=gt, dst_crs=gcrs,
              src_nodata=-1.0, dst_nodata=-1.0, resampling=Resampling.nearest)
    return out >= 0, out


def _ocm_models():
    """omnicloudmask models, loaded once; None when not available."""
    with _OCM["lock"]:
        if _OCM["models"] is None and _OCM["failed"] is None:
            try:
                import torch
                from omnicloudmask.cloud_mask import collect_models
                dev = CLOUD_DEVICE if CLOUD_DEVICE != "auto" else ("cuda" if torch.cuda.is_available() else "cpu")
                _OCM["device"] = torch.device(dev)
                _OCM["models"] = collect_models(None, _OCM["device"], torch.float32, "hugging_face")
                log("  Clouds: omnicloudmask on {}{}".format(dev, " (no GPU: ~5 min per scene)" if dev == "cpu" else ""))
            except Exception as exc:
                _OCM["failed"] = str(exc)
                log("  Warning: omnicloudmask not available ({}); clouds measured by brightness instead.".format(exc))
        return _OCM["models"]


CLOUD_CLASSES = {1: "thick cloud", 2: "thin cloud", 3: "cloud shadow"}


def cloud_dir():
    return make_dir(full_path(CLOUD_DIR), "CLOUD_DIR")


def _save_cloud_files(sid, cls, valid, transform, crs):
    """CLOUD_DIR/<scene>_cloud.tif (0 clear, 1 thick cloud, 2 thin cloud, 3 shadow, 255 no image; 32 m) and
    <scene>_cloud.gpkg (one polygon per class)."""
    from rasterio.features import shapes as _shapes
    tif = os.path.join(cloud_dir(), sid + "_cloud.tif")
    tmp = tif + ".part.tif"
    with rasterio.open(tmp, "w", driver="GTiff", width=cls.shape[1], height=cls.shape[0], count=1, dtype="uint8",
                       crs=crs, transform=transform, nodata=255, compress="DEFLATE", tiled=True) as ds:
        ds.write(np.where(valid, cls, 255).astype("uint8"), 1)
    os.replace(tmp, tif)
    m = valid & (cls > 0)
    parts = {}
    for g, v in _shapes(cls.astype("uint8"), mask=m, transform=transform):
        parts.setdefault(int(v), []).append(shape(g))
    if parts:
        gpkg = os.path.join(cloud_dir(), sid + "_cloud.gpkg")
        remove_partial(gpkg)
        with _GEO_LOCK:
            gpd.GeoDataFrame([{"class": k, "name": CLOUD_CLASSES.get(k, str(k)), "geometry": unary_union(v)}
                              for k, v in sorted(parts.items())], geometry="geometry", crs=crs).to_file(
                gpkg, layer="cloud_mask", driver="GPKG")


def _ocm_classes(item):
    """omnicloudmask classes of the scene at 32 m: (classes, valid, transform, crs). Read from CLOUD_DIR when
    already computed (no download, no GPU); otherwise computed and saved there. Clear holes inside a cloud
    (< CLOUD_HOLE_KM2: saturated cores the model can miss) are made thick cloud."""
    from scipy import ndimage
    sid = item["id"]
    tif = os.path.join(cloud_dir(), sid + "_cloud.tif")
    if os.path.isfile(tif):
        with rasterio.open(tif) as ds:
            a = ds.read(1)
            return np.where(a == 255, 0, a), a != 255, ds.transform, ds.crs
    models = _ocm_models()
    if models is None:
        return None
    from omnicloudmask import predict_from_array
    ref, stack = None, []
    for band in ("BAND3", "BAND2", "BAND4"):                     # red, green, NIR
        with rasterio.open("/vsicurl/" + item["assets"][band]["href"]) as ds:
            dn = ds.read(1, out_shape=(max(1, ds.height // CLOUD_DECIMATION), max(1, ds.width // CLOUD_DECIMATION)),
                         resampling=Resampling.nearest).astype("float32")
            t = ds.transform * Affine.scale(ds.width / dn.shape[1], ds.height / dn.shape[0])
            crs = ds.crs
        if ref is None:
            ref = (t, dn.shape, crs)
            stack.append(dn)
            continue
        out = np.zeros(ref[1], "float32")
        reproject(dn, out, src_transform=t, src_crs=crs, dst_transform=ref[0], dst_crs=ref[2], src_nodata=0,
                  dst_nodata=0, resampling=Resampling.nearest)
        stack.append(out)
    arr = np.stack(stack)
    valid = (arr > 0).all(axis=0)
    arr[:, ~valid] = 0
    with _OCM["lock"]:                                          # one scene at a time on the GPU
        check_cancel()
        cls = predict_from_array(arr, inference_device=_OCM["device"], mosaic_device=_OCM["device"],
                                 custom_models=models, batch_size=4)[0].astype("uint8")
    cloud = valid & (cls > 0)
    holes = ndimage.binary_fill_holes(cloud) & ~cloud
    lab, n = ndimage.label(holes)
    if n:
        size = ndimage.sum(holes, lab, range(1, n + 1)) * abs(ref[0].a) ** 2
        cls[np.isin(lab, np.nonzero(size < CLOUD_HOLE_KM2 * 1e6)[0] + 1)] = 1
    _save_cloud_files(sid, cls, valid, ref[0], ref[2])
    return cls, valid, ref[0], ref[2]


def _ocm_cloud_share(item, grid):
    """Share of each planning-grid cell under clouds, thin clouds or shadows (-1 = no image), with
    CLOUD_BUFFER_M around them; None when omnicloudmask is not available."""
    from scipy import ndimage
    got = _ocm_classes(item)
    if got is None:
        return None
    cls, valid, transform, crs = got
    ref = (transform, cls.shape, crs)
    cloud = valid & (cls > 0)
    px = abs(ref[0].a)
    r = int(round(CLOUD_BUFFER_M / px))
    if r > 0:
        cloud = ndimage.binary_dilation(cloud, iterations=r) & valid
    gt, shape_, gcrs, _ = grid
    share = np.full(shape_, -1.0, "float32")
    reproject(np.where(valid, cloud.astype("float32"), -1.0).astype("float32"), share, src_transform=ref[0],
              src_crs=ref[2], dst_transform=gt, dst_crs=gcrs, src_nodata=-1.0, dst_nodata=-1.0,
              resampling=Resampling.average)
    return share


def analyze_scene(item, grid):
    """Scene on the planning grid: 0 = no image, 1 = image (all 5 bands), 2 = cloud. None if unreadable."""
    sid = item["id"]
    if sid in _ANALYSIS:
        return _ANALYSIS[sid]
    last = None
    for attempt in range(3):
        try:
            check_cancel()
            xml1 = requests.get(item["assets"]["BAND1_xml"]["href"], timeout=60).text
            xml4 = requests.get(item["assets"]["BAND4_xml"]["href"], timeout=60).text \
                if "BAND4_xml" in item["assets"] else xml1
            v1, blue = _band_on_grid(item, "BAND1", grid, xml1)
            v4, nir = _band_on_grid(item, "BAND4", grid, xml4)
            valid = v1 & v4
            for band in ("BAND0", "BAND2", "BAND3"):
                if band in item["assets"]:
                    valid &= _band_on_grid(item, band, grid)[0]
            cloud = valid & (blue > CLOUD_BLUE_TOA) & (nir > CLOUD_NIR_TOA)
            if str(CLOUD_MASK).lower() == "omnicloudmask":
                try:
                    share = _ocm_cloud_share(item, grid)
                    if share is not None:
                        cloud = valid & (share >= CLOUD_CELL_SHARE)
                except Cancelled:
                    raise
                except Exception as exc:
                    log("  Warning: omnicloudmask failed on {} ({}); its clouds measured by brightness.".format(sid, exc))
            code = np.where(valid, np.where(cloud, 2, 1), 0).astype("uint8")
            _ANALYSIS[sid] = code                # also beyond the tile edge (margin of the grid)
            return code
        except Cancelled:
            raise
        except Exception as exc:
            last = exc
            time.sleep(2 * (attempt + 1))
    log("  Warning: cannot measure {} ({}); its STAC footprint is used instead.".format(sid, last))
    return None


def data_polygon(sc, grid):
    """Measured image area of a scene (EPSG:4326); its STAC footprint if not measured."""
    if sc.get("grid") is None:
        return shape(sc["item"]["geometry"])
    from rasterio.features import shapes as _shapes
    gt, _, gcrs, _ = grid
    m = (sc["grid"] > 0).astype("uint8")
    polys = [shape(g) for g, v in _shapes(m, mask=m.astype(bool), transform=gt) if v == 1]
    with _GEO_LOCK:
        return gpd.GeoSeries([unary_union(polys)], crs=gcrs).to_crs(4326).iloc[0].buffer(0)


def cloud_patch(sc, grid, given=False):
    """Where the scene replaces the clouds of a closer date (given = True: where its own clouds are replaced by
    another date), as an EPSG:4326 polygon, or None."""
    assign, base, idx = _MOSAIC.get("assign"), _MOSAIC.get("base"), _MOSAIC.get("index", {})
    if assign is None or sc.get("grid") is None or sc["date"] not in idx:
        return None
    from rasterio.features import shapes as _shapes
    from scipy import ndimage
    gt, _, gcrs, _ = grid
    k = idx[sc["date"]]
    own = ndimage.binary_erosion(sc["grid"] > 0, np.ones((3, 3), bool), iterations=ANALYSIS_ERODE)
    m = (((base == k) & (assign != k) & (assign > 0)) if given else ((assign == k) & (base != k))) & own
    m = m.astype("uint8")
    if not m.any():
        return None
    polys = [shape(g) for g, v in _shapes(m, mask=m.astype(bool), transform=gt) if v == 1]
    with _GEO_LOCK:
        return gpd.GeoSeries([unary_union(polys)], crs=gcrs).to_crs(4326).iloc[0].buffer(0)


def plan_mosaic(scenes):
    """Scenes of the mosaic by priority: the dates closest to the date of interest first, each kept only where the
    closer ones have no image. Where the closest image is cloudy, the closest cloud-free one within
    MOSAIC_CLOUD_DAYS replaces it (pieces >= MOSAIC_MIN_PATCH_KM2). Measured from the closest date outwards,
    until the tile is covered (and, within MOSAIC_CLOUD_DAYS, cloud-free). Returns (scenes, info)."""
    from rasterio.features import rasterize
    from scipy import ndimage
    target = mosaic_date()
    day = lambda d: datetime.strptime(d, "%Y-%m-%d")
    for sc in scenes:
        sc["dist"] = (day(sc["date"]) - target).days
        sc["fp_cover"] = sc.get("cover")
    by = {}
    for sc in scenes:
        if (sc.get("cover") or 0) > 0.0005:      # STAC footprint touches the tile
            by.setdefault(sc["date"], []).append(sc)
    dates = sorted(by, key=lambda d: (abs((day(d) - target).days), day(d) > target, d))
    grid = analysis_grid()
    gt, shape_, gcrs, inside = grid
    _MOSAIC["grid"] = grid
    n = max(1, int(inside.sum()))
    structure = np.ones((3, 3), bool)
    V, C = {}, {}
    covered = np.zeros(shape_, bool)
    clear = np.zeros(shape_, bool)                # covered cloud-free by a date within MOSAIC_CLOUD_DAYS
    cloud_days = max(0, int(MOSAIC_CLOUD_DAYS or 0))
    dist = lambda d: abs((day(d) - target).days)
    measured = []
    t0 = time.time()
    log("Measuring the scenes from the closest date to {} outwards, until the tile is covered...".format(
        target.strftime("%Y-%m-%d")))
    i = 0
    while i < len(dates) and ((inside & ~covered).any() or
                              (cloud_days and dist(dates[i]) <= cloud_days and (inside & ~clear).any())):
        batch = []                               # next dates, >= 12 scenes, measured in parallel
        while i < len(dates) and (not batch or sum(len(by[d]) for d in batch) < 12):
            batch.append(dates[i])
            i += 1
        todo = [sc for d in batch for sc in by[d]]
        with ThreadPoolExecutor(min(12, len(todo))) as ex:
            grids = list(ex.map(lambda sc: analyze_scene(sc["item"], grid), todo))
        for sc, g in zip(todo, grids):
            if g is None:                        # unreadable: STAC footprint, clouds unknown
                with _GEO_LOCK:
                    fp = gpd.GeoSeries([shape(sc["item"]["geometry"])], crs=4326).to_crs(gcrs).iloc[0]
                g = rasterize([mapping(fp)], out_shape=shape_, transform=gt, fill=0, default_value=1, dtype="uint8")
            else:
                sc["grid"] = g
                sc["cloud"] = 100.0 * float(((g == 2) & inside).sum()) / max(1, int(((g > 0) & inside).sum()))
            sc["cover"] = float(((g > 0) & inside).sum()) / n
            sc["measured"] = True
        for d in batch:                          # in order of distance
            v = np.zeros(shape_, bool)
            c = np.zeros(shape_, bool)
            for sc in by[d]:
                g = sc.get("grid")
                if g is None:
                    with _GEO_LOCK:
                        fp = gpd.GeoSeries([shape(sc["item"]["geometry"])], crs=4326).to_crs(gcrs).iloc[0]
                    g = rasterize([mapping(fp)], out_shape=shape_, transform=gt, fill=0, default_value=1,
                                  dtype="uint8")
                v |= g > 0
                c |= g == 2
            V[d] = ndimage.binary_erosion(v, structure, iterations=ANALYSIS_ERODE) & inside
            C[d] = c & V[d]
            measured.append(d)
            covered |= V[d]
            if dist(d) <= cloud_days:
                clear |= V[d] & ~C[d]
    log("  {} scene(s) of {} date(s) measured in {:.0f} s".format(sum(len(by[d]) for d in measured), len(measured),
                                                                 time.time() - t0))
    idx = {d: k + 1 for k, d in enumerate(measured)}           # in order of distance
    base = np.zeros(shape_, np.int32)                          # closest date with image
    for d in measured:
        base[(base == 0) & V[d]] = idx[d]
    assign = base.copy()
    if cloud_days:
        pick = np.zeros(shape_, np.int32)                      # closest cloud-free date within MOSAIC_CLOUD_DAYS
        for d in measured:
            if dist(d) <= cloud_days:
                pick[(pick == 0) & V[d] & ~C[d]] = idx[d]
        swap = (pick > 0) & (pick != base)                     # = the closest image is cloudy there
        min_cells = MOSAIC_MIN_PATCH_KM2 * 1e6 / (gt.a * gt.a)
        for k in np.unique(pick[swap]):
            lab, m = ndimage.label(swap & (pick == k), structure)
            if m:
                size = ndimage.sum(np.ones(shape_), lab, range(1, m + 1))
                swap &= ~np.isin(lab, np.nonzero(size < min_cells)[0] + 1)
        assign[swap] = pick[swap]
    used, contrib = [], {}
    for d in measured:
        part = assign == idx[d]
        if part.any():
            used.append(d)
            contrib[d] = (float(part.sum()) / n, 100.0 * float((part & C[d]).sum()) / max(1, int(part.sum())))
    cloud_base = sum(float(((base == idx[d]) & C[d]).sum()) for d in measured) / n
    taken = assign > 0
    _MOSAIC.update(assign=assign, base=base, index=idx,
                   scenes={d: sorted(sc["id"] for sc in by[d] if (sc.get("cover") or 0) > 0.0005) for d in measured})
    for sc in scenes:
        sc.setdefault("measured", False)
    if not used:
        return [], {"cover": 0.0, "dates": [], "contrib": {}, "cloud_pct": 0.0, "far": 0}
    ordered = []
    for d in used:
        for sc in sorted(by[d], key=lambda x: -x["cover"]):
            if sc["cover"] > 0.0005:
                ordered.append(sc)
    grid_date = max(used, key=lambda d: contrib[d][0])           # pixel grid of the mosaic
    _MOSAIC["grid_scene"] = max(by[grid_date], key=lambda x: x["cover"])["id"]
    cover = float(taken.sum()) / n
    info = {"cover": cover, "dates": used, "contrib": contrib, "target": target.strftime("%Y-%m-%d"),
            "far": max(abs((day(d) - target).days) for d in used), "grid_date": grid_date,
            "cloud_pct": sum(contrib[d][0] * contrib[d][1] for d in used) / max(1e-9, cover),
            "cloud_base_pct": 100.0 * cloud_base / max(1e-9, cover),
            "replaced": float((assign != base).sum()) / n}
    _MOSAIC["plan"] = info
    return ordered, info


def write_plan_map(path):
    """<tile>_PLAN_DATES.gpkg: the planned part of each date (planning grid, ~264 m), before processing."""
    from rasterio.features import shapes as _shapes
    assign, idx, grid = _MOSAIC["assign"], _MOSAIC["index"], _MOSAIC["grid"]
    contrib = (_MOSAIC.get("plan") or {}).get("contrib", {})
    date_of = {k: d for d, k in idx.items()}
    parts = {}
    for g, v in _shapes(assign.astype(np.int32), mask=assign > 0, transform=grid[0]):
        parts.setdefault(date_of[int(v)], []).append(shape(g))
    recs = [{"date": d, "days": (datetime.strptime(d, "%Y-%m-%d") - mosaic_date()).days,
             "scenes": ", ".join(_MOSAIC["scenes"].get(d, [])), "share_pct": round(100.0 * contrib[d][0], 3),
             "cloud_pct": round(contrib[d][1], 1), "geometry": unary_union(geoms)}
            for d, geoms in sorted(parts.items(), key=lambda kv: idx[kv[0]])]
    remove_partial(path)
    with _GEO_LOCK:
        gdf = gpd.GeoDataFrame(recs, geometry="geometry", crs=grid[2])
        gdf["area_km2"] = (gdf.geometry.area / 1e6).round(3)
        gdf.to_file(path, layer="plan", driver="GPKG")
    return path


def cmd_clouds():
    """Clouds and plan only (no TCLT): the cloud masks of the scenes go to CLOUD_DIR (reused by `process`) with
    the planned dates of the tile (<tile>_PLAN_DATES.gpkg)."""
    require_libs()
    scenes = search_scenes()
    if not scenes:
        raise PipelineError("No scenes found in the period (see the closest dates above).")
    select_scenes(scenes)
    log("Saved: {}".format(write_plan_map(os.path.join(cloud_dir(), "{}_PLAN_DATES.gpkg".format(bdc_tile())))))


def mosaic_name(ordered=None, dates=None):
    """Image and log name: the date of the image closest to the date of interest (all dates go to the log)."""
    if dates is None:
        dates = (_MOSAIC.get("plan") or {}).get("dates") or sorted({s["date"] for s in (ordered or [])}) \
            or [mosaic_date().strftime("%Y-%m-%d")]
    return "CBERS_4A_WPM_{}_MOSAIC_L4".format(dates[0].replace("-", ""))


def rename_log(key, name):
    """Rename the log of `key`."""
    if not _LOG["active"]:
        return
    with _LOG_LOCK:
        try:
            if key in _LOG["files"]:
                old = _log_path(key)
                _LOG["files"].pop(key).close()
                _LOG["names"][key] = name
                os.replace(old, _log_path(key))
                _LOG["files"][key] = open(_log_path(key), "a", encoding="utf-8")
            else:
                _LOG["names"][key] = name
        except OSError:
            pass


# ---------------------------------------------------------------- mosaic: alignment of the dates, exact cut
ALIGN_WINDOW = 512                      # px (1 m): windows compared in the overlap of two dates
ALIGN_MIN_AGREE = 6                     # windows that must agree (within 1 px) for a shift to be applied


def _gradient(a):
    """Gradient magnitude (robust to the radiometric differences between dates)."""
    gx = np.zeros_like(a)
    gy = np.zeros_like(a)
    gx[:, 1:-1] = a[:, 2:] - a[:, :-2]
    gy[1:-1, :] = a[2:, :] - a[:-2, :]
    return np.hypot(gx, gy)


_HANN = {}


def phase_shift(ref, cand):
    """(rows, cols, quality): whole-pixel move of `cand` onto `ref` (phase correlation of the gradients)."""
    n = ref.shape[0]
    if n not in _HANN:
        h = np.hanning(n).astype("float32")
        _HANN[n] = np.outer(h, h)
    a = _gradient(ref) * _HANN[n]
    b = _gradient(cand) * _HANN[n]
    spec = np.fft.rfft2(a) * np.conj(np.fft.rfft2(b))
    spec /= np.abs(spec) + 1e-9
    corr = np.fft.irfft2(spec, s=a.shape)
    r, c = np.unravel_index(int(np.argmax(corr)), corr.shape)
    peak = corr[r, c]
    masked = corr.copy()
    for dr in range(-3, 4):
        masked[(r + dr) % n, [(c + dc) % n for dc in range(-3, 4)]] = -np.inf
    second = float(masked.max())
    dr = r - n if r > n // 2 else r
    dc = c - n if c > n // 2 else c
    return int(dr), int(dc), float(peak / second) if second > 0 else 99.0


def _processed_mask(key, tiles, grid):
    """Planning-grid cells where the scene of `key` was processed: (image, cloud-free image)."""
    from rasterio.features import rasterize
    gt, shape_, gcrs, _ = grid
    tile = tiles[key]
    code = _ANALYSIS.get(tile["item"]["id"])
    with _GEO_LOCK:
        target = gpd.GeoSeries([tile["target"]], crs=tile["crs"]).to_crs(gcrs).iloc[0]
    done = rasterize([mapping(target)], out_shape=shape_, transform=gt, fill=0, default_value=1, dtype="uint8") > 0
    if code is None:
        return done, done
    return done & (code > 0), done & (code == 1)


ALIGN_POINTS = 120                      # windows measured per scene in its overlap with the scenes before it
ALIGN_TAPER_M = 8000.0                  # correction fades to 0 this far from the measured overlap


def measure_offsets(ref_vrt, cand_path, ref_clear, cand_clear, grid):
    """Offsets of the candidate onto the reference in up to ALIGN_POINTS windows of their cloud-free overlap:
    (array of x, y, cols, rows in the planning-grid CRS, windows tried)."""
    from scipy import ndimage
    gt, shape_, gcrs, _ = grid
    ok = ndimage.binary_erosion(ref_clear, iterations=2) & ndimage.binary_erosion(cand_clear, iterations=2)
    rows, cols = np.nonzero(ok)
    if len(rows) == 0:
        return np.zeros((0, 4)), 0
    stride = max(1, int(math.sqrt(len(rows) / (ALIGN_POINTS * 2.0))))       # spread over the whole overlap
    keep = (rows % stride == 0) & (cols % stride == 0)
    rows, cols = rows[keep], cols[keep]
    order = np.random.default_rng(0).permutation(len(rows))
    xs, ys = gt * (cols[order] + 0.5, rows[order] + 0.5)
    half = ALIGN_WINDOW // 2
    out, tried = [], 0
    with rasterio.open(ref_vrt) as rds, rasterio.open(cand_path) as cds:
        with _GEO_LOCK:
            pts = gpd.GeoSeries(gpd.points_from_xy(xs, ys), crs=gcrs).to_crs(rds.crs)
        for (gx, gy), p in zip(zip(xs, ys), pts):
            if tried >= ALIGN_POINTS:
                break
            rc, rr = ~rds.transform * (p.x, p.y)
            cc, cr = ~cds.transform * (p.x, p.y)
            rw = Window(int(rc) - half, int(rr) - half, ALIGN_WINDOW, ALIGN_WINDOW)
            cw = Window(int(cc) - half, int(cr) - half, ALIGN_WINDOW, ALIGN_WINDOW)
            if min(rw.col_off, rw.row_off, cw.col_off, cw.row_off) < 0 or \
                    rw.col_off + ALIGN_WINDOW > rds.width or rw.row_off + ALIGN_WINDOW > rds.height or \
                    cw.col_off + ALIGN_WINDOW > cds.width or cw.row_off + ALIGN_WINDOW > cds.height:
                continue
            a = rds.read(window=rw).astype("float32")
            b = cds.read(window=cw).astype("float32")
            if (a == 0).all(axis=0).mean() > 0.002 or (b == 0).all(axis=0).mean() > 0.002:
                continue                         # not fully inside both images
            top = 0.9 * max(float(a.max()), float(b.max()))
            if (a.min(axis=0) >= top).mean() > 0.05 or (b.min(axis=0) >= top).mean() > 0.05:
                continue                         # saturated (cloud) patches
            la, lb = a.mean(axis=0), b.mean(axis=0)
            if la.std() < 1.0 or lb.std() < 1.0:
                continue                         # no texture
            tried += 1
            dr, dc, q = phase_shift(la, lb)
            if q >= 2.0:
                out.append((gx, gy, dc, dr))
    return np.array(out, dtype="float64").reshape(-1, 4), tried


def offset_field(meas, grid):
    """Smooth offset field (cols, rows per planning-grid cell): points > 2 px off the plane of their neighbours
    (3 km) are dropped; the rest are interpolated (thin-plate spline with a linear term), clamped to the measured
    range and faded out beyond ALIGN_TAPER_M. Returns (DX, DY, inliers); DX = None if too few points."""
    from scipy import ndimage
    from scipy.interpolate import RBFInterpolator
    gt, shape_, _, _ = grid
    cell = abs(gt.a)
    if len(meas) < ALIGN_MIN_AGREE:
        return None, None, meas
    xy = meas[:, :2] / 1000.0                     # km
    d = meas[:, 2:]
    keep = np.ones(len(meas), bool)
    for _ in range(2):
        for i in range(len(meas)):
            near = (np.hypot(*(xy - xy[i]).T) <= 3.0) & keep
            near[i] = False
            if near.sum() >= 4:
                A = np.c_[np.ones(near.sum()), xy[near] - xy[i]]
                coef, *_ = np.linalg.lstsq(A, d[near], rcond=None)
                keep[i] = np.abs(d[i] - coef[0]).max() <= 2.0
    good = meas[keep]
    if len(good) < ALIGN_MIN_AGREE:
        return None, None, good
    rbf = RBFInterpolator(good[:, :2] / 1000.0, good[:, 2:], kernel="thin_plate_spline", degree=1,
                          smoothing=float(len(good)) * 0.05)
    cols, rows = ~gt * (good[:, 0], good[:, 1])
    seed = np.zeros(shape_, bool)
    seed[np.clip(rows.astype(int), 0, shape_[0] - 1), np.clip(cols.astype(int), 0, shape_[1] - 1)] = True
    dist = ndimage.distance_transform_edt(~seed) * cell
    near = dist <= 3 * ALIGN_TAPER_M
    rr, cc = np.nonzero(near)
    X, Y = gt * (cc + 0.5, rr + 0.5)
    vals = rbf(np.c_[X, Y] / 1000.0)
    lo, hi = good[:, 2:].min(axis=0), good[:, 2:].max(axis=0)
    vals = np.clip(vals, lo, hi)
    DX = np.zeros(shape_)
    DY = np.zeros(shape_)
    fade = np.exp(-(dist[near] / ALIGN_TAPER_M) ** 2)
    DX[near] = vals[:, 0] * fade
    DY[near] = vals[:, 1] * fade
    return DX, DY, good


def apply_offsets(src_path, DX, DY, grid, dst_path, threads):
    """Copy of the layer with every pixel moved by the offset field (whole pixels: values unchanged)."""
    from scipy import ndimage
    gt, shape_, gcrs, _ = grid
    with rasterio.open(src_path) as src:
        W, H, T = src.width, src.height, src.transform
        step = 256                                    # offset lattice (px), interpolated per pixel
        lc = np.arange(0, W + step, step, dtype="float64")
        lr = np.arange(0, H + step, step, dtype="float64")
        LC, LR = np.meshgrid(lc, lr)
        X, Y = T * (LC.ravel(), LR.ravel())
        with _GEO_LOCK:
            P = gpd.GeoSeries(gpd.points_from_xy(X, Y), crs=src.crs).to_crs(gcrs)
        gc, gr = ~gt * (np.array(P.x), np.array(P.y))
        coords = np.vstack([gr - 0.5, gc - 0.5])
        LDX = ndimage.map_coordinates(DX, coords, order=1, mode="nearest").reshape(LC.shape)
        LDY = ndimage.map_coordinates(DY, coords, order=1, mode="nearest").reshape(LC.shape)
        margin = int(math.ceil(max(np.abs(LDX).max(), np.abs(LDY).max()))) + 2
        profile = dict(driver="GTiff", width=W, height=H, count=src.count, dtype=src.dtypes[0], crs=src.crs,
                       transform=T, nodata=0, tiled=True, blockxsize=512, blockysize=512, compress="ZSTD",
                       zstd_level=1, bigtiff="YES", num_threads=str(max(1, threads)))
        lock = threading.Lock()
        local = threading.local()
        rows_per = 256
        with rasterio.open(dst_path, "w", **profile) as dst:
            def part(r0):
                if not hasattr(local, "src"):
                    local.src = rasterio.open(src_path)
                n = min(rows_per, H - r0)
                a0, a1 = max(0, r0 - margin), min(H, r0 + n + margin)
                block = local.src.read(window=Window(0, a0, W, a1 - a0))
                fr = np.arange(r0, r0 + n, dtype="float64") / step
                i0 = np.floor(fr).astype(int)
                wr = (fr - i0).astype("float32")[:, None]
                fc = np.arange(W, dtype="float64") / step
                j0 = np.floor(fc).astype(int)
                wc = (fc - j0).astype("float32")[None, :]
                fields = []
                for L in (LDX, LDY):
                    Lf = L.astype("float32")
                    lrow = Lf[i0] * (1 - wr) + Lf[i0 + 1] * wr                  # n x lattice columns
                    fields.append(lrow[:, j0] * (1 - wc) + lrow[:, j0 + 1] * wc)  # n x W
                dx, dy = fields
                sr = np.rint(np.arange(r0, r0 + n, dtype="float32")[:, None] - dy).astype(np.int32)
                sc = np.rint(np.arange(W, dtype="float32")[None, :] - dx).astype(np.int32)
                del fields, dx, dy
                ok = (sr >= a0) & (sr < a1) & (sc >= 0) & (sc < W)
                out = np.zeros((block.shape[0], n, W), dtype=block.dtype)
                out[:, ok] = block[:, sr[ok] - a0, sc[ok]]
                with lock:
                    dst.write(out, window=Window(0, r0, W, n))
            starts = list(range(0, H, rows_per))
            with ThreadPoolExecutor(max(1, min(6, threads))) as ex:
                for i in range(0, len(starts), 12):
                    list(ex.map(part, starts[i:i + 12]))
    return dst_path, float(max(np.abs(LDX).max(), np.abs(LDY).max()))


DATE_MAP_STEP = 16                      # date map sampled every 16 px (16 m) for the _DATES.gpkg


def cut_to_tile(products, date_vrt, dest, threads, patches=()):
    """Final images cut exactly to the tile (GeoTIFFs in `dest`) and, in the same pass, every pixel of the tile
    checked: empty areas and share of each date. patches: cloud replacements drawn over the mosaic, each only
    inside its polygon ({"geom", "paths": {kind: file}, "value"}, the closest date last).
    Returns ({kind: tif}, report)."""
    from scipy import ndimage
    from shapely.geometry import Point
    tile_poly = roi_polygon()
    kinds = list(products)
    srcs = {k: rasterio.open(p) for k, p in products.items()}
    dsrc = rasterio.open(date_vrt)
    try:
        ref = srcs[kinds[0]]
        t = ref.transform
        with _GEO_LOCK:
            geom = gpd.GeoSeries([tile_poly], crs=4326).to_crs(ref.crs).iloc[0]
        inner = geom.buffer(-2 * abs(t.a))          # check: outermost 2 pixels ignored (edge rounding)
        minx, miny, maxx, maxy = geom.bounds
        c0, c1 = int(math.floor((minx - t.c) / t.a)), int(math.ceil((maxx - t.c) / t.a))
        r0, r1 = int(math.floor((maxy - t.f) / t.e)), int(math.ceil((miny - t.f) / t.e))
        W, H = c1 - c0, r1 - r0
        out_t = Affine(t.a, 0, t.c + c0 * t.a, 0, t.e, t.f + r0 * t.e)
        outs = {}
        for k in kinds:
            s = srcs[k]
            path = os.path.join(dest, "cut_{}.tif".format(k))
            outs[k] = rasterio.open(path, "w", driver="GTiff", width=W, height=H, count=s.count, dtype=s.dtypes[0],
                                    crs=s.crs, transform=out_t, nodata=0, tiled=True, blockxsize=512, blockysize=512,
                                    compress="ZSTD", zstd_level=1, bigtiff="YES", num_threads=str(max(1, threads)))
        rows = 512
        coarse = 64
        holes = np.zeros((H // coarse + 1, W // coarse + 1), bool)
        step = DATE_MAP_STEP
        datemap = np.zeros(((H + step - 1) // step, (W + step - 1) // step), np.uint32)
        counts = collections.Counter()
        inner_px = [0]
        lock = threading.Lock()
        local = threading.local()

        def window_of(ds, r, n):
            """Read rows r..r+n of the output grid from `ds` (zeros outside it)."""
            gc0 = int(round((out_t.c - ds.transform.c) / ds.transform.a))
            gr0 = int(round((out_t.f - ds.transform.f) / ds.transform.e)) + r
            out = np.zeros((ds.count, n, W), dtype=ds.dtypes[0])
            a0, a1 = max(0, gc0), min(ds.width, gc0 + W)
            b0, b1 = max(0, gr0), min(ds.height, gr0 + n)
            if a1 > a0 and b1 > b0:
                out[:, b0 - gr0:b1 - gr0, a0 - gc0:a1 - gc0] = ds.read(window=Window(a0, b0, a1 - a0, b1 - b0))
            return out

        def part(r):
            if not hasattr(local, "srcs"):
                local.srcs = {k: rasterio.open(p) for k, p in products.items()}
                local.dsrc = rasterio.open(date_vrt)
                local.patch = {}
            n = min(rows, H - r)
            wt = window_transform(Window(0, r, W, n), out_t)
            inside = geometry_mask([mapping(geom)], out_shape=(n, W), transform=wt, invert=True)
            core = geometry_mask([mapping(inner)], out_shape=(n, W), transform=wt, invert=True)
            data = {k: window_of(local.srcs[k], r, n) for k in kinds}
            dates = window_of(local.dsrc, r, n)[0]
            band = box(out_t.c, out_t.f + (r + n) * out_t.e, out_t.c + W * out_t.a, out_t.f + r * out_t.e)
            for j, pt in enumerate(patches):
                if not band.intersects(pt["geom"]):
                    continue
                pm = geometry_mask([mapping(pt["geom"])], out_shape=(n, W), transform=wt, invert=True)
                if not pm.any():
                    continue
                if j not in local.patch:
                    local.patch[j] = {k: rasterio.open(pt["paths"][k]) for k in kinds}
                pdata = {k: window_of(local.patch[j][k], r, n) for k in kinds}
                m = pm & (pdata[kinds[0]] != 0).any(axis=0)
                for k in kinds:
                    data[k][:, m] = pdata[k][:, m]
                dates[m] = pt["value"]
            for k in kinds:
                data[k][:, ~inside] = 0
            dates[~inside] = 0
            vals, cnt = np.unique(dates[core], return_counts=True)
            empty = core & (data[kinds[0]] == 0).all(axis=0)
            with lock:
                inner_px[0] += int(core.sum())
                counts.update(dict(zip(vals.tolist(), cnt.tolist())))
                if empty.any():
                    zr, zc = np.nonzero(empty)
                    holes[(zr + r) // coarse, zc // coarse] = True
                sub = dates[::step, ::step]
                datemap[r // step:r // step + sub.shape[0]] = sub
                for k in kinds:
                    outs[k].write(data[k], window=Window(0, r, W, n))

        starts = list(range(0, H, rows))
        with ThreadPoolExecutor(max(1, min(6, threads))) as ex:
            for i in range(0, len(starts), 12):           # bounded memory
                list(ex.map(part, starts[i:i + 12]))
        for k in kinds:
            outs[k].close()
        total = max(1, inner_px[0])
        empty_px = counts.pop(0, 0)
        spots = []
        lab, nlab = ndimage.label(holes, structure=np.ones((3, 3)))
        for sl in ndimage.find_objects(lab)[:20]:
            rr, cc = (sl[0].start + sl[0].stop) / 2.0 * coarse, (sl[1].start + sl[1].stop) / 2.0 * coarse
            x, y = out_t * (cc, rr)
            with _GEO_LOCK:
                pt = gpd.GeoSeries([Point(x, y)], crs=ref.crs).to_crs(4326).iloc[0]
            spots.append((pt.x, pt.y))
        report = {"cover": 1.0 - empty_px / total, "empty_km2": empty_px * abs(t.a * t.e) / 1e6, "holes": nlab,
                  "spots": spots, "counts": dict(counts), "total": total, "datemap": datemap,
                  "datemap_transform": out_t * Affine.scale(step), "crs": ref.crs}
        return {k: os.path.join(dest, "cut_{}.tif".format(k)) for k in kinds}, report
    finally:
        for s in srcs.values():
            s.close()
        dsrc.close()


def write_date_map(rep, tiles, keys, path):
    """_DATES.gpkg: one polygon per date of the mosaic (from the date of every 16th pixel), with its scenes, days
    from the date of interest, share of the tile and clouds."""
    from rasterio.features import shapes as _shapes
    dm = rep["datemap"].astype(np.int32)                       # YYYYMMDD fits int32
    parts = {}
    for g, v in _shapes(dm, mask=dm > 0, transform=rep["datemap_transform"]):
        parts.setdefault(int(v), []).append(shape(g))
    contrib = (_MOSAIC.get("plan") or {}).get("contrib", {})
    recs = []
    for v, geoms in sorted(parts.items()):
        d = "{}-{}-{}".format(str(v)[:4], str(v)[4:6], str(v)[6:])
        recs.append({"date": d, "days": (datetime.strptime(d, "%Y-%m-%d") - mosaic_date()).days,
                     "scenes": ", ".join(sorted({tiles[k]["item"]["id"] for k in keys if tiles[k]["date"] == d})),
                     "share_pct": round(100.0 * rep["counts"].get(v, 0) / rep["total"], 3),
                     "cloud_pct": round(contrib[d][1], 1) if d in contrib else None,
                     "geometry": unary_union(geoms)})
    remove_partial(path)
    with _GEO_LOCK:
        gdf = gpd.GeoDataFrame(recs, geometry="geometry", crs=rep["crs"])
        gdf["area_km2"] = (gdf.geometry.area / 1e6).round(3)
        gdf.to_file(path, layer="dates", driver="GPKG")
    return path


def finish_mosaic(order, tiles, threads):
    """One image of the tile from all its scenes: on one pixel grid (nearest neighbour), aligned onto each other,
    the closest date on top, cut exactly to the tile and checked pixel by pixel."""
    dest = new_work_dir("mosaic_")
    try:
        layers = {}                              # kind -> [file] by priority
        meta = {}                                # kind -> [key] of those files
        # the grid of the mosaic: the scene that gives most of the tile
        grid_key = next((k for k in order if tiles[k]["item"]["id"] == _MOSAIC.get("grid_scene")
                         and any("error" not in r for r in tiles[k]["results"])), None) or \
            next(k for k in order if any("error" not in r for r in tiles[k]["results"]))
        first = next(r for r in tiles[grid_key]["results"] if "error" not in r)
        with rasterio.open(first.get("RGB") or first.get("NRGB")) as s0:
            ref = (s0.crs, s0.transform)
        for key in order:
            done = [r for r in tiles[key]["results"] if "error" not in r]
            for kind in ("NRGB", "RGB"):
                paths = [r[kind] for r in done if kind in r]
                if not paths:
                    continue
                vrt = mosaic_vrt(paths, os.path.join(dest, "{}_{}.vrt".format(len(layers.get(kind, [])), kind)))
                with rasterio.open(vrt) as src:
                    if ref is None:
                        ref = (src.crs, src.transform)
                    crs, t = ref
                    fx = ((src.transform.c - t.c) / t.a) % 1.0
                    fy = ((src.transform.f - t.f) / t.e) % 1.0
                    aligned = src.crs == crs and min(fx, 1 - fx) < 0.01 and min(fy, 1 - fy) < 0.01 and \
                        abs(src.transform.a - t.a) < 1e-9 and abs(src.transform.e - t.e) < 1e-9
                    if not aligned:              # onto the main scene's grid (nearest neighbour)
                        from rasterio.warp import transform_bounds
                        l, b, r_, tp = transform_bounds(src.crs, crs, *src.bounds, densify_pts=21)
                        l = t.c + math.floor((l - t.c) / t.a) * t.a
                        tp = t.f + math.floor((tp - t.f) / t.e) * t.e
                        w = int(math.ceil((r_ - l) / t.a)); h = int(math.ceil((tp - b) / -t.e))
                        out = os.path.join(dest, "{}_{}_ongrid.tif".format(len(layers.get(kind, [])), kind))
                        with WarpedVRT(src, crs=crs, transform=Affine(t.a, 0, l, 0, t.e, tp), width=w, height=h,
                                       resampling=Resampling.nearest, src_nodata=0, nodata=0) as warped, \
                                rasterio.Env(GDAL_NUM_THREADS=str(max(1, threads))):
                            rasterio.shutil.copy(warped, out, driver="GTiff", COMPRESS="ZSTD", ZSTD_LEVEL=1,
                                                 TILED="YES", BIGTIFF="YES", NUM_THREADS=str(max(1, threads)))
                        vrt = out
                layers.setdefault(kind, []).append(vrt)
                meta.setdefault(kind, []).append(key)
        if not layers:
            raise PipelineError("Mosaic: no scene produced an image.")
        kind0 = "RGB" if "RGB" in layers else next(iter(layers))
        keys = meta[kind0]
        label = lambda k: "{} {}".format(tiles[k]["date"], tile_of(tiles[k]["item"]) or tiles[k]["item"]["id"])
        # ---- alignment: every scene onto the scenes already placed (smooth offset field, nearest neighbour)
        grid = _MOSAIC.get("grid")
        px = abs(ref[1].a)
        if MOSAIC_ALIGN and len(keys) > 1 and grid is not None:
            t0 = time.time()
            log("Aligning the scenes onto {}, the closest to the date (offsets measured in {:g} m windows of the "
                "cloud-free overlaps; pixels moved by nearest neighbour, values unchanged)...".format(
                    label(keys[0]), ALIGN_WINDOW * px))
            masks = {k: _processed_mask(k, tiles, grid) for k in keys}
            # in priority order: each scene overlaps the ones before it by MOSAIC_OVERLAP_M
            align_order = list(range(len(keys)))
            for step in range(1, len(align_order)):
                check_cancel()
                i = align_order[step]
                k = keys[i]
                placed = sorted(align_order[:step])          # by priority
                ref_clear = np.zeros(grid[1], bool)
                taken = np.zeros(grid[1], bool)
                for j in placed:                 # what the reference shows: the highest priority with image
                    img, clear = masks[keys[j]]
                    ref_clear |= clear & ~taken
                    taken |= img
                ref_vrt = mosaic_vrt([layers[kind0][j] for j in placed][::-1],
                                     os.path.join(dest, "align_ref_{}.vrt".format(i)))
                meas, tried = measure_offsets(ref_vrt, layers[kind0][i], ref_clear, masks[k][1], grid)
                DX, DY, good = offset_field(meas, grid)
                if DX is None:
                    log("  {}: not corrected - only {} reliable measurement(s) in {} window(s) of its overlap".format(
                        label(k), len(good), tried))
                    continue
                mags = np.hypot(good[:, 2], good[:, 3])
                if mags.max() > MOSAIC_MAX_SHIFT_PX:
                    log("  {}: not corrected - offsets up to {:.0f} px measured (> MOSAIC_MAX_SHIFT_PX = {})".format(
                        label(k), mags.max(), MOSAIC_MAX_SHIFT_PX))
                    continue
                if np.percentile(mags, 90) < 0.5:
                    log("  {}: already aligned ({} windows, offsets < 1 px)".format(label(k), len(good)))
                    continue
                original = {kind: layers[kind][meta[kind].index(k)] for kind in layers}
                current = dict(original)
                best = None                      # (share within 1 px, files, residuals)
                passes = 0
                while True:
                    passes += 1
                    for kind in layers:
                        out = os.path.join(dest, "aligned_{}_{}_{}.tif".format(kind, i, passes))
                        current[kind] = apply_offsets(current[kind], DX, DY, grid, out, threads)[0]
                    after, _ = measure_offsets(ref_vrt, current[kind0], ref_clear, masks[k][1], grid)
                    res = np.hypot(after[:, 2], after[:, 3]) if len(after) else np.zeros(0)
                    share = float((res <= 1.5).mean()) if len(res) else 0.0
                    if best is None or share > best[0]:
                        best = (share, dict(current), res)
                    if share >= 0.9 or passes >= 3:
                        break
                    DX, DY, g2 = offset_field(after, grid)   # refine with what is left
                    if DX is None:
                        break
                share, chosen, res = best
                for kind in layers:
                    layers[kind][meta[kind].index(k)] = chosen[kind]
                log("  {}: offsets {:.1f} to {:.1f} m (median {:.1f} m) from {} of {} windows -> corrected{}; after: "
                    "{:.0%} of {} windows within 1 px (median residual {:.1f} m)".format(
                        label(k), mags.min() * px, mags.max() * px, np.median(mags) * px, len(good), tried,
                        "" if passes == 1 else " ({} passes)".format(passes), share, len(res),
                        float(np.median(res)) * px if len(res) else float("nan")))
                if share < 0.8:
                    log("  WARNING: {} could only be partly aligned ({:.0%} of the windows within 1 px; clouds or "
                        "changes on the ground between the dates) - check its seams.".format(label(k), share))
            log("  alignment done in {:.0f} s".format(time.time() - t0))
        # ---- final layers (lowest priority first: later sources are drawn over earlier ones)
        products = {kind: mosaic_vrt(paths[::-1], os.path.join(dest, "mosaic_{}.vrt".format(kind)))
                    for kind, paths in layers.items()}
        date_vrt = mosaic_vrt(layers[kind0][::-1], os.path.join(dest, "mosaic_DATE.vrt"),
                              values=[int(tiles[k]["date"].replace("-", "")) for k in keys][::-1])
        patches = []                             # cloud replacements, drawn over the mosaic (the closest date last)
        for k in keys[::-1]:
            pg = tiles[k].get("patch")
            if pg is None or pg.is_empty:
                continue
            with _GEO_LOCK:
                g = gpd.GeoSeries([pg], crs=4326).to_crs(ref[0]).iloc[0]
            if grid is not None:
                g = g.simplify(abs(grid[0].a) / 2.0, preserve_topology=True)
            patches.append({"geom": g, "value": int(tiles[k]["date"].replace("-", "")),
                            "paths": {kind: layers[kind][meta[kind].index(k)] for kind in layers}})
        if patches:
            log("Cloud replacements: {} scene(s) drawn over the clouds of closer dates".format(len(patches)))
        t0 = time.time()
        cut, rep = cut_to_tile(products, date_vrt, dest, threads, patches)
        log("Mosaic cut to the tile and checked pixel by pixel in {:.0f} s: {:.4%} of the tile has image{}".format(
            time.time() - t0, rep["cover"], "" if not rep["holes"] else
            " - {} empty area(s), {:.3f} km2:".format(rep["holes"], rep["empty_km2"])))
        for lon, lat in rep["spots"]:
            log("  empty area near lon {:.5f}, lat {:.5f}".format(lon, lat))
        plan = _MOSAIC.get("plan") or {}
        for code, px in sorted(rep["counts"].items(), key=lambda kv: -kv[1]):
            d = "{}-{}-{}".format(str(code)[:4], str(code)[4:6], str(code)[6:])
            log("  {} ({:+4d} days)  {:7.3%} of the tile{}".format(
                d, (datetime.strptime(d, "%Y-%m-%d") - mosaic_date()).days, px / rep["total"],
                "   cloud ~{:.1f}% of that part".format(plan["contrib"][d][1]) if d in plan.get("contrib", {}) else ""))
        planned = (_MOSAIC.get("plan") or {}).get("dates") or []
        used = [d for d in planned if rep["counts"].get(int(d.replace("-", "")), 0) > 0]
        name = mosaic_name(order)
        if planned and used != planned:
            log("Dates without any pixel in the final image (not used): {}".format(
                ", ".join(d for d in planned if d not in used)))
        if used:
            log("Dates of this mosaic, closest to {} first: {}".format(
                mosaic_date().strftime("%Y-%m-%d"), ", ".join(
                    "{} ({:+d} days)".format(d, (datetime.strptime(d, "%Y-%m-%d") - mosaic_date()).days) for d in used)))
        if used and planned and used[0] != planned[0]:   # the closest planned date ended up with no pixel
            name = mosaic_name(dates=used)
            rename_log(mosaic_name(order) + name_suffix(), name + name_suffix())
        outputs = export_products(cut, name, threads)
        if MOSAIC_DATE_MAP:
            try:
                log("Saved: {}".format(write_date_map(rep, tiles, keys, os.path.join(
                    output_dir(), name + name_suffix() + "_DATES.gpkg"))))
            except Exception as exc:
                log("Warning: the date map could not be written ({})".format(exc))
        return outputs
    finally:
        drop_work_dir(dest)


def select_scenes(scenes):
    _MOSAIC["active"] = False
    auto = isinstance(SCENE_IDS, str) and SCENE_IDS.strip().lower() == "mosaic"
    if mosaic_requested() and scenes and scenes[0].get("cover") is not None:
        _MOSAIC["grid"] = None
        ordered, info = plan_mosaic(scenes)
        shown = [s for s in scenes if s.get("measured")]
        print_scenes(shown)
        if len(shown) < len(scenes):
            log("({} other scene(s), farther from {}, were not needed.)".format(len(scenes) - len(shown),
                                                                          info.get("target", "")))
        if not ordered:
            raise PipelineError("No scene with image data in {}.".format(area_name()))
        log("Mosaic of {} around {} (MOSAIC_SIDE = {}): {:.2%} of the tile from {} date(s), the farthest {} day(s) "
            "away (clouds ~{:.1f}% of the tile):".format(area_name(), info["target"], MOSAIC_SIDE, info["cover"],
                                                       len(info["dates"]), info["far"], info["cloud_pct"]))
        for d in info["dates"]:
            adds, cloud = info["contrib"][d]
            dist = (datetime.strptime(d, "%Y-%m-%d") - mosaic_date()).days
            names = ", ".join(sc["tile"] or "?" for sc in ordered if sc["date"] == d)
            log("  {} ({:+4d} days)  {:7.2%} of the tile   cloud {:4.1f}%   {}{}".format(
                d, dist, adds, cloud, names, "   <- grid of the mosaic" if d == info["grid_date"] else ""))
        if MOSAIC_CLOUD_DAYS:
            log("  Clouds: {:.1f}% of the tile with the closest images, {:.1f}% after replacing them with cloud-free "
                "images up to {} days from {} ({:.2%} of the tile replaced).".format(
                    info["cloud_base_pct"], info["cloud_pct"], MOSAIC_CLOUD_DAYS, info["target"], info["replaced"]))
        far = [(d, adds) for d, (adds, _) in info["contrib"].items()
               if abs((datetime.strptime(d, "%Y-%m-%d") - mosaic_date()).days) > MOSAIC_FAR_DAYS]
        if far:
            log("  WARNING: {:.2%} of the tile comes from images more than {} days from {} (the farthest {} days: {}). "
                "The satellite revisits every 31 days, but the catalog has no closer image of those parts of the tile "
                "(passes not acquired or not processed to L4). To leave them empty instead, lower "
                "MOSAIC_SEARCH_DAYS.".format(sum(a for _, a in far), MOSAIC_FAR_DAYS, info["target"], info["far"],
                                             ", ".join(d for d, _ in far)))
        if info["cover"] < 0.9995:
            log("  WARNING: within {} days of {} the images cover only {:.2%} of the tile; raise MOSAIC_SEARCH_DAYS "
                "(or MOSAIC_SIDE = \"both\").".format(MOSAIC_SEARCH_DAYS, info["target"], info["cover"]))
        use = auto
        if not auto:
            if not sys.stdin.isatty() and not in_jupyter():
                raise PipelineError("No terminal to confirm the mosaic; set SCENE_IDS = \"mosaic\" or a list.")
            try:
                answer = input("Make this mosaic? (Enter = yes / n = choose scenes yourself): ")
            except EOFError:
                answer = ""
            use = answer.strip().lower() not in ("n", "no", "nao", "não")
        if use:
            _MOSAIC["active"] = True
            return ordered
        globals()["_SKIP_TABLE"] = True
    if isinstance(SCENE_IDS, str):
        chosen = resolve_selection(SCENE_IDS, scenes)
        log("SCENE_IDS = \"{}\": {} scene(s) selected.".format(SCENE_IDS, len(chosen)))
        for line in coverage_warnings(chosen, scenes):
            log(line)
        return chosen
    if SCENE_IDS:
        by_id = {sc["id"]: sc for sc in scenes}
        missing = [i for i in SCENE_IDS if i not in by_id]
        if missing:
            raise PipelineError("SCENE_IDS not found in the search (check dates/ROI): " + ", ".join(missing))
        chosen = [by_id[i] for i in SCENE_IDS]
        for line in coverage_warnings(chosen, scenes):
            log(line)
        return chosen
    if not globals().pop("_SKIP_TABLE", False):
        print_scenes(scenes)
    if not sys.stdin.isatty() and not in_jupyter():
        raise PipelineError("No terminal to choose scenes; fill SCENE_IDS.")
    while True:
        try:
            text = input("Scenes to process (e.g. 1,3,5-7 | all | latest | earliest; Enter = cancel): ")
        except EOFError:
            text = ""
        if not text.strip():
            raise Cancelled("No scene selected.")
        try:
            chosen = resolve_selection(text, scenes)
        except ValueError as exc:
            print("  Invalid input ({}).".format(exc))
            continue
        if not chosen:
            continue
        warnings = coverage_warnings(chosen, scenes)
        if not warnings:
            return chosen
        for line in warnings:
            log(line)
        try:
            answer = input("Process this selection anyway? (y = yes / Enter = choose again): ")
        except EOFError:
            answer = ""
        if answer.strip().lower() in ("y", "yes", "s", "sim"):
            return chosen


def group_by_date(scenes):
    groups = {}
    for s in scenes:
        groups.setdefault(s["date"], []).append(s)
    for day, group in groups.items():
        tiles = [s["tile"] for s in group]
        dupes = sorted({t for t in tiles if tiles.count(t) > 1})
        if dupes:
            raise PipelineError("Only one scene per tile per date (date {}, tile {}).".format(day, ", ".join(dupes)))
    return [(day, groups[day]) for day in sorted(groups)]


def cmd_process():
    require_libs()
    if not (GENERATE_RGB or GENERATE_NRGB):
        raise PipelineError("Enable GENERATE_RGB and/or GENERATE_NRGB.")
    if OUTPUT_FORMAT.upper() not in ("JP2", "TIFF"):
        raise PipelineError('OUTPUT_FORMAT must be "JP2" or "TIFF".')
    tclt = get_tclt()
    log("TCLT: {}{}".format(tclt.exe, " (runtime: {})".format(tclt.runtime) if tclt.runtime else ""))

    _TP_FAILED.clear()
    del _RAM_STATS[:]
    with _TP_POOL_LOCK:
        _TP_POOL.clear()
    scenes = search_scenes()
    if not scenes:
        raise PipelineError("No scenes found in the period (see the closest dates above).")
    chosen = select_scenes(scenes)
    _SELECTED_IDS.clear()
    _SELECTED_IDS.update(sc["id"] for sc in chosen)
    started = time.time()                       # processing time (excludes scene selection)

    # Work units: one per date (ROI mode) or one per block of each scene (full-tile / area mode)
    units, tiles = [], {}
    covered = None                               # mosaic: footprints of the higher-priority scenes
    order = []
    if area_mode():
        for sc in chosen:
            exclude = covered if _MOSAIC["active"] else None
            own = data_polygon(sc, _MOSAIC.get("grid")) if _MOSAIC["active"] and sc.get("grid") is not None else None
            patch = cloud_patch(sc, _MOSAIC.get("grid")) if _MOSAIC["active"] else None
            given = cloud_patch(sc, _MOSAIC.get("grid"), given=True) if _MOSAIC["active"] else None
            crs, fp, target, blocks = tile_blocks(sc["item"], exclude, own, patch, given)
            if _MOSAIC["active"]:                # real image area (not the STAC footprint) of the scenes before
                shp = own if own is not None else shape(sc["item"]["geometry"])
                covered = shp if covered is None else covered.union(shp)
            if not blocks:
                log("{}: {} - skipped".format(sc["id"], "nothing left to add (the scenes before it cover its part)"
                                               if exclude is not None else "outside the area ({})".format(area_label())))
                continue
            key = sc["id"] + name_suffix()       # log/unit key (one log per output image)
            tiles[key] = {"item": sc["item"], "dest": new_work_dir("tile_"), "results": [], "total": len(blocks),
                          "target": target, "crs": crs, "deferred": [], "date": sc["date"], "patch": patch}
            order.append(key)
            sides = [math.sqrt(b["cell"].area) / 1000.0 for b in blocks]
            log("{} {}: {} block(s), ~{:.1f}-{:.1f} km{}".format(sc["date"], sc["tile"], len(blocks), min(sides),
                                                              max(sides), " (cut to BDC tile {})".format(bdc_tile())
                                                              if bdc_tile() and clip_to_area() else ""))
            pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0) * 1000.0
            for i, block in enumerate(blocks, start=1):
                units.append({"key": key, "tag": "{} {} {}/{}".format(sc["date"], sc["tile"], i, len(blocks)),
                              "px": block["cell"].buffer(pad, join_style=2).area / PAN_PIXEL_M2,
                              "run": (lambda t, item=sc["item"], b=(crs, fp, block, tiles[key]["dest"], i, len(blocks)):
                                      process_block(item, tclt, t, *b))})
        if not units:
            raise PipelineError("No selected scene intersects the area ({}).".format(area_label()))
        if _MOSAIC["active"]:                    # one log for the whole mosaic (scene lines keep their tag)
            name = mosaic_name(order)
            with _LOG_LOCK:                       # named like the mosaic image (with the BDC tile)
                _LOG["alias"].update({k: name + name_suffix() for k in order + [name]})
        px = max(u["px"] for u in units)
        disk = px * DISK_BYTES_PER_PAN_PIXEL / 1024 ** 3
        log("{} scene(s), {} block(s) in total".format(len(tiles), len(units)))
    else:
        work = new_work_dir("plan_")
        try:
            px = load_roi(work, quiet=True)[2] / PAN_PIXEL_M2
        finally:
            drop_work_dir(work)
        disk = None
        for day, group in group_by_date(chosen):
            units.append({"key": day, "tag": day, "px": px,
                          "run": (lambda t, items=[sc["item"] for sc in group]: process_roi(items, tclt, t))})

    parallel, threads, cpus, ram, ram_per_unit = plan_parallelism(len(units), px, disk)
    log("Resources: {} CPUs, {:.0f} GB free RAM -> {} job(s) at a time, {} threads each (~{:.0f} GB RAM per job)"
        .format(cpus, ram, parallel, threads, ram_per_unit))

    def run_unit(unit):
        _TLS.tag, _TLS.log_key = unit["tag"], unit["key"]
        # a block without tie points may wait for the others of its scene - only once, and only if some remain
        _TLS.may_defer = SHARE_TIE_POINTS and not unit.get("deferred") and tiles.get(unit["key"], {}).get("total", 1) > 1
        return unit["run"](threads)

    def release_deferred(key):
        """All other blocks of the scene are done: rerun the blocks that waited (now with shared tie points)."""
        tile = tiles[key]
        if tile["deferred"] and len(tile["results"]) + len(tile["deferred"]) == tile["total"]:
            for waiting in tile["deferred"]:
                waiting = dict(waiting, deferred=True)
                pending[executor.submit(run_unit, waiting)] = waiting
            tile["deferred"] = []

    def run_finish(key):
        tile = tiles[key]
        _TLS.tag, _TLS.log_key = key, key
        if _MOSAIC["active"]:                    # the scene's blocks wait for the final mosaic
            done = [r for r in tile["results"] if "error" not in r]
            log("Scene done: {} of {} block(s) ok - waiting for the mosaic".format(len(done), tile["total"]))
            if not done:
                raise PipelineError("All {} blocks failed.".format(tile["total"]))
            return []
        try:
            busy = any(k in tiles and k != key for k in (u["key"] for u in list(pending.values())))
            return finish_tile(tile["item"], tile["results"], tile["dest"], max(1, cpus // 2 if busy else cpus),
                               tile["target"], tile["crs"])
        finally:
            drop_work_dir(tile["dest"])

    outputs, failed = [], []
    executor = ThreadPoolExecutor(parallel)
    retrier = ThreadPoolExecutor(1)             # blocks that failed for other reasons get one more try, alone
    finisher = ThreadPoolExecutor(2)            # mosaics start as soon as a scene's blocks are done
    pending = {executor.submit(run_unit, u): u for u in units}
    finishing = {}
    try:
        while pending:
            done, _ = wait(list(pending), return_when=FIRST_COMPLETED)
            for future in done:
                unit = pending.pop(future)
                try:
                    result = future.result()
                    if unit["key"] in tiles:
                        if isinstance(result, dict) and result.get("defer"):
                            with log_key(unit["key"]):
                                log("[{}] no tie points yet - will run again after the other blocks of the scene"
                                    .format(unit["tag"]))
                            tiles[unit["key"]]["deferred"].append(unit)
                            release_deferred(unit["key"])
                            continue
                        if isinstance(result, dict) and result.get("retry") and not unit.get("retried"):
                            with log_key(unit["key"]):
                                log("[{}] will be retried once more: {}".format(unit["tag"], result["error"]))
                            unit = dict(unit, retried=True)
                            pending[retrier.submit(run_unit, unit)] = unit
                            continue
                        tile = tiles[unit["key"]]
                        tile["results"].append(result)
                        release_deferred(unit["key"])
                        if len(tile["results"]) == tile["total"] and unit["key"] not in failed:
                            finishing[finisher.submit(run_finish, unit["key"])] = unit["key"]
                    else:
                        outputs += result
                        with log_key(unit["key"]):
                            log("[{}] Done".format(unit["key"]))
                except CancelledError:
                    continue
                except Cancelled:
                    if not failed:
                        raise
                except Exception as exc:
                    failed.append(unit["key"])
                    with log_key(unit["key"]):
                        log("ERROR ({}): {}".format(unit["tag"], exc))
                    if not CONTINUE_ON_ERROR:
                        stop_everything()
                        for other in pending:
                            other.cancel()
        executor.shutdown(wait=True)
        retrier.shutdown(wait=True)
        for future in as_completed(finishing):
            try:
                outputs += future.result()
            except PipelineError as exc:
                failed.append(finishing[future])
                with log_key(finishing[future]):
                    log("ERROR ({}): {}".format(finishing[future], exc))
        finisher.shutdown(wait=True)
        if _MOSAIC["active"] and order:
            ok = [k for k in order if k not in failed]
            name = mosaic_name(order)
            with log_key(name):
                _TLS.tag = name
                if len(ok) < len(order):
                    log("Warning: mosaic without the failed scene(s): " + ", ".join(k for k in order if k in failed))
                if ok:
                    try:
                        log("Mosaicking {} scene(s) into one image of the tile...".format(len(ok)))
                        outputs += finish_mosaic(ok, tiles, cpus)
                    except PipelineError as exc:
                        failed.append(name)
                        log("ERROR (mosaic): {}".format(exc))
            _TLS.tag = None
        shutdown_product_pool()
    except KeyboardInterrupt:
        log("Interrupted - stopping TCLT and cleaning temporary files...")
        stop_everything()
        executor.shutdown(wait=False, cancel_futures=True)
        retrier.shutdown(wait=False, cancel_futures=True)
        finisher.shutdown(wait=False, cancel_futures=True)
        shutdown_product_pool(cancel=True)
        for work in list(_WORK_DIRS) + list(_TCLT_TMPS):
            shutil.rmtree(work, ignore_errors=True)
        cleanup_temp(remove_thumbnails=True)
        log("Interrupted by user.")
        close_logs()
        if not in_jupyter():
            os._exit(130)
        raise Cancelled("Interrupted by user.")
    finally:
        for t in tiles.values():
            if os.path.isdir(t["dest"]) and not KEEP_TEMP:
                drop_work_dir(t["dest"])
    log("Finished: {} image(s) in {}".format(len(outputs), output_dir()))
    if _RAM_STATS:
        rate = max(p / px for p, px in _RAM_STATS if px)
        log("TCLT peak RAM: up to {:.1f} GB per run; up to {:.0f} bytes per pan pixel over {} run(s) "
            "(TCLT_RAM_BYTES_PER_PAN_PIXEL = {})".format(max(p for p, _ in _RAM_STATS) / 1024 ** 3, rate,
                                                         len(_RAM_STATS), TCLT_RAM_BYTES_PER_PAN_PIXEL))
    if LOG_DIR and _LOG["files"]:
        log("Process logs: {}".format(full_path(LOG_DIR)))
    elapsed = int(time.time() - started)
    log("Processing time: {:d}h {:02d}min {:02d}s".format(elapsed // 3600, elapsed % 3600 // 60, elapsed % 60))
    if failed:
        raise PipelineError("Failed: {}".format(", ".join(sorted(set(failed)))))


def main(argv=None):
    if argv is None:
        argv = [] if in_jupyter() else sys.argv[1:]     # Jupyter passes its own --f=... argument
    parser = argparse.ArgumentParser(description="WPM 1-meter spatial resolution (CBERS-4A)")
    parser.add_argument("action", nargs="?", default=DEFAULT_ACTION, choices=["check", "search", "clouds", "process"])
    parser.add_argument("--tile", help="Brazil Data Cube tile hhhvvv, e.g. 034026 (region option 1; the "
                                       "ROI_FILE / ROI_LAT,ROI_LON of the configuration are then ignored)")
    parser.add_argument("--grid", help="BDC grid: BDC_SM_V2 (default, Sentinel-2 16D), BDC_MD_V2, BDC_LG_V2")
    parser.add_argument("--date", help="date of interest of the tile mosaic, YYYY-MM-DD (MOSAIC_DATE)")
    args, _ = parser.parse_known_args([a for a in argv if not a.startswith("-f") and not a.startswith("--f=")])
    if args.tile:
        g = globals()
        for name in ("ROI_FILE", "ROI_LAT", "ROI_LON"):
            g.pop(name, None)
        g["BDC_TILE"] = args.tile
    if args.grid:
        globals()["BDC_GRID"] = args.grid
    if args.date:
        globals()["MOSAIC_DATE"] = args.date
    if args.action in ("process", "clouds") and not args.tile and BDC_TILES:
        return run_tiles([str(t) for t in BDC_TILES], args.action)
    CANCEL.clear()
    if args.action == "process":
        start_logs()
    try:
        return _run_action(args.action)
    finally:
        close_logs()
        shutdown_product_pool()
        cleanup_temp(remove_thumbnails=args.action == "process")


def run_tiles(tile_list, action="process"):
    """One mosaic (or, action "clouds", the clouds and plan) per BDC tile, one after the other; a failed tile does
    not stop the others."""
    results, t0 = [], time.time()
    for n, tile in enumerate(tile_list, 1):
        globals()["BDC_TILE"] = tile
        _ROI_POLYGON.clear()
        _ANALYSIS.clear()
        _MOSAIC.clear()
        _MOSAIC["active"] = False
        log("\n===== BDC tile {} ({} of {}) =====".format(tile, n, len(tile_list)), to_file=False)
        done = sorted(glob.glob(os.path.join(output_dir(), "*_MOSAIC_L4_{}_{}_*.jp2".format(
            bdc_grid().replace("_V2", ""), tile))))
        if action == "process" and SKIP_DONE_TILES and done:
            log("Already done ({}) - skipped (SKIP_DONE_TILES = True)".format(os.path.basename(done[0])), to_file=False)
            results.append((tile, "skipped", 0))
            continue
        CANCEL.clear()
        if action == "process":
            start_logs()
        t1 = time.time()
        try:
            code = _run_action(action)
        finally:
            close_logs()
            shutdown_product_pool()
            cleanup_temp(remove_thumbnails=True)
            gc.collect()
        results.append((tile, {0: "ok", 130: "cancelled"}.get(code, "FAILED"), time.time() - t1))
        if code == 130:
            break
    log("\n===== Summary ({:.1f} h) =====".format((time.time() - t0) / 3600.0), to_file=False)
    for tile, status, sec in results:
        log("  {}  {:<10} {}".format(tile, status, "{:.0f} min".format(sec / 60.0) if sec else ""), to_file=False)
    return 0 if all(st in ("ok", "skipped") for _, st, _ in results) and len(results) == len(tile_list) else 1


def _run_action(action):
    try:
        if action == "check":
            return 0 if cmd_check() else 1
        if action == "search":
            cmd_search()
        elif action == "clouds":
            cmd_clouds()
        else:
            cmd_process()
        return 0
    except (Cancelled, KeyboardInterrupt) as exc:
        log("Cancelled. {}".format(exc))
        return 130
    except PipelineError as exc:
        log("ERROR: {}".format(exc))
        return 1
    except Exception:
        import traceback
        log("Unexpected error:\n" + traceback.format_exc())
        return 1


if __name__ == "__main__":
    code = main()
    if not in_jupyter():
        sys.exit(code)