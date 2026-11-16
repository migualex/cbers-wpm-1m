#!/usr/bin/env python3
"""
Usage:
    python wpm_bdc.py check      # verify Python libraries, TCLT, resources and network
    python wpm_bdc.py search     # list scenes for the ROI and date range
    python wpm_bdc.py process    # process the selected scenes
"""

# =============================== CONFIGURATION ===============================

TCLT_HOME = "/home/jovyan/tclt"            # folder containing bin/ lib/ share/
TCLT_EXE = None                            # None = TCLT_HOME/bin/tclt_exe
TCLT_RUNTIME = "auto"                      # Ubuntu 24.04 runtime: "auto", a path, or None
                                           
OUTPUT_DIR = "/home/jovyan/rascunho/biomasbr-amazonia/cbers_wpm"          # final images only
TEMP_DIR = "/home/jovyan/rascunho/biomasbr-amazonia/cbers_wpm/wpm_tmp"    # work files (all deleted at the end)
LOG_DIR = "/home/jovyan/rascunho/biomasbr-amazonia/cbers_wpm/logs"        # full process log, one per image
                                                                          # (<image name>.log); None = no logs

# Region of interest: a vector file OR a center point
ROI_FILE = "/home/jovyan/rascunho/biomasbr-amazonia/cbers_wpm/tile_012014.gpkg"   # area polygon (or None:
                                           # use ROI_LAT/ROI_LON). With PROCESS_ENTIRE_TILE, every WPM
                                           # tile touching it is processed and clipped to it
ROI_LAT = -7.641964                        # 
ROI_LON = -63.366138                       #
ROI_SIZE_KM = 10                           # square side, 10-40 km
PROCESS_ENTIRE_TILE = True                 # True = full tile, processed in blocks and mosaicked
BLOCK_SIZE_KM = 30                         # full-tile block size, 10-40 km (larger = more area for band
                                           # registration). None = automatic: smaller blocks in parallel

# When band registration finds no tie points: retry with the tie points searched in a larger area
# (reaching into neighbouring tiles of the same date if needed). Only the tie-point search grows:
# the image itself is still processed and cropped to the original block/ROI.
EXPAND_ON_FAIL = True
EXPAND_KM = None                           # growth per attempt; None = ROI_SIZE_KM
EXPAND_STEPS = 2                           # extra attempts (area + 1x, + 2x EXPAND_KM)

DATE_START = "2026-07-01"                  # YYYY-MM-DD; None = 60 days before DATE_END
DATE_END = "2026-07-31"                    # YYYY-MM-DD; None = today

SCENE_IDS = []                             # [] = ask | list of IDs | "all" | "latest" / "earliest" (one per tile)

GENERATE_RGB = True                        # 8-bit RGB
GENERATE_NRGB = False                      # int16 NIR/R/G/B
OUTPUT_FORMAT = "JP2"                      # "JP2" or "TIFF"
LOSSLESS = True                            # JP2 only
JP2_QUALITY = 100                          # when LOSSLESS = False
OUTPUT_CRS = None                          # None = scene CRS; e.g. "EPSG:4674"

# Performance (None = auto-detect from the machine/container limits)
MAX_CPUS = None                            # e.g. 32
MAX_RAM_GB = None                          # e.g. 192
PARALLEL_JOBS = None                       # dates (ROI mode) or blocks (full tile) at the same time

CONTRAST_STRETCH = 800
ROI_BUFFER_KM = 2.0
SAVE_THUMBNAILS = True
SHOW_TCLT_OUTPUT = False                   # True = TCLT output also on screen (it always goes to the log)
KEEP_TEMP = False
CONTINUE_ON_ERROR = False

DEFAULT_ACTION = "check"                   # used when no action is given

# ==============================================================================

import argparse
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
DISK_BYTES_PER_PAN_PIXEL = 480              # TCLT temporary files (~400 measured on BDC + 20% margin)
TP_DISK_BYTES_PER_PAN_PIXEL = 72            # extra tie-point area: pan clip + 3 restored bands (+20%)
TP_BANDS = (0, 4, 2)                        # bands used by the tie-point locators
THREADS_PER_DATE_MIN = 8
EXPORT_BLOCK_ROWS = 1024
PCA_DIRECT_MATRIX = ("0.56744643403671413;0.51869586796396927;0.45771024318085091;0.4466099801207401;"
                     "-0.81958938283057925;0.33064924537518092;0.26527989286495773;0.38544895709519045;"
                     "0.078342475037743664;-0.40052355311853272;-0.42936005778122865;0.80566325520304494;"
                     "-0.011842493629609555;-0.67912190105108083;0.73196847781238716;0.05362225607353481")


class PipelineError(Exception):
    pass


class TiePointError(PipelineError):
    """Band registration found no tie points (e.g. only water or dense forest)."""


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
_LOG = {"active": False, "files": {}, "names": {}, "start": {}, "global": [], "failed": False}
_LOG_LOCK = threading.Lock()
LOGGED_SETTINGS = ("TCLT_HOME", "OUTPUT_DIR", "TEMP_DIR", "ROI_FILE", "ROI_LAT", "ROI_LON", "ROI_SIZE_KM",
                   "PROCESS_ENTIRE_TILE", "BLOCK_SIZE_KM", "DATE_START", "DATE_END", "SCENE_IDS", "EXPAND_ON_FAIL",
                   "EXPAND_KM", "EXPAND_STEPS", "OUTPUT_FORMAT")


def start_logs():
    with _LOG_LOCK:
        _LOG.update(active=bool(LOG_DIR), files={}, names={}, start={}, failed=False, started=datetime.now())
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
        f.write("Script: {}\n".format(os.path.abspath(globals().get("__file__", "wpm_bdc.py"))))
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


def temp_base():
    """TEMP_DIR itself (holds this run's folder and the search thumbnails)."""
    path = full_path(TEMP_DIR or os.path.join(tempfile.gettempdir(), "wpm_tmp"))
    if os.path.dirname(path) == full_path(OUTPUT_DIR):
        output_dir()
    return make_dir(path, "TEMP_DIR")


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
    base = full_path(TEMP_DIR or os.path.join(tempfile.gettempdir(), "wpm_tmp"))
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


def run_tclt(tclt, project_file, work_dir, log_file, threads):
    """Run TCLT directly (no shell, no .bat). Returns (exit_code, output_text)."""
    cmd, env = tclt_command(tclt, tclt.exe, ["--threads_number={}".format(int(threads)),
                                             "--project_file_name={}".format(project_file),
                                             "--output_directory={}".format(work_dir)])
    # TerraLib temporary files: each TCLT run gets its own folder inside this run's TEMP_DIR folder
    # (same large disk as the work files), deleted when TCLT ends.
    tclt_tmp = tempfile.mkdtemp(prefix="wpm_tclt_{}_".format(os.getpid()), dir=temp_root())
    _TCLT_TMPS.add(tclt_tmp)
    for key in ("TMPDIR", "TMP", "TEMP", "CPL_TMPDIR"):
        env[key] = tclt_tmp
    try:
        return _run_tclt_process(cmd, env, work_dir, log_file)
    finally:
        if not KEEP_TEMP:
            shutil.rmtree(tclt_tmp, ignore_errors=True)
        _TCLT_TMPS.discard(tclt_tmp)


def _run_tclt_process(cmd, env, work_dir, log_file):
    check_cancel()
    proc = subprocess.Popen(cmd, cwd=work_dir, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL, text=True, encoding="utf-8", errors="replace", bufsize=1,
                            start_new_session=True)
    _PROCS.add(proc)
    if CANCEL.is_set():                 # stop requested while this process was starting
        stop_everything()
    peak = {"bytes": 0}

    def watch_ram():                    # VmHWM = peak resident memory of the TCLT process
        while proc.poll() is None:
            status = _read("/proc/{}/status".format(proc.pid)) or ""
            m = re.search(r"VmHWM:\s+(\d+) kB", status)
            if m:
                peak["bytes"] = max(peak["bytes"], int(m.group(1)) * 1024)
            time.sleep(2)
    threading.Thread(target=watch_ram, daemon=True).start()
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
        return proc.returncode, f.read()


# ------------------------------------------------------------------- TCLT graph

def _vertex(name, vtype, resources=(), connections=(), params=(), extra=()):
    lines = ["  VERTICE_START", '    VERTICE_NAME "{}"'.format(name), '    VERTICE_TYPE "{}"'.format(vtype)]
    lines += ['    VERTICE_RESOURCE "{}" "{}"'.format(a, b) for a, b in resources]
    lines += ['    VERTICE_CONNECTION "{}" "{}"'.format(a, b) for a, b in connections]
    lines += ['    VERTICE_PARAM "{}" "{}"'.format(k, v) for k, v in params]
    lines += ["    " + e for e in extra]
    return "\n".join(lines + ["  VERTICE_END"])


def write_tclt_project(path, bands, roi_path, analysis, moravec, tp=None):
    """TCLT graph: clip -> restoration -> tie points + registration -> PCA fusion -> contrast.
    tp = ({band: path}, clip_path): the tie points are located on these bands (a larger area, same
    restoration and locator parameters) and applied to the registration of `bands`. Without tp the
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
        return _vertex("TiePointsB{}_Vertice".format(b), "TPLOCATOR",
                       connections=[(src.format(0), "INPUT_1"), (src.format(b), "INPUT_2")],
                       params=tie_point_params)

    def register(b, tp):
        return _vertex("RegisterB{}_UsingAdjXY_Vertice".format(b), "REGISTER",
                       connections=[("restore_B{}_vertice".format(b), "INPUT_RASTER"),
                                    ("TiePointsB{}_Vertice".format(tp), "INPUT_TIE_POINTS")],
                       params=register_params)

    v += [tie_points(4), register(4, 4), register(3, 4), tie_points(2), register(2, 2), register(1, 4)]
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
                extra=['VERTICE_OUT_CACHE "YES"']),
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
    roi_file = globals().get("ROI_FILE")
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
            side = min(max(float(ROI_SIZE_KM), ROI_SIZE_RANGE_KM[0]), ROI_SIZE_RANGE_KM[1])
            roi = gpd.GeoDataFrame({"id": [1]}, geometry=[Polygon(bbox_around(float(ROI_LAT), float(ROI_LON), side))], crs=4326)
            label = "{:g} km square at lat {}, lon {}".format(side, ROI_LAT, ROI_LON)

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


def date_range():
    end = DATE_END or datetime.now().strftime("%Y-%m-%d")
    start = DATE_START or (datetime.strptime(end, "%Y-%m-%d") - timedelta(days=60)).strftime("%Y-%m-%d")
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


def roi_polygon():
    """ROI_FILE as one lon/lat polygon (cached), or None when no file is set."""
    roi_file = globals().get("ROI_FILE")
    if not roi_file:
        return None
    path = full_path(roi_file)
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
    if PROCESS_ENTIRE_TILE and roi_polygon() is not None:
        area = roi_polygon()                     # biome/area mode: tiles touching the polygon
        log("Area: {}".format(full_path(ROI_FILE)))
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
        scenes.append({"id": it["id"], "tile": tile_of(it), "date": day, "cloud": cloud,
                       "days": (datetime.strptime(day, "%Y-%m-%d") - t0).days,
                       "thumbnail": thumbnail_of(it), "item": it})
    scenes.sort(key=lambda s: (s["date"], s["tile"] or ""))
    log("{} scene(s) intersect the {}.".format(len(scenes), "area" if PROCESS_ENTIRE_TILE and ROI_FILE else "ROI"))
    return scenes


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


def sun_elevation(item):
    """Sun elevation from the scene XML metadata (90 if unavailable)."""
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
    return 90.0


# -------------------------------------------------------------------- pipeline

def crop_band(href, roi):
    def read():
        with rasterio.Env(**REMOTE_ENV), rasterio.open(vsi(href)) as src:
            nodata = src.nodata if src.nodata is not None else 0
            with _GEO_LOCK:
                geoms = [mapping(g) for g in roi.to_crs(src.crs).geometry]
            data, transform = rio_mask(src, geoms, crop=True, filled=False, all_touched=True)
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
    nodata = profile["nodata"]
    valid = (data[0] != nodata).astype("uint8") * 255
    out = fillnodata(data[0].astype("float32"), mask=valid, max_search_distance=1, smoothing_iterations=0)
    del data, valid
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


def build_products(work_dir, roi_path, threads):
    """Crop the TCLT outputs to the ROI block by block (low RAM, parallel) into temporary GeoTIFFs.
    Pixels flagged invalid by the fusion (nodata/NaN) or outside the ROI become 0."""
    fusion_path = find_output(work_dir, "FUSION_Vertice")
    rgb_path = find_output(work_dir, "Linear_Contrast{}_RGB_Vertice".format(CONTRAST_STRETCH)) if GENERATE_RGB else None
    with rasterio.open(fusion_path) as src:
        with _GEO_LOCK:
            geoms = [mapping(g) for g in gpd.read_file(roi_path).to_crs(src.crs).geometry]
        _, out_transform, window = raster_geometry_mask(src, geoms, all_touched=True, crop=True)
        fusion_nodata = src.nodata if src.nodata is not None else -10000.0
        crs = src.crs
    width, height = int(window.width), int(window.height)
    base = dict(driver="GTiff", width=width, height=height, crs=crs, transform=out_transform, nodata=0, tiled=True,
                blockxsize=512, blockysize=512, compress="zstd", zstd_level=1, BIGTIFF="YES", num_threads=max(1, threads))
    targets = {}
    if GENERATE_NRGB:
        targets["NRGB"] = (os.path.join(work_dir, "product_NRGB.tif"), dict(base, count=4, dtype="int16"))
    if GENERATE_RGB:
        targets["RGB"] = (os.path.join(work_dir, "product_RGB.tif"), dict(base, count=3, dtype="uint8"))

    def compute(row):
        check_cancel()
        rows = min(EXPORT_BLOCK_ROWS, height - row)
        win = Window(window.col_off, window.row_off + row, width, rows)
        inside = geometry_mask(geoms, out_shape=(rows, width), all_touched=True, invert=True,
                               transform=window_transform(Window(0, row, width, rows), out_transform))
        with rasterio.open(fusion_path) as src:
            fusion = src.read(None if GENERATE_NRGB else 1, window=win, out_dtype="float32")
        band0 = fusion[0] if fusion.ndim == 3 else fusion
        drop = (band0 == fusion_nodata) | np.isnan(band0) | ~inside
        result = {}
        if GENERATE_NRGB:
            nrgb = np.clip(np.round(fusion), -32768, 32767).astype("int16")
            nrgb[:, drop] = 0
            result["NRGB"] = nrgb
        del fusion, band0
        if GENERATE_RGB:
            with rasterio.open(rgb_path) as src:
                rgb = src.read(window=win, out_dtype="float32")
            rgb = np.clip(np.round(rgb), 0, 255).astype("uint8")
            rgb[:, drop] = 0
            result["RGB"] = rgb
        return row, rows, result

    outs = {k: rasterio.open(path, "w", **prof) for k, (path, prof) in targets.items()}
    try:
        starts = list(range(0, height, EXPORT_BLOCK_ROWS))
        with ThreadPoolExecutor(max(1, threads)) as ex:
            for i in range(0, len(starts), 2 * max(1, threads)):          # bounded look-ahead keeps RAM low
                for row, rows, result in ex.map(compute, starts[i:i + 2 * max(1, threads)]):
                    for k, arr in result.items():
                        outs[k].write(arr, window=Window(0, row, width, rows))
    finally:
        for ds in outs.values():
            ds.close()
    return {k: path for k, (path, _) in targets.items()}


def remove_partial(path):
    for p in (path, path + ".aux.xml"):
        try:
            os.remove(p)
        except OSError:
            pass


def export(tmp_path, dst_path, threads):
    """Final image: optional reprojection, then JP2 (lossless/lossy) or GeoTIFF (ZSTD).
    JP2 keeps nodata=0 in its .aux.xml sidecar (JPEG2000 cannot store nodata itself)."""
    with rasterio.open(tmp_path) as src:
        source = src
        if OUTPUT_CRS:
            dst_crs = CRS.from_epsg(OUTPUT_CRS) if isinstance(OUTPUT_CRS, int) else CRS.from_string(OUTPUT_CRS)
            transform, w, h = calculate_default_transform(src.crs, dst_crs, src.width, src.height, *src.bounds,
                                                          resolution=(abs(src.transform.a), abs(src.transform.e)))
            source = WarpedVRT(src, crs=dst_crs, transform=transform, width=w, height=h,
                               resampling=Resampling.cubic, src_nodata=0, nodata=0)
        try:
            if OUTPUT_FORMAT.upper() == "JP2":
                opts = dict(REVERSIBLE="YES", QUALITY=100) if LOSSLESS else dict(REVERSIBLE="NO", QUALITY=int(JP2_QUALITY))
                try:
                    with rasterio.Env(GDAL_NUM_THREADS=str(max(1, threads))):
                        rasterio.shutil.copy(source, dst_path, driver="JP2OpenJPEG", **opts)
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


def run_scene(by_tile, scene_id, tag, tclt, work, threads, clip, crop, tp_tiles=None, tp_area=None,
              ladder=None, info=None):
    """Bands -> TCLT -> products. `clip` (GeoDataFrame) limits what TCLT processes,
    `crop` is the final extent. With `tp_area`, the tie points are searched there (bands of `tp_tiles`)
    instead of inside `clip`. Returns {kind: temporary GeoTIFF}."""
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
    bands = prepare_bands(by_tile, clip, work, scene_id, cos_az, threads)
    write_clip_in_raster_crs(clip, bands[0], clip_path)
    tp = None
    if tp_area is not None:
        tp_dir = os.path.join(work, "tie_point_area")
        os.makedirs(tp_dir, exist_ok=True)
        log("  Tie-point area: preparing bands {}".format(", ".join(map(str, TP_BANDS))))
        tp_bands = prepare_bands(tp_tiles, tp_area, tp_dir, scene_id + "_TP", cos_az, threads, bands=TP_BANDS)
        tp_clip = os.path.join(tp_dir, "tp_clip.gpkg")
        write_clip_in_raster_crs(tp_area, tp_bands[0], tp_clip)
        tp = (tp_bands, tp_clip)

    project = os.path.join(work, "wpm_1m.txt")
    tclt_log = os.path.join(work, "tclt_log.txt")
    ladder = list(ladder or MORAVEC_LADDER)
    ram_gb = 1.0 + (pan_pixels(clip) * TCLT_RAM_BYTES_PER_PAN_PIXEL
                    + (pan_pixels(tp_area) * TP_RAM_BYTES_PER_PAN_PIXEL if tp_area is not None else 0)) / 1024 ** 3
    for i, moravec in enumerate(ladder):
        write_tclt_project(project, bands, clip_path, "An_WPM_PCA_RGB321_" + tag, moravec, tp)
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
    log("TCLT finished ({:.1f} GB of temporary files, peak RAM {:.1f} GB for {:.0f} M pan pixels = {:.0f} bytes "
        "per pan pixel). Writing images...".format(folder_gb(work), peak / 1024 ** 3, px / 1e6, peak / px if px else 0))
    return build_products(work, crop_path, threads)


def product_name(kind, scene_id):
    ext = ".jp2" if OUTPUT_FORMAT.upper() == "JP2" else ".tif"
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
    if PROCESS_ENTIRE_TILE and roi_polygon() is not None:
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
    step = float(EXPAND_KM or ROI_SIZE_KM)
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
        cpus = detect_cpus()
        free = shutil.disk_usage(temp_root()).free / 1024 ** 3
        pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0)
        best = None
        for km in range(ROI_SIZE_RANGE_KM[0], ROI_SIZE_RANGE_KM[1] + 1):
            side = km + 2 * pad
            disk = (side * 1000.0) ** 2 / PAN_PIXEL_M2 * DISK_BYTES_PER_PAN_PIXEL / 1024 ** 3
            jobs = min(max(1, cpus // THREADS_PER_DATE_MIN), int(free // disk))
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


def tile_blocks(item):
    """Full-tile mode: a grid of BLOCK_SIZE_KM squares over the scene footprint (clipped to the
    ROI_FILE polygon when set). Small slivers at the edges are merged into the neighbouring block,
    so the whole area is covered. Returns (crs, footprint, target, [{"core", "cell"}]):
    core = part kept in the mosaic, cell = square(s) the block is built from."""
    by_tile, _, _ = scene_info([item])
    area = footprint_of(by_tile)
    if roi_polygon() is not None:
        area = area.intersection(roi_polygon())
    if area.is_empty:
        return None, None, None, []
    with _GEO_LOCK:
        fp = gpd.GeoDataFrame({"id": [1]}, geometry=[footprint_of(by_tile)], crs=4326)
        crs = fp.estimate_utm_crs()
        fp = fp.to_crs(crs).geometry.iloc[0]
        target = gpd.GeoSeries([area], crs=4326).to_crs(crs).iloc[0]
    step = block_size_km() * 1000.0
    x0, y0, x1, y1 = target.bounds
    blocks, slivers = [], []
    for j in range(int(math.ceil((y1 - y0) / step))):
        for i in range(int(math.ceil((x1 - x0) / step))):
            cell = box(x0 + i * step, y1 - (j + 1) * step, x0 + (i + 1) * step, y1 - j * step)
            core = cell.intersection(target)
            if core.area < 1.0:                              # nothing there
                continue
            (slivers if core.area < 0.05 * cell.area else blocks).append({"core": core, "cell": cell})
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
        if not block["core"].within(fp.buffer(-pad)):        # edge block
            products = fill_from_neighbours(item, by_tile, scene_id, name, tclt, work, threads, crs, cell,
                                            core_gdf, products, "Block {}/{}".format(index, total))
        kept = {}
        for kind, path in products.items():
            kept[kind] = os.path.join(dest, "block{:03d}_{}.tif".format(index, kind))
            shutil.move(path, kept[kind])
        log("Block {}/{} done".format(index, total))
        return kept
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


def coverage(path, target, target_crs):
    """Share of the target area that has image data in the mosaic (0 = empty)."""
    with rasterio.open(path) as src:
        with _GEO_LOCK:
            geom = gpd.GeoSeries([target], crs=target_crs).to_crs(src.crs).iloc[0]
        pixel = abs(src.transform.a * src.transform.e)
        geom = geom.buffer(-2 * abs(src.transform.a))      # ignore the outermost 2 pixels (edge rounding)
        if geom.is_empty:
            return 1.0, 0.0
        filled = 0
        for r in range(0, src.height, EXPORT_BLOCK_ROWS):
            n = min(EXPORT_BLOCK_ROWS, src.height - r)
            win = Window(0, r, src.width, n)
            inside = geometry_mask([mapping(geom)], out_shape=(n, src.width), invert=True,
                                   transform=window_transform(win, src.transform))
            filled += int((inside & (src.read(1, window=win) != 0)).sum())
    return min(1.0, filled * pixel / geom.area), max(0.0, geom.area - filled * pixel) / 1e6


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
            products[kind] = mosaic(paths, os.path.join(dest, "mosaic_{}.tif".format(kind)), threads)
    if target is not None and products:
        share, empty_km2 = coverage(next(iter(products.values())), target, target_crs)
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

    log("RESULT: {}".format("ready. Next: python wpm_bdc.py search" if ok else "fix the items above."))
    return ok


def print_scenes(scenes):
    log("{:>3}  {:<10}  {:<7}  {:>4}  {:>5}  {}".format("#", "Date", "Tile", "Days", "Cloud", "ID"))
    for i, s in enumerate(scenes, start=1):
        cloud = "N/A" if s["cloud"] is None else "{:.0f}%".format(float(s["cloud"]))
        log("{:>3}  {:<10}  {:<7}  {:>4}  {:>5}  {}".format(i, s["date"], s["tile"] or "?", s["days"], cloud, s["id"]))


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
        log("No scenes found. Widen the dates or move the ROI.")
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


def select_scenes(scenes):
    if isinstance(SCENE_IDS, str):
        chosen = resolve_selection(SCENE_IDS, scenes)
        log("SCENE_IDS = \"{}\": {} scene(s) selected.".format(SCENE_IDS, len(chosen)))
        return chosen
    if SCENE_IDS:
        by_id = {sc["id"]: sc for sc in scenes}
        missing = [i for i in SCENE_IDS if i not in by_id]
        if missing:
            raise PipelineError("SCENE_IDS not found in the search (check dates/ROI): " + ", ".join(missing))
        return [by_id[i] for i in SCENE_IDS]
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
            if chosen:
                return chosen
        except ValueError as exc:
            print("  Invalid input ({}).".format(exc))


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
    scenes = search_scenes()
    if not scenes:
        raise PipelineError("No scenes found. Widen the dates or move the ROI.")
    chosen = select_scenes(scenes)
    _SELECTED_IDS.clear()
    _SELECTED_IDS.update(sc["id"] for sc in chosen)
    started = time.time()                       # processing time (excludes scene selection)

    # Work units: one per date (ROI mode) or one per block of each scene (full-tile / area mode)
    units, tiles = [], {}
    if PROCESS_ENTIRE_TILE:
        for sc in chosen:
            crs, fp, target, blocks = tile_blocks(sc["item"])
            if not blocks:
                log("{}: outside the ROI_FILE area - skipped".format(sc["id"]))
                continue
            tiles[sc["id"]] = {"item": sc["item"], "dest": new_work_dir("tile_"), "results": [], "total": len(blocks),
                               "target": target, "crs": crs}
            log("{} {}: {} block(s) of {:g} km".format(sc["date"], sc["tile"], len(blocks), block_size_km()))
            pad = min(max(float(ROI_BUFFER_KM), 0.002), 10.0) * 1000.0
            for i, block in enumerate(blocks, start=1):
                units.append({"key": sc["id"], "tag": "{} {} {}/{}".format(sc["date"], sc["tile"], i, len(blocks)),
                              "px": block["cell"].buffer(pad, join_style=2).area / PAN_PIXEL_M2,
                              "run": (lambda t, item=sc["item"], b=(crs, fp, block, tiles[sc["id"]]["dest"], i, len(blocks)):
                                      process_block(item, tclt, t, *b))})
        if not units:
            raise PipelineError("No selected scene intersects the ROI_FILE area.")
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
        return unit["run"](threads)

    def run_finish(key):
        tile = tiles[key]
        _TLS.tag, _TLS.log_key = key, key
        try:
            return finish_tile(tile["item"], tile["results"], tile["dest"], max(1, cpus // 2), tile["target"], tile["crs"])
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
                        if isinstance(result, dict) and result.get("retry") and not unit.get("retried"):
                            with log_key(unit["key"]):
                                log("[{}] will be retried once more: {}".format(unit["tag"], result["error"]))
                            unit = dict(unit, retried=True)
                            pending[retrier.submit(run_unit, unit)] = unit
                            continue
                        tile = tiles[unit["key"]]
                        tile["results"].append(result)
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
    except KeyboardInterrupt:
        log("Interrupted - stopping TCLT and cleaning temporary files...")
        stop_everything()
        executor.shutdown(wait=False, cancel_futures=True)
        retrier.shutdown(wait=False, cancel_futures=True)
        finisher.shutdown(wait=False, cancel_futures=True)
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
    parser.add_argument("action", nargs="?", default=DEFAULT_ACTION, choices=["check", "search", "process"])
    args, _ = parser.parse_known_args([a for a in argv if not a.startswith("-f") and not a.startswith("--f=")])
    CANCEL.clear()
    if args.action == "process":
        start_logs()
    try:
        return _run_action(args.action)
    finally:
        close_logs()
        cleanup_temp(remove_thumbnails=args.action == "process")


def _run_action(action):
    try:
        if action == "check":
            return 0 if cmd_check() else 1
        if action == "search":
            cmd_search()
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
