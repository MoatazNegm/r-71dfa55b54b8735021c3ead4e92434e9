"""STUB of the node's records (see CONTRACT.md). Do not change."""
import os
from qnx_common import read_json, write_json


class Bad(Exception):
    code = "bad"


def connect(d):
    return os.path.join(os.path.abspath(d), "records.json")


def add_event(c, kind, agent=None, cd=None, note=None):
    rows = read_json(c, [])
    rows.append({"kind": kind, "agent": agent, "code": cd, "note": note})
    write_json(c, rows)


def events(d):
    return read_json(connect(d), [])


def seat_of(d):
    return (read_json(os.path.join(d, "seat.json")) or {}).get("seat")


def meta_get(c, key, default=None):
    return default


def stage_busy(helpers_dir, stage):
    """Tests make a node busy by replacing this function."""
    return False


def slicer_queue(c, helpers_dir, d):
    return [], bool((read_json(os.path.join(d, "seat.json")) or {}).get("busy"))
