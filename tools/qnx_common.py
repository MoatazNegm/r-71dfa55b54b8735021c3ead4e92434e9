"""STUB (see CONTRACT.md). Do not change."""
import json, os, re, time, fcntl

CODE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")


class Refused(Exception):
    def __init__(self, code, detail=""):
        super().__init__(code + (": " + detail if detail else ""))
        self.code, self.detail = code, detail


def now():
    return int(time.time())


def read_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def write_json(path, obj, mode=0o600):
    tmp = "%s.tmp.%d" % (path, os.getpid())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
    os.replace(tmp, path)


class Locked:
    def __init__(self, path):
        self.p = path + ".lock"

    def __enter__(self):
        self.f = open(self.p, "w")
        fcntl.flock(self.f, fcntl.LOCK_EX)
        return self

    def __exit__(self, *a):
        self.f.close()


def seal(key, kind, data, cid):
    """A "signed" envelope. key is the sender's public name (stand-in for a signature)."""
    return {"kind": kind, "cid": cid, "sig": key, "data": json.loads(json.dumps(data))}


def open_env(env, pub, kind=None, cid=None):
    if not isinstance(env, dict) or env.get("sig") != pub:
        raise Refused("bad_sig")
    if kind and env.get("kind") != kind:
        raise Refused("bad_kind")
    if cid is not None and env.get("cid") != cid:
        raise Refused("bad_cid")
    return env["data"]
