"""STUB of the shared data repo: here a plain directory named by QNX_DBSYNC_REPO. Do not change."""
import os, shutil


def configured(d):
    return bool(os.environ.get("QNX_DBSYNC_REPO"))


def need_repo(d):
    return os.environ["QNX_DBSYNC_REPO"]


def pair_name(d):
    return "shared"


def fetch_rebase(rd):
    pass


def git_commit_push(rd, paths, msg):
    pass


def git(rd, *a):
    pass


def push_git(rd):
    pass


def copy_tree(src, dst):
    if not src or not os.path.isdir(src):
        return 0
    shutil.copytree(src, dst, dirs_exist_ok=True)
    return sum(len(f) for _, _, f in os.walk(src))
