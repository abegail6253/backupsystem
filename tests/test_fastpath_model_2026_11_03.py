"""Model test: the changed-files fast path must give the same snapshot as a full scan.

Random file operations are applied to a real folder.  After each batch the
snapshot is rebuilt two ways - a full walk, and the fast path fed with the paths
the watcher would report (add/modify/delete -> path; rename -> old AND new path;
deleted/renamed folder -> one row per file) - and the results must match.
"""
import os
import random
import shutil

import pytest

import backup_engine as be


def _full(root):
    return be.build_snapshot(str(root))


def _view(snap):
    return {k: v["size"] for k, v in snap.items()}


def _files(root):
    out = []
    for r, _d, fs in os.walk(root):
        out += [os.path.join(r, f) for f in fs]
    return out


def _dirs(root):
    out = []
    for r, ds, _f in os.walk(root):
        out += [os.path.join(r, d) for d in ds]
    return out


def _apply_ops(root, rnd, changed):
    """Apply a few random operations; append the paths the watcher would report."""
    for _ in range(rnd.randint(1, 5)):
        op = rnd.choice(["add", "add", "modify", "delete", "rename", "rmdir", "mvdir", "mkdir"])
        files, dirs = _files(root), _dirs(root)
        if op == "add":
            d = rnd.choice([root] + dirs)
            p = os.path.join(d, f"n{rnd.randint(0, 999)}.txt")
            if os.path.exists(p):
                continue
            with open(p, "w") as f:
                f.write("x" * rnd.randint(1, 50))
            changed.append(p)
        elif op == "modify" and files:
            p = rnd.choice(files)
            with open(p, "a") as f:
                f.write("more")
            changed.append(p)
        elif op == "delete" and files:
            p = rnd.choice(files)
            os.remove(p)
            changed.append(p)
        elif op == "rename" and files:
            p = rnd.choice(files)
            q = os.path.join(os.path.dirname(p), f"r{rnd.randint(0, 999)}.txt")
            if os.path.exists(q):
                continue
            os.rename(p, q)
            changed += [p, q]
        elif op == "mkdir":
            p = os.path.join(rnd.choice([root] + dirs), f"d{rnd.randint(0, 99)}")
            os.makedirs(p, exist_ok=True)
        elif op == "rmdir" and dirs:
            d = rnd.choice(dirs)
            changed += _files(d)              # handler: one deleted row per file
            shutil.rmtree(d)
        elif op == "mvdir" and dirs:
            d = rnd.choice(dirs)
            new = os.path.join(root, f"m{rnd.randint(0, 99)}")
            if os.path.exists(new) or new.startswith(d + os.sep):
                continue
            olds = _files(d)
            os.rename(d, new)
            for o in olds:                    # handler: renamed row per file
                changed += [o, os.path.join(new, os.path.relpath(o, d))]


@pytest.mark.parametrize("seed", range(40))
def test_fast_path_equals_full_scan(tmp_path, seed):
    rnd = random.Random(seed)
    root = tmp_path / "src"
    root.mkdir()
    for i in range(6):
        sub = root / f"s{i % 3}"
        sub.mkdir(exist_ok=True)
        (sub / f"f{i}.txt").write_text("a" * (i + 1))
    previous = _full(root)
    for _round in range(4):
        changed = []
        _apply_ops(str(root), rnd, changed)
        fast = be.build_snapshot(str(root), previous=previous, changed_paths=changed or None)
        full = _full(root)
        assert _view(fast) == _view(full), f"seed={seed} round={_round}"
        previous = full


@pytest.mark.skipif(os.name == "nt", reason="needs a case-sensitive file system")
def test_fast_path_sibling_differing_only_in_case_is_outside_root(tmp_path):
    root = tmp_path / "Src"
    other = tmp_path / "src"
    root.mkdir()
    other.mkdir()
    (root / "a.txt").write_text("a")
    (other / "a.txt").write_text("other")
    # A path below the SIBLING must not be mapped onto the root's own a.txt.
    assert be._fast_path_changes(root, [str(other / "a.txt")]) is None
    assert be._fast_path_changes(root, [str(root / "a.txt")]) == {"a.txt"}


def _random_snapshot(rnd):
    return {f"d{rnd.randint(0, 3)}/f{i}": {"hash": rnd.choice(["h1", "h2"]),
                                           "size": rnd.randint(1, 5), "mtime": 1.0}
            for i in range(rnd.randint(0, 8))}


@pytest.mark.parametrize("seed", range(30))
def test_diff_snapshots_applied_to_old_gives_new(seed):
    rnd = random.Random(seed)
    old, new = _random_snapshot(rnd), _random_snapshot(rnd)
    rebuilt = dict(old)
    for ch in be.diff_snapshots(old, new, max_deletes=10_000):
        if ch["type"] == "deleted":
            del rebuilt[ch["path"]]
        else:
            rebuilt[ch["path"]] = new[ch["path"]]
    assert {k: v["hash"] for k, v in rebuilt.items()} == {k: v["hash"] for k, v in new.items()}
