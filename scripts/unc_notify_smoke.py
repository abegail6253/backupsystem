"""Windows smoke test for the real-time UNC change-notify thread.

The decision logic is unit-tested off Windows; the ReadDirectoryChangesW /
CancelIoEx calls themselves can only be checked against a real share.

    python scripts/unc_notify_smoke.py \\\\SERVER\\share\\folder [seconds]

While it runs, create / rename / delete files in that folder FROM ANOTHER PC.
It prints every event, the notify status (mode, overflows), and finally how long
stop() took.  Expected: events within ~1 s, mode "realtime", stop in well under 1 s
on an idle share.  A mode of "poll-only" prints the reason.
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import watcher  # noqa: E402


def main(argv) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 2
    path = argv[1]
    seconds = float(argv[2]) if len(argv) > 2 else 60.0

    mgr = watcher.WatcherManager()
    started = mgr._start_unc_notify(
        "smoke", path,
        lambda wid, e: print(f"  EVENT {e['type']:<9} {e['path']}"
                             + (f" -> {e['dest']}" if e.get("dest") else "")),
    )
    print(f"started={started} status={mgr.get_unc_notify_status('smoke')}")
    if not started:
        return 1

    end = time.monotonic() + seconds
    last = None
    while time.monotonic() < end:
        time.sleep(1)
        st = mgr.get_unc_notify_status("smoke")
        if st != last:
            print(f"  STATUS {st}")
            last = st
        if st and st.get("mode") == "poll-only":
            break

    t0 = time.monotonic()
    mgr._stop_unc_notify("smoke")
    dt = time.monotonic() - t0
    alive = [t for t in mgr._unc_notify_threads.values() if t.is_alive()]
    print(f"stop() took {dt:.2f}s; notify thread still alive: {bool(alive)}")
    return 0 if dt < 2.0 and not alive else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
