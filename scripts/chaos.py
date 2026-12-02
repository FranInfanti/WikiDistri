"""
Crashea procesos en puntos concretos del código (fault_tolerance.crash) por grupo:
- Puntos DATA (con timeout): espera hasta --timeout; si no llega al punto, lo tira
  igual (docker kill) y desarma.
- Puntos EOF (timeout=None): arma a los contenedores vivos del grupo (respetando
  min-alive); apenas UNO del grupo llega y crashea, desarma al resto del grupo.

NO los levanta de nuevo: solo los frena (los reinicia el watchdog o a mano).
"""

import argparse
import itertools
import os
import random
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime

GROUPS: dict[str, list[str]] = {
    "readers": [f"word_reader_{i}" for i in range(4)],
    "filters": [f"filter_{i}" for i in range(3)],
    "downloaders": [f"image_downloader_{i}" for i in range(3)],
    "sum_count": [f"sum_count_{i}" for i in range(10)],
    "sum_amount": [f"sum_amount_{i}" for i in range(3)],
    "join_top": [f"join_top_{i}" for i in range(3)],
    "average": [f"average_{i}" for i in range(3)],
    "join_average": [f"join_average_{i}" for i in range(10)],
}

GROUP_POINTS: dict[str, list[str]] = {
    "readers": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_READER", "AFTER_DATA_COMPLETED", "BEFORE_SAVE_EOF",
        "AFTER_SAVE_EOF", "AFTER_EOF_ACK", "BEFORE_EOF_COMPLETED",
        "AFTER_EOF_COMPLETED", "BEFORE_SEND_PREPARE", "AFTER_SEND_PREPARE",
        "BEFORE_SEND_OK", "AFTER_SEND_OK", "BEFORE_COMMITTING_PHASE",
        "AFTER_COMMITTING_PHASE",
    ],
    "filters": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_FILTER", "AFTER_DATA_COMPLETED", "BEFORE_SAVE_EOF",
        "AFTER_SAVE_EOF", "AFTER_EOF_ACK", "BEFORE_EOF_COMPLETED",
        "AFTER_EOF_COMPLETED", "BEFORE_SEND_PREPARE", "AFTER_SEND_PREPARE",
        "BEFORE_SEND_OK", "AFTER_SEND_OK", "BEFORE_COMMITTING_PHASE",
        "AFTER_COMMITTING_PHASE",
    ],
    "downloaders": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_PROCESSED", "AFTER_DATA_COMPLETED", "BEFORE_SAVE_EOF",
        "AFTER_SAVE_EOF", "AFTER_EOF_ACK", "AFTER_STARTING_EOF",
        "BEFORE_SEND_PREPARE", "AFTER_SEND_PREPARE", "BEFORE_SEND_OK",
        "AFTER_SEND_OK", "BEFORE_COMMITTING_PHASE", "AFTER_COMMITTING_PHASE",
    ],
    "sum_count": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_PROCESSED", "BEFORE_SAVE_EOF", "AFTER_SAVE_EOF",
        "AFTER_EOF_ACK", "BEFORE_EOF_COMPLETED", "AFTER_EOF_COMPLETED",
        "AFTER_COMMIT_SENT", "BEFORE_SNAPSHOT", "AFTER_SNAPSHOT",
        "BEFORE_SEND_PREPARE", "AFTER_SEND_PREPARE", "BEFORE_SEND_OK",
        "AFTER_SEND_OK", "BEFORE_COMMITTING_PHASE", "AFTER_COMMITTING_PHASE",
    ],
    "sum_amount": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_READER", "AFTER_DATA_COMPLETED", "BEFORE_SAVE_EOF",
        "AFTER_SAVE_EOF", "AFTER_EOF_ACK", "BEFORE_EOF_COMPLETED",
        "AFTER_EOF_COMPLETED", "AFTER_COMMIT_SENT", "BEFORE_SEND_PREPARE",
        "AFTER_SEND_PREPARE", "BEFORE_SEND_OK", "AFTER_SEND_OK",
        "BEFORE_COMMITTING_PHASE", "AFTER_COMMITTING_PHASE",
    ],
    "join_top": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_PROCESSED", "AFTER_DATA_COMPLETED",
    ],
    "average": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_PROCESSED", "AFTER_DATA_COMPLETED",
    ],
    "join_average": [
        "BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_DATA_ACK",
        "AFTER_DATA_PROCESSED", "AFTER_DATA_COMPLETED",
        "AFTER_AVERAGE_SAVED", "BEFORE_SAVE_EOF", "AFTER_SAVE_EOF",
        "AFTER_EOF_ACK", "AFTER_EOF_ABSORBED", "AFTER_EOF_SENT",
        "AFTER_BUFFERED_SENT",
    ],
}

PROCESS_TO_GROUP: dict[str, str] = {
    proc: group
    for group, members in GROUPS.items()
    for proc in members
}

DEFAULT_PROCESSES = [name for members in GROUPS.values() for name in members]

POINT_TIMEOUTS: dict[str, float | None] = {
    "BEFORE_SAVE_PENDING": 10.0,
    "AFTER_SAVE_PENDING": 10.0,
    "AFTER_DATA_ACK": 10.0,
    "AFTER_DATA_PROCESSED": 10.0,
    "AFTER_DATA_READER": 10.0,
    "AFTER_DATA_FILTER": 10.0,
    "AFTER_DATA_COMPLETED": 15.0,
    "AFTER_AVERAGE_SAVED": 10.0,
    "AFTER_BUFFERED_SENT": 10.0,
    "AFTER_COMMIT_SENT": 10.0,
    "BEFORE_SNAPSHOT": 10.0,
    "AFTER_SNAPSHOT": 10.0,
    "AFTER_STARTING_EOF": None,
    "BEFORE_SAVE_EOF": None,
    "AFTER_SAVE_EOF": None,
    "AFTER_EOF_ACK": None,
    "BEFORE_EOF_COMPLETED": None,
    "AFTER_EOF_COMPLETED": None,
    "AFTER_EOF_SENT": None,
    "AFTER_EOF_ABSORBED": None,
    "BEFORE_SEND_PREPARE": None,
    "AFTER_SEND_PREPARE": None,
    "BEFORE_SEND_OK": None,
    "AFTER_SEND_OK": None,
    "BEFORE_COMMITTING_PHASE": None,
    "AFTER_COMMITTING_PHASE": None,
}

DEFAULT_POINTS = sorted({point for points in GROUP_POINTS.values() for point in points})

def points_for_group(group: str, points: list[str]) -> list[str]:
    allowed = GROUP_POINTS.get(group, [])
    return [point for point in points if point in allowed]

def log(msg: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {msg}", flush=True)

def group_of(name: str) -> str:
    return PROCESS_TO_GROUP.get(name, f"standalone:{name}")


def resolve_processes(items: list[str] | None) -> list[str]:
    if not items:
        return list(DEFAULT_PROCESSES)
    resolved: list[str] = []
    seen: set[str] = set()
    for item in items:
        targets = GROUPS.get(item, [item])
        for target in targets:
            if target not in seen:
                seen.add(target)
                resolved.append(target)
    return resolved

def get_point_timeout(point: str, override_data_timeout: float | None) -> float | None:
    if point in POINT_TIMEOUTS:
        timeout = POINT_TIMEOUTS[point]
    elif "EOF" in point:
        timeout = None
    else:
        timeout = 10.0
    if timeout is not None and override_data_timeout is not None:
        return override_data_timeout
    return timeout

def is_eof_point(point: str, override_data_timeout: float | None) -> bool:
    return get_point_timeout(point, override_data_timeout) is None

def is_running(name: str) -> bool:
    out = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", name],
        capture_output=True,
        text=True,
    )
    return out.returncode == 0 and out.stdout.strip() == "true"

def force_kill_container(name: str) -> bool:
    if not is_running(name):
        return True
    out = subprocess.run(["docker", "kill", name], capture_output=True, text=True)
    if out.returncode != 0:
        log(f"no se pudo matar {name}: {out.stderr.strip()}")
        return False
    return True

def _exec(name: str, script: str, *args: str) -> bool:
    try:
        out = subprocess.run(
            ["docker", "exec", name, "sh", "-c", script, "sh", *args],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except subprocess.TimeoutExpired:
        return False
    return out.returncode == 0

def arm(via: str, control_dir: str, name: str, point: str) -> bool:
    if via == "exec":
        return _exec(
            name,
            'mkdir -p "$1" && echo "$2" > "$1/$3.tmp" && mv "$1/$3.tmp" "$1/$3"',
            control_dir,
            point,
            name,
        )
    os.makedirs(control_dir, exist_ok=True)
    path = os.path.join(control_dir, name)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(point)
    os.replace(tmp, path)
    return True

def disarm(via: str, control_dir: str, name: str) -> None:
    if via == "exec":
        if not is_running(name):
            return
        _exec(name, 'rm -f "$1/$2"', control_dir, name)
        return
    try:
        os.remove(os.path.join(control_dir, name))
    except FileNotFoundError:
        pass

def wait_until_stopped(
    name: str,
    timeout: float | None,
    stop_event: threading.Event,
    should_abort,
    group_done_event: threading.Event | None = None,
) -> tuple[bool, str]:
    """
    Devuelve (stopped, reason):
      - (True, "crashed") si el contenedor dejó de correr antes de abortar/vencer.
      - (False, "timeout") si venció el timeout.
      - (False, "aborted") si se cortó por stop_event, reached_limit o group_done_event.
    """
    deadline = None if timeout is None else time.monotonic() + timeout
    while not stop_event.is_set() and not should_abort():
        if group_done_event is not None and group_done_event.is_set():
            return False, "aborted"
        if not is_running(name):
            return True, "crashed"
        if deadline is not None and time.monotonic() >= deadline:
            return False, "timeout"
        stop_event.wait(0.5)
    return False, "aborted"


class ChaosCoordinator:
    def __init__(
        self,
        via: str,
        control_dir: str,
        max_crashes: int,
        stop_event: threading.Event,
    ):
        self.via = via
        self.control_dir = control_dir
        self.max_crashes = max_crashes
        self.stop_event = stop_event
        self.lock = threading.Lock()
        self.armed_procs: set[str] = set()
        self.eof_groups: dict[str, threading.Event] = {}
        self.threads: list[threading.Thread] = []
        self.crashed = Counter()
        self.forced_kills = Counter()
        self.cancelled = Counter()
        self.total = 0

    def reached_limit(self) -> bool:
        with self.lock:
            return bool(self.max_crashes and self.total >= self.max_crashes)

    def has_eof_in_group(self, grp: str) -> bool:
        with self.lock:
            return grp in self.eof_groups

    def get_or_create_eof_event(self, grp: str) -> threading.Event:
        with self.lock:
            ev = self.eof_groups.get(grp)
            if ev is None:
                ev = threading.Event()
                self.eof_groups[grp] = ev
            return ev

    def busy_procs(self) -> set[str]:
        with self.lock:
            return set(self.armed_procs)

    def try_arm(self, name: str, point: str, is_eof: bool) -> bool:
        grp = group_of(name)
        with self.lock:
            if name in self.armed_procs:
                return False
            if is_eof:
                ev = self.eof_groups.get(grp)
                if ev is not None and ev.is_set():
                    return False
            if point not in GROUP_POINTS.get(grp, []):
                return False
            if not arm(self.via, self.control_dir, name, point):
                return False
            self.armed_procs.add(name)
            if is_eof and grp not in self.eof_groups:
                self.eof_groups[grp] = threading.Event()
            return True

    def release(self, name: str, is_eof: bool) -> None:
        grp = group_of(name)
        with self.lock:
            self.armed_procs.discard(name)
            if is_eof:
                still_waiting = any(
                    t.is_alive()
                    and getattr(t, "_is_eof", False)
                    and getattr(t, "_group", None) == grp
                    for t in self.threads
                )
                if not still_waiting:
                    self.eof_groups.pop(grp, None)

    def _record_crash_and_maybe_stop(self, name: str, point: str, label: str) -> bool:
        should_wake_loop = False
        with self.lock:
            if self.max_crashes and self.total >= self.max_crashes:
                return False
            self.total += 1
            crash_num = self.total
            self.crashed[(name, point)] += 1
            if self.max_crashes and self.total >= self.max_crashes:
                should_wake_loop = True
        log(f"CRASH #{crash_num} [{group_of(name)}]: {name} se detuvo en {point} ({label})")
        if self.via == "volume":
            disarm(self.via, self.control_dir, name)
        if should_wake_loop:
            self.stop_event.set()
        return True

    def spawn_watch(
        self,
        name: str,
        point: str,
        timeout: float | None,
        is_eof: bool,
        group_done_event: threading.Event | None = None,
    ) -> None:
        t = threading.Thread(
            target=self._watch,
            args=(name, point, timeout, is_eof, group_done_event),
            daemon=True,
        )
        t._is_eof = is_eof
        t._group = group_of(name)
        with self.lock:
            self.threads.append(t)
        t.start()

    def _watch(
        self,
        name: str,
        point: str,
        timeout: float | None,
        is_eof: bool,
        group_done_event: threading.Event | None,
    ) -> None:
        grp = group_of(name)
        try:
            stopped, reason = wait_until_stopped(
                name,
                timeout,
                self.stop_event,
                self.reached_limit,
                group_done_event=group_done_event,
            )
            if stopped:
                if is_eof and group_done_event is not None:
                    group_done_event.set()
                self._record_crash_and_maybe_stop(name, point, "en punto")
            elif reason == "timeout" and not is_eof:
                disarm(self.via, self.control_dir, name)
                log(f"timeout ({timeout}s) sin llegar a {point} en [{grp}] {name}; tirando igual")
                if force_kill_container(name):
                    with self.lock:
                        self.forced_kills[(name, point)] += 1
                    self._record_crash_and_maybe_stop(name, point, "forzado por timeout")
            else:
                disarm(self.via, self.control_dir, name)
                with self.lock:
                    self.cancelled[(name, point)] += 1
                log(f"cancelado/desarmado en [{grp}] {name} ({point})")
        finally:
            self.release(name, is_eof)

    def disarm_all_active(self) -> None:
        with self.lock:
            events = list(self.eof_groups.values())
            procs = list(self.armed_procs)
        for ev in events:
            ev.set()
        for proc in procs:
            disarm(self.via, self.control_dir, proc)

    def join_all(self, timeout: float = 3.0) -> None:
        with self.lock:
            threads = list(self.threads)
        for t in threads:
            t.join(timeout=timeout)


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument(
        "--processes",
        nargs="+",
        default=None,
        help=f"grupos ({', '.join(GROUPS)}) o nombres exactos de contenedor",
    )
    ap.add_argument(
        "--points",
        nargs="+",
        default=DEFAULT_POINTS,
        help="puntos de fault_tolerance.crash",
    )
    ap.add_argument(
        "--data-timeout",
        type=float,
        default=None,
        help="si se indica, pisa el timeout por defecto de los puntos DATA",
    )
    ap.add_argument("--interval", type=float, default=10, help="segundos entre rondas")
    ap.add_argument("--jitter", type=float, default=0, help="0..jitter extra por ronda")
    ap.add_argument("--mode", choices=("random", "round-robin"), default="random")
    ap.add_argument("--max-crashes", type=int, default=0, help="0 = sin límite")
    ap.add_argument(
        "--min-alive",
        type=int,
        default=2,
        help="mínimo de contenedores vivos que deben quedar en el grupo tras crashear",
    )
    ap.add_argument("--arm-via", choices=("exec", "volume"), default="exec")
    ap.add_argument("--control-dir", default=None)
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    processes = resolve_processes(args.processes)
    if not processes:
        ap.error("no hay procesos configurados")

    eof_points = [pt for pt in args.points if is_eof_point(pt, args.data_timeout)]
    data_points = [pt for pt in args.points if not is_eof_point(pt, args.data_timeout)]

    via = args.arm_via
    if args.control_dir is None:
        args.control_dir = "/crash_control" if via == "exec" else "./crash_control"

    stop_event = threading.Event()

    def stop(_signum, _frame) -> None:
        stop_event.set()
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)

    rng = random.Random(args.seed)
    rr_procs = itertools.cycle(processes)
    rr_points = itertools.cycle(args.points)
    coord = ChaosCoordinator(via, args.control_dir, args.max_crashes, stop_event)

    log(f"procesos={processes} puntos={args.points} cada {args.interval}s (+0..{args.jitter}s)")
    try:
        while not stop_event.is_set() and not coord.reached_limit():
            delay = args.interval + rng.uniform(0, args.jitter)
            if stop_event.wait(delay):
                break

            if stop_event.is_set() or coord.reached_limit():
                break

            busy = coord.busy_procs()
            alive_by_group: dict[str, list[str]] = {}
            for p in processes:
                if is_running(p):
                    alive_by_group.setdefault(group_of(p), []).append(p)

            total_alive = sum(len(v) for v in alive_by_group.values())
            if total_alive < max(1, args.min_alive):
                log(f"pocos vivos en total ({total_alive}); salteo")
                continue

            point = rng.choice(args.points) if args.mode == "random" else next(rr_points)
            armed_this_round = False

            if is_eof_point(point, args.data_timeout) and eof_points:
                eligible_eof: list[tuple[str, list[str]]] = []
                for grp, members in alive_by_group.items():
                    if len(members) <= args.min_alive:
                        continue
                    if coord.has_eof_in_group(grp):
                        continue
                    if point not in points_for_group(grp, args.points):
                        continue
                    free_members = [m for m in members if m not in busy]
                    if free_members:
                        eligible_eof.append((grp, free_members))

                if eligible_eof:
                    grp, free_members = (
                        rng.choice(eligible_eof)
                        if args.mode == "random"
                        else eligible_eof[0]
                    )
                    group_ev = coord.get_or_create_eof_event(grp)
                    max_to_arm = max(1, len(alive_by_group[grp]) - args.min_alive)
                    targets = (
                        rng.sample(free_members, min(len(free_members), max_to_arm))
                        if args.mode == "random"
                        else free_members[:max_to_arm]
                    )
                    armed_count = 0
                    for name in targets:
                        if coord.try_arm(name, point, is_eof=True):
                            armed_count += 1
                            log(f"armado EOF [{grp}] {name} en {point} (sin timeout)")
                            coord.spawn_watch(
                                name, point, None, is_eof=True, group_done_event=group_ev
                            )
                    armed_this_round = armed_count > 0

            if not armed_this_round:
                compatible_data: list[tuple[str, list[str], list[str]]] = []
                for grp, members in alive_by_group.items():
                    if len(members) <= args.min_alive:
                        continue
                    pool = [m for m in members if m not in busy]
                    if not pool:
                        continue
                    compatible_points = points_for_group(grp, data_points)
                    if compatible_points:
                        compatible_data.append((grp, pool, compatible_points))

                if compatible_data:
                    if args.mode == "random":
                        grp, pool, compatible_points = rng.choice(compatible_data)
                        point = rng.choice(compatible_points)
                        name = rng.choice(pool)
                    else:
                        chosen = None
                        for _ in range(len(processes)):
                            cand = next(rr_procs)
                            c_grp = group_of(cand)
                            for g, pool, c_pts in compatible_data:
                                if g == c_grp and cand in pool:
                                    chosen = (g, pool, c_pts, cand)
                                    break
                            if chosen:
                                break
                        if chosen is None:
                            grp, pool, compatible_points = compatible_data[0]
                            name = pool[0]
                        else:
                            grp, pool, compatible_points, name = chosen
                        point = compatible_points[0]

                    timeout = get_point_timeout(point, args.data_timeout)
                    if coord.try_arm(name, point, is_eof=False):
                        log(f"armado DATA [{grp}] {name} en {point} ({timeout}s)")
                        coord.spawn_watch(name, point, timeout, is_eof=False)
                        armed_this_round = True

            if not armed_this_round:
                log(f"sin candidatos elegibles en esta ronda (punto={point}); salteo")
    except KeyboardInterrupt:
        log("interrumpido")
    finally:
        stop_event.set()
        coord.disarm_all_active()
        coord.join_all(timeout=3.0)

        log(
            f"resumen: {coord.total} crashes "
            f"({sum(coord.forced_kills.values())} forzados por timeout), "
            f"{sum(coord.cancelled.values())} cancelados"
        )
        for (n, pt), c in sorted(coord.crashed.items()):
            log(f"  crash     {n:<16} {pt:<22} x{c}")
        for (n, pt), c in sorted(coord.cancelled.items()):
            log(f"  cancelado {n:<16} {pt:<22} x{c}")

    return 0


if __name__ == "__main__":
    sys.exit(main())