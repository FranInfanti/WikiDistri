"""
Crashea procesos en puntos concretos del código (fault_tolerance.crash) por grupo.
La configuración (grupos, puntos, timeouts, interval, min_alive) está en chaos.toml.

Dos flujos independientes (uno no bloquea al otro):
- Puntos DATA (con timeout en [point_timeouts]): un loop para todos los grupos. Arma un
  punto y espera hasta su timeout; si no llega al punto, lo tira igual (docker kill).
- Puntos EOF (sin timeout): un loop por grupo. Asigna UN punto al grupo y arma a los
  contenedores vivos (respetando min_alive); apenas UNO del grupo llega y crashea,
  desarma al resto del grupo.

Cada vez que cae uno, ese flujo espera `interval` antes de seguir.
NO los levanta de nuevo: solo los frena (los reinicia el watchdog o a mano).
"""

import argparse
import os
import random
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
import tomllib

DEFAULT_CONFIG = Path(__file__).resolve().parents[1] / "config" / "chaos.toml"

INTERVAL: float = 10.0
MIN_ALIVE: int = 2
CONTROL_DIR: str = "/crash_control"
DEFAULT_DATA_TIMEOUT: float = 10.0
GROUPS: dict[str, list[str]] = {}
GROUP_POINTS: dict[str, list[str]] = {}
POINT_TIMEOUTS: dict[str, float | None] = {}
PROCESS_TO_GROUP: dict[str, str] = {}
DEFAULT_PROCESSES: list[str] = []
DEFAULT_POINTS: list[str] = []

def load_config(path: Path) -> None:
    global INTERVAL, MIN_ALIVE, CONTROL_DIR, DEFAULT_DATA_TIMEOUT
    global GROUPS, GROUP_POINTS, POINT_TIMEOUTS
    global PROCESS_TO_GROUP, DEFAULT_PROCESSES, DEFAULT_POINTS

    with open(path, "rb") as f:
        cfg = tomllib.load(f)

    chaos = cfg.get("chaos", {})
    INTERVAL = float(chaos.get("interval", 10.0))
    MIN_ALIVE = int(chaos.get("min_alive", 2))
    CONTROL_DIR = str(chaos.get("control_dir", "/crash_control"))
    DEFAULT_DATA_TIMEOUT = float(chaos.get("default_data_timeout", 10.0))

    missing = [k for k in ("groups", "group_points") if not cfg.get(k)]
    if missing:
        raise SystemExit(
            f"{path}: faltan o están vacías las secciones {missing} "
            f"(secciones encontradas: {list(cfg)})"
        )
    GROUPS = {g: list(ms) for g, ms in cfg["groups"].items()}
    GROUP_POINTS = {g: list(ps) for g, ps in cfg["group_points"].items()}

    timeouts = cfg.get("point_timeouts", {})
    POINT_TIMEOUTS = {
        p: (float(timeouts[p]) if p in timeouts else None)
        for ps in GROUP_POINTS.values()
        for p in ps
    }

    PROCESS_TO_GROUP = {
        proc: group
        for group, members in GROUPS.items()
        for proc in members
    }
    DEFAULT_PROCESSES = [name for members in GROUPS.values() for name in members]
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

def get_point_timeout(point: str) -> float | None:
    timeout = POINT_TIMEOUTS.get(point)
    if timeout is not None and timeout <= 0:
        return DEFAULT_DATA_TIMEOUT
    return timeout

def is_eof_point(point: str) -> bool:
    return get_point_timeout(point) is None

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
        me = threading.current_thread()
        with self.lock:
            self.armed_procs.discard(name)
            if is_eof:
                still_waiting = any(
                    t is not me
                    and t.is_alive()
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
    ) -> threading.Thread:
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
        return t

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


def alive_by_group(processes: list[str]) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for p in processes:
        if is_running(p):
            result.setdefault(group_of(p), []).append(p)
    return result

def data_loop(
    coord: ChaosCoordinator,
    processes: list[str],
    data_points: list[str],
    rng: random.Random,
) -> None:
    """Flujo DATA: todos los grupos, un crash por vez, `interval` después de cada caída."""
    while not coord.stop_event.is_set() and not coord.reached_limit():
        if coord.stop_event.wait(INTERVAL):
            break
        if coord.reached_limit():
            break

        busy = coord.busy_procs()
        compatible_data: list[tuple[str, list[str], list[str]]] = []
        for grp, members in alive_by_group(processes).items():
            if len(members) <= MIN_ALIVE:
                continue
            pool = [m for m in members if m not in busy]
            if not pool:
                continue
            compatible_points = points_for_group(grp, data_points)
            if compatible_points:
                compatible_data.append((grp, pool, compatible_points))

        if not compatible_data:
            log("DATA: sin candidatos elegibles en esta ronda; salteo")
            continue

        grp, pool, compatible_points = rng.choice(compatible_data)
        point = rng.choice(compatible_points)
        name = rng.choice(pool)
        timeout = get_point_timeout(point)
        if coord.try_arm(name, point, is_eof=False):
            log(f"armado DATA [{grp}] {name} en {point} ({timeout}s)")
            # bloquea hasta que cae (en el punto o forzado por timeout)
            coord._watch(name, point, timeout, False, None)


def eof_loop(
    coord: ChaosCoordinator,
    grp: str,
    processes: list[str],
    eof_points: list[str],
    rng: random.Random,
) -> None:
    """Flujo EOF de un grupo: un punto por vez, `interval` después de que cae uno."""
    group_members = [p for p in processes if group_of(p) == grp]
    points = points_for_group(grp, eof_points)
    if not points or not group_members:
        return
    while not coord.stop_event.is_set() and not coord.reached_limit():
        if coord.stop_event.wait(INTERVAL):
            break
        if coord.reached_limit():
            break

        alive = [m for m in group_members if is_running(m)]
        if len(alive) <= MIN_ALIVE:
            continue
        busy = coord.busy_procs()
        free_members = [m for m in alive if m not in busy]
        if not free_members:
            continue

        point = rng.choice(points)
        group_ev = coord.get_or_create_eof_event(grp)
        max_to_arm = max(1, len(alive) - MIN_ALIVE)
        targets = rng.sample(free_members, min(len(free_members), max_to_arm))
        watchers: list[threading.Thread] = []
        for name in targets:
            if coord.try_arm(name, point, is_eof=True):
                log(f"armado EOF [{grp}] {name} en {point} (sin timeout)")
                watchers.append(
                    coord.spawn_watch(name, point, None, is_eof=True, group_done_event=group_ev)
                )

        for t in watchers:
            t.join()


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="archivo TOML")
    ap.add_argument(
        "--processes",
        nargs="+",
        default=None,
        help="grupos o nombres exactos de contenedor (default: todos)",
    )
    ap.add_argument(
        "--points",
        nargs="+",
        default=None,
        help="puntos de fault_tolerance.crash (default: todos los del TOML)",
    )
    ap.add_argument("--max-crashes", type=int, default=0, help="0 = sin límite")
    ap.add_argument("--arm-via", choices=("exec", "volume"), default="exec")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    load_config(args.config)

    processes = resolve_processes(args.processes)
    if not processes:
        ap.error("no hay procesos configurados")
    points = args.points if args.points is not None else DEFAULT_POINTS

    eof_points = [pt for pt in points if is_eof_point(pt)]
    data_points = [pt for pt in points if not is_eof_point(pt)]

    stop_event = threading.Event()

    def stop(_signum, _frame) -> None:
        stop_event.set()
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)

    rng = random.Random(args.seed)
    coord = ChaosCoordinator(args.arm_via, CONTROL_DIR, args.max_crashes, stop_event)

    if not points:
        ap.error(f"no hay puntos: revisá [group_points] en {args.config.resolve()}")
    log(f"config={args.config.resolve()}")
    log(f"procesos={processes} puntos={points} interval={INTERVAL}s min_alive={MIN_ALIVE}")

    loops: list[threading.Thread] = []
    if data_points:
        loops.append(threading.Thread(
            target=data_loop, args=(coord, processes, data_points, rng), daemon=True))
    if eof_points:
        for grp in sorted({group_of(p) for p in processes}):
            loops.append(threading.Thread(
                target=eof_loop, args=(coord, grp, processes, eof_points, rng), daemon=True))
    for t in loops:
        t.start()

    try:
        while not stop_event.wait(0.5):
            pass
    except KeyboardInterrupt:
        log("interrumpido")
    finally:
        stop_event.set()
        coord.disarm_all_active()
        for t in loops:
            t.join(timeout=3.0)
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