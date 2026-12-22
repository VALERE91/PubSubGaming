#!/usr/bin/env python3
"""Runs the experiment's test cases on the testbed, unattended, and keeps everything.

    campaign.py check  [-c campaign.toml]             is this machine ready?
    campaign.py plan   [-c campaign.toml]             the runs, and how long they take
    campaign.py start  DIR [-c campaign.toml]         run in the background (survives logout)
    campaign.py watch  DIR                            live dashboard (q leaves, runs go on)
    campaign.py status DIR [--json]                   the same, once, as text
    campaign.py stop   DIR [--now]                    stop after the current run, or at once
    campaign.py export DIR                            rebuild results.jsonl and results.csv

`start` on an existing DIR resumes it: finished runs are kept, an interrupted one starts over,
runs that failed for good are tried again. The plan is frozen in DIR when it is created.
A run is one w3.sh. It is killed when it takes too long or its processes fall silent, and tried
again up to `retries` times; the campaign then goes on without it.

What DIR holds is described in arena/README.md. Only the Python standard library is used.
"""

import argparse
import csv
import fcntl
import hashlib
import json
import os
import platform
import random
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import tomllib
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
SCHEMA = 1

DEFAULTS = {
    "sets": ["sweep", "sessions", "scale", "io", "vm", "bytes"],
    "reps": 10,
    "seed": 1,
    "warmup": 5,
    "duration": 20,
    "idle": 10,
    "cooldown": 3,
    "retries": 2,
    "max_failures_in_a_row": 5,
    "stall_s": 30,
    "margin_s": 60,
    "sample_s": 1.0,
    "game": "--npcs 200 --state-bytes 64",
    "batch_send": True,
    "worker_threads": 1,
    "io_threads": 1,
    "pin": {"broker": "", "servers": "", "snapshot": "", "bots": ""},
    "paths": {"bin": "", "arena_bin": "", "w3": ""},
    "clients": {"listen": "127.0.0.1", "ssh": "", "bin": "./arena-bots"},
    "vm": {"tap": "", "addr": "10.0.5.3/24", "gw": "10.0.5.1", "smp": 2},
    "set": {},
}


# ------------------------------------------------------------------------------- the plan


def case(set_, label, cond, sessions, players=50, **kw):
    """One configuration. `label` names the condition in results: it is what differs."""
    c = {
        "set": set_, "label": label, "cond": cond, "sessions": sessions, "players": players,
        "props": 0, "compare": "per-client", "vm": "", "stamp": True,
    } | kw
    c["id"] = f"{set_}/{label}-k{sessions}-n{players}-p{c['props']}"
    return c


def set_sweep(o):
    """Total cost against an engine's change-detection cost (H6)."""
    return [
        case("sweep", label, cond, k, props=p, compare=cmp)
        for k in o.get("sessions", [1, 4, 8])
        for p in o.get("props", [0, 256, 1024, 2048, 4096])
        for label, cond, cmp in
        [("S", "S", "per-client"), ("Sh", "S", "shared"), ("PD", "PD", "per-client")]
    ]


def set_sessions(o):
    """W3: one broker for K sessions against K snapshot servers (H2, H3)."""
    return [
        case("sessions", cond, cond, k)
        for k in o.get("sessions", [1, 2, 4, 8, 16])
        for cond in ["S", "P", "PD"]
    ]


def set_scale(o):
    """W1: players in one session (H1, H4). No NPCs, so the entities are the players."""
    game = o.get("game", "--state-bytes 64")
    return [
        case("scale", cond, cond, 1, n, game=game)
        for n in o.get("players", [50, 100, 200, 400])
        for cond in ["S", "S0", "P", "PD"]
    ]


def set_io(o):
    """Batched sends on and off, for both sides (H7)."""
    return [
        case("io", f"{cond}-{'batch' if b else 'plain'}", cond, k, batch_send=b)
        for k in o.get("sessions", [1, 4, 16])
        for cond in ["S", "PD"]
        for b in [False, True]
    ]


def set_vm(o):
    """The same broker on bare metal, in a Linux VM and on Hermit (H8), and S beside them.
    Hermit cannot batch sends, so the Linux brokers run both ways."""
    variants = [
        ("bare-plain", "bare", False), ("bare-batch", "bare", True),
        ("linux-plain", "linux", False), ("linux-batch", "linux", True),
        ("hermit", "hermit", False),
    ]
    out = []
    for k in o.get("sessions", [1, 4, 8]):
        out += [case("vm", label, "PD", k, vm=vm, batch_send=b) for label, vm, b in variants]
        out.append(case("vm", "S-batch", "S", k, batch_send=True))
    return out


def set_bytes(o):
    """Bandwidth without the 8-byte time stamps, which cost P more than S."""
    return [case("bytes", c, c, k, stamp=False) for k in o.get("sessions", [1, 4])
            for c in ["S", "S0", "P", "PD"]]


def set_gate(o):
    """An hour on the unikernel, and the bare-metal reference (experiment.md, item 7)."""
    vm = o.get("vm", "hermit")
    return [
        case("gate", "reference", "PD", 4, vm="bare", batch_send=False, game="",
             duration=o.get("reference_s", 120)),
        case("gate", vm, "PD", 4, vm=vm, batch_send=False, game="", duration=o.get("duration", 3600)),
    ]


SETS = {
    "sweep": set_sweep, "sessions": set_sessions, "scale": set_scale, "io": set_io,
    "vm": set_vm, "bytes": set_bytes, "gate": set_gate,
}
SET_REPS = {"gate": 1, "bytes": 3}


def load_config(path):
    cfg = json.loads(json.dumps(DEFAULTS))
    user = tomllib.loads(Path(path).read_text()) if path else {}
    for key, value in user.items():
        if key not in cfg:
            sys.exit(f"{path}: unknown key {key!r}")
        if isinstance(cfg[key], dict) and key != "set":
            unknown = set(value) - set(cfg[key])
            if unknown:
                sys.exit(f"{path}: unknown key in [{key}]: {', '.join(sorted(unknown))}")
            cfg[key] |= value
        else:
            cfg[key] = value
    for name in [*cfg["sets"], *cfg["set"]]:
        if name not in SETS:
            sys.exit(f"unknown set {name!r}: {', '.join(SETS)}")
    return cfg


def expand(cfg):
    """Every run, in order: a repetition of everything before the next one, each in its own
    random order, so drift over the hours does not favour a condition."""
    rng = random.Random(cfg["seed"])
    cases = []
    for name in cfg["sets"]:
        options = cfg["set"].get(name, {})
        reps = options.get("reps", min(cfg["reps"], SET_REPS.get(name, cfg["reps"])))
        for c in SETS[name](options):
            for key in ("warmup", "duration", "idle", "game", "batch_send"):
                c.setdefault(key, options.get(key, cfg[key]))
            cases.append((c, reps))
    runs = []
    for rep in range(1, max((r for _, r in cases), default=0) + 1):
        batch = [c | {"rep": rep, "run": f"{c['id']}/r{rep:02}"} for c, r in cases if rep <= r]
        rng.shuffle(batch)
        runs += batch
    return runs


def expected_s(cfg, run):
    # Starting the processes, connecting, and writing the summary.
    overhead = 5 + 0.3 * run["sessions"] + (4 if run["vm"] in ("linux", "hermit") else 0)
    return run["idle"] + run["warmup"] + run["duration"] + overhead + cfg["cooldown"]


def w3_command(cfg, run, out):
    """The command and the environment it adds."""
    paths, clients, vm = cfg["paths"], cfg["clients"], cfg["vm"]
    batch = run["batch_send"]
    toml = [f"worker_threads = {cfg['worker_threads']}", f"io_threads = {cfg['io_threads']}"]
    if batch:
        toml.append("batch_send = true")
    snap = f"--io-threads {cfg['io_threads']} --compare {run['compare']}"
    snapshot = run["cond"] in ("S", "S0")
    env = {
        "WARMUP": str(run["warmup"]), "DURATION": str(run["duration"]), "IDLE": str(run["idle"]),
        "GAME_ARGS": f"{run['game']} --props {run['props']}".strip(),
        "SNAP_ARGS": snap + (" --batch-send" if batch else ""),
        "BROKER_TOML": "\\n".join(toml), "BROKER_VM": run["vm"],
        "PIN_BROKER": cfg["pin"]["broker"], "PIN_BOTS": cfg["pin"]["bots"],
        "PIN_SERVERS": cfg["pin"]["snapshot" if snapshot else "servers"],
        "LISTEN": clients["listen"],
    }
    if run["stamp"]:
        env["STAMP"] = "1"
    for name, value in [("BIN", paths["bin"]), ("ARENA_BIN", paths["arena_bin"])]:
        if value:
            env[name] = str(Path(value).expanduser().resolve())
    if clients["ssh"]:
        env |= {"BOTS_SSH": clients["ssh"], "BOTS_BIN": clients["bin"]}
    if run["vm"] in ("linux", "hermit"):
        env["VM_SMP"] = str(vm["smp"])
        if vm["tap"]:
            env |= {"VM_TAP": vm["tap"], "VM_ADDR": vm["addr"], "VM_GW": vm["gw"]}
    w3 = paths["w3"] or str(HERE / "w3.sh")
    return [w3, run["cond"], str(run["sessions"]), str(run["players"]), str(out)], env


# --------------------------------------------------------------------- files and the machine


def read(path, default=None):
    try:
        return Path(path).read_text(errors="replace").strip()
    except OSError:
        return default


def write_atomic(path, text):
    """The file is either the old or the new one, also after a power cut."""
    path = Path(path)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def dump(value):
    return json.dumps(value, separators=(",", ":"))


def command_output(*cmd, timeout=15):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
        return r.stdout.strip() if r.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def binaries(cfg, runs):
    """The programs the runs use, by role."""
    bin_ = Path(cfg["paths"]["bin"] or REPO / "bin").expanduser()
    arena = Path(cfg["paths"]["arena_bin"] or HERE / "target/release").expanduser()
    work = REPO / "unikernel/work"
    vms = {r["vm"] for r in runs}
    out = {}
    if any(r["cond"] in ("P", "PD") for r in runs):
        out["arena-server"] = bin_ / "arena-server"
        if "" in {r["vm"] for r in runs if r["cond"] in ("P", "PD")}:
            out["pubsub-server"] = bin_ / "pubsub-server"
    if any(r["cond"] in ("S", "S0") for r in runs):
        out["arena-snapshot-server"] = arena / "arena-snapshot-server"
    if not cfg["clients"]["ssh"]:
        out["arena-bots"] = arena / "arena-bots"
    if vms & {"bare", "linux"}:
        out["broker-linux"] = work / "kernel/target/x86_64-unknown-linux-gnu/release/broker"
    if "linux" in vms:
        out["vm-kernel"] = work / "linux/bzImage"
        out["vm-initramfs"] = work / "linux/initramfs.cpio"
    if "hermit" in vms:
        out["hermit-image"] = work / "kernel/target/x86_64-unknown-hermit/release/broker"
        out["hermit-loader"] = work / "kernel/loader/target/release/hermit-loader-x86_64-multiboot"
    return out


def fingerprint(cfg, runs):
    """What the results depend on besides the plan."""
    programs = {}
    for name, path in binaries(cfg, runs).items():
        try:
            programs[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            programs[name] = None
    clients = cfg["clients"]
    if clients["ssh"]:
        got = command_output("ssh", "-o", "BatchMode=yes", clients["ssh"], f"sha256sum {clients['bin']}")
        programs["arena-bots"] = got.split()[0] if got else None
    programs["w3.sh"] = hashlib.sha256((HERE / "w3.sh").read_bytes()).hexdigest()
    return programs


def environment(cfg, runs):
    cpu = Path("/sys/devices/system/cpu")
    vulnerabilities = cpu / "vulnerabilities"
    model = re.search(r"model name\s*: (.*)", read("/proc/cpuinfo", ""))
    return {
        "unix_ms": now_ms(),
        "host": {
            "system": platform.platform(), "machine": platform.machine(),
            "cpu": model[1] if model else command_output("sysctl", "-n", "machdep.cpu.brand_string"),
            "cpus": os.cpu_count(), "cmdline": read("/proc/cmdline"),
            "governor": read(cpu / "cpu0/cpufreq/scaling_governor"),
            "min_khz": read(cpu / "cpu0/cpufreq/scaling_min_freq"),
            "max_khz": read(cpu / "cpu0/cpufreq/scaling_max_freq"),
            "boost": read(cpu / "cpufreq/boost"), "smt": read(cpu / "smt/control"),
            "isolated": read(cpu / "isolated"),
            "mitigations": {f.name: read(f) for f in sorted(vulnerabilities.glob("*"))},
            "memory": read("/proc/meminfo", "").split("\n")[0], "uptime": read("/proc/uptime"),
            "sysctl": {k: read("/proc/sys/" + k.replace(".", "/")) for k in
                       ("net.core.rmem_max", "net.core.wmem_max", "net.core.netdev_max_backlog")},
        },
        "programs_sha256": fingerprint(cfg, runs),
        "git": {
            "commit": command_output("git", "-C", str(REPO), "rev-parse", "HEAD"),
            "changes": command_output("git", "-C", str(REPO), "status", "--porcelain"),
            "yaps": next(iter(re.findall(r'YAPS\.git", rev = "(\w+)"', read(REPO / "Cargo.toml", ""))), None),
        },
        "qemu": (command_output("qemu-system-x86_64", "--version") or "").split("\n")[0] or None,
        "python": sys.version.split()[0],
        "sizes": {"clk_tck": os.sysconf("SC_CLK_TCK"), "page": os.sysconf("SC_PAGE_SIZE")},
    }


def now_ms():
    return time.time_ns() // 1_000_000


def check(cfg, runs):
    """(level, text) findings; a "fail" keeps a campaign from starting."""
    found = []

    def add(ok, good, bad, level="fail"):
        found.append(("ok", good) if ok else (level, bad))

    linux = sys.platform == "linux"
    add(linux, "Linux", "not Linux: no energy, no per-process samples; a test, not data", "warn")
    for tool in ["bash", "jq", "perl", "awk"]:
        add(shutil.which(tool), tool, f"{tool} is not installed")
    for name, path in binaries(cfg, runs).items():
        add(path.exists(), f"{name}: {path}", f"{name} is missing: {path}")
        if linux and path.exists() and os.access(path, os.X_OK):
            missing = re.findall(r"(\S+) => not found", command_output("ldd", str(path)) or "")
            if missing:
                found.append(("fail", f"{name} needs libraries: {', '.join(missing)}"))
    if not cfg["paths"]["bin"]:
        # cargo install notes the commit it built.
        pinned = re.search(r'YAPS\.git", rev = "(\w+)"', read(REPO / "Cargo.toml", ""))
        built = read(REPO / ".crates.toml", "")
        stale = [n for n in ("pubsub-server", "arena-3d")
                 if pinned and not re.search(rf'"{n} .*{pinned[1]}', built)]
        add(not stale, "bin/ is built from the pinned YAPS", "bin/ is not the pinned YAPS: run ./build-lib.sh")
    if not cfg["paths"]["arena_bin"]:
        newest = max(f.stat().st_mtime for f in [HERE / "Cargo.lock", *HERE.glob("src/**/*.rs")])
        old = [n for n, path in binaries(cfg, runs).items()
               if path.parent == HERE / "target/release" and path.exists() and path.stat().st_mtime < newest]
        add(not old, "arena/target is up to date",
            f"{', '.join(old)} older than the source: cargo build --release in arena/")
    vms = {r["vm"] for r in runs} & {"linux", "hermit"}
    if vms:
        add(shutil.which("qemu-system-x86_64"), "QEMU", "qemu-system-x86_64 is not installed")
        add(os.access("/dev/kvm", os.W_OK), "KVM", "/dev/kvm is not writable: VMs would be emulated")
        tap = cfg["vm"]["tap"]
        add(tap, f"VM network: {tap}", "vm.tap is not set: QEMU would do the networking", "warn")
        if tap:
            add(Path("/sys/class/net", tap).exists(), f"{tap} exists", f"no network device {tap}")
            add(os.access("/dev/vhost-net", os.W_OK), "vhost-net", "/dev/vhost-net is not writable")
    pins = [p for p in cfg["pin"].values() if p]
    if pins:
        add(shutil.which("taskset"), "taskset", "taskset is not installed")
    if linux:
        zones = [z for z in Path("/sys/class/powercap").glob("intel-rapl:*") if z.name.count(":") == 1]
        add(zones and all(os.access(z / "energy_uj", os.R_OK) for z in zones), "energy counters",
            "energy counters are not readable: sudo chmod a+r /sys/class/powercap/intel-rapl:*/energy_uj",
            "warn")
        cpu = Path("/sys/devices/system/cpu")
        governor, boost = read(cpu / "cpu0/cpufreq/scaling_governor"), read(cpu / "cpufreq/boost")
        smt = read(cpu / "smt/control")
        add(governor == "performance", "governor: performance", f"CPU governor is {governor}", "warn")
        add(boost == "0", "boost is off", f"CPU boost is {boost}: clocks vary with load", "warn")
        add(smt != "on", "SMT is off", "SMT is on: threads share cores", "warn")
        add(pins, f"pinned: {cfg['pin']}", "nothing is pinned to cores", "warn")
        load = os.getloadavg()[0]
        add(load < 0.5, f"idle (load {load:.2f})", f"the machine is busy (load {load:.2f})", "warn")
    for port in [4433, *range(4440, 4440 + max((r["sessions"] for r in runs), default=1))]:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            try:
                s.bind((cfg["clients"]["listen"], port))
            except OSError as e:
                found.append(("fail", f"UDP {cfg['clients']['listen']}:{port}: {e.strerror}"))
    # A run keeps about 0.5 MB for one session, and more with sessions and seconds.
    need = sum(0.4 + 0.25 * r["sessions"] + 0.01 * r["duration"] for r in runs) / 1000
    free = shutil.disk_usage(REPO).free / 1e9
    add(free > 2 * need, f"disk: about {need:.1f} GB needed, {free:.0f} GB free", f"disk: about {need:.1f} GB needed, only {free:.0f} GB free")
    ssh = cfg["clients"]["ssh"]
    if ssh:
        before = time.time()
        got = command_output("ssh", "-o", "BatchMode=yes", ssh, f"date +%s.%N; test -x {cfg['clients']['bin']} && echo bots")
        after = time.time()
        add(got, f"ssh {ssh}", f"ssh {ssh} does not work without a password")
        if got:
            add("bots" in got, "arena-bots on the client", f"no {cfg['clients']['bin']} on {ssh}")
            offset = float(got.split()[0]) - (before + after) / 2
            add(abs(offset) < 0.0005 + (after - before) / 2, f"clocks agree within {after - before:.3f} s",
                f"the client's clock is {offset * 1000:+.1f} ms off: staleness is wrong", "warn")
    else:
        found.append(("warn", "clients run on this machine: host CPU and energy include them"))
    return found


# ------------------------------------------------------------------------------ one sample


def stat_fields(text):
    """A /proc/.../stat line from the state on (field 3), past a name that may hold spaces."""
    return text.rpartition(") ")[2].split()


def sample(pids):
    """Raw kernel counters, cumulative: metrics are differences between two samples."""
    s = {"unix_ms": now_ms()}
    stat = read("/proc/stat")
    if stat is None:
        return s
    s["cpu"] = {}
    for line in stat.split("\n"):
        name, *values = line.split()
        if name.startswith("cpu"):
            s["cpu"][name] = [int(v) for v in values]
        elif name == "ctxt":
            s["context_switches"] = int(values[0])
        elif name in ("intr", "softirq"):
            s[name + "s"] = int(values[0])
    s["softirq_by_cpu"] = {
        line.split(":")[0].strip(): [int(v) for v in line.split(":")[1].split()]
        for line in read("/proc/softirqs", "").split("\n")[1:] if "NET" in line
    }
    s["khz"] = [int(read(p, 0)) for p in sorted(
        Path("/sys/devices/system/cpu").glob("cpu[0-9]*/cpufreq/scaling_cur_freq"),
        key=lambda p: int(re.sub(r"\D", "", p.parts[-3])))]
    s["energy_uj"] = {
        z.name: int(e) for z in Path("/sys/class/powercap").glob("intel-rapl:*")
        if (e := read(z / "energy_uj"))}
    s["temp_mc"] = {
        f"{read(d / 'name')}/{t.name}": int(v) for d in Path("/sys/class/hwmon").glob("hwmon*")
        if read(d / "name") in ("k10temp", "coretemp", "zenpower")
        for t in d.glob("temp*_input") if (v := read(t))}
    s["net"] = {
        line.split(":")[0].strip(): [int(v) for v in line.split(":")[1].split()]
        for line in read("/proc/net/dev", "").split("\n")[2:] if ":" in line}
    udp = [line.split() for line in read("/proc/net/snmp", "").split("\n") if line.startswith("Udp:")]
    if len(udp) == 2:
        s["udp"] = dict(zip(udp[0][1:], map(int, udp[1][1:])))
    s["load"] = read("/proc/loadavg")
    s["mem_available_kb"] = int(re.search(r"MemAvailable:\s*(\d+)", read("/proc/meminfo", "MemAvailable: 0"))[1])
    s["processes"] = {}
    for role, ids in pids.items():
        for i, pid in enumerate(ids):
            p = Path("/proc", str(pid))
            text = read(p / "stat")
            if not text:
                continue
            f = stat_fields(text)
            status = read(p / "status", "")
            s["processes"][f"{role}-{i}"] = {
                "pid": pid, "utime": int(f[11]), "stime": int(f[12]), "guest": int(f[40]),
                "minflt": int(f[7]), "majflt": int(f[9]), "rss_pages": int(f[21]),
                "switches": [int(v) for v in re.findall(r"voluntary_ctxt_switches:\s*(\d+)", status)],
                # name, utime, stime of every thread
                "threads": {
                    t.name: [t_text.partition("(")[2].rpartition(")")[0], *map(int, stat_fields(t_text)[11:13])]
                    for t in (p / "task").glob("*") if (t_text := read(t / "stat"))},
            }
    return s


def live(a, b):
    """What the dashboard shows, from two samples."""
    if "cpu" not in a or "cpu" not in b:
        return {}
    dt = max((b["unix_ms"] - a["unix_ms"]) / 1000, 1e-3)
    tck = os.sysconf("SC_CLK_TCK")

    def busy(s, name):
        v = s["cpu"][name]
        return v[0] + v[1] + v[2] + v[5] + v[6] + v[7]

    def cores(role):
        used = [p["utime"] + p["stime"] - a["processes"][n]["utime"] - a["processes"][n]["stime"]
                for n, p in b["processes"].items() if n.startswith(role) and n in a["processes"]]
        return round(sum(used) / tck / dt, 2) if used else None

    joules = [(b["energy_uj"][z] - e) / 1e6 for z, e in a["energy_uj"].items()
              if z.count(":") == 1 and b["energy_uj"].get(z, 0) >= e]
    return {
        "cpus": [round(min((busy(b, n) - busy(a, n)) / tck / dt, 1), 2) for n in b["cpu"] if n != "cpu" and n in a["cpu"]],
        "watts": round(sum(joules) / dt, 1) if joules else None,
        "mhz": round(max(b["khz"]) / 1000) if b["khz"] else None,
        "temp_c": round(max(b["temp_mc"].values()) / 1000) if b["temp_mc"] else None,
        "broker": cores("broker"), "servers": cores("servers"), "bots": cores("bots"),
        "udp_errors": b.get("udp", {}).get("RcvbufErrors", 0) - a.get("udp", {}).get("RcvbufErrors", 0),
    }


# ------------------------------------------------------------------------------ the runner


class Interrupted(Exception):
    """The campaign is being stopped: the current run does not count."""


class Runner:
    def __init__(self, dir_):
        self.dir = Path(dir_)
        frozen = json.loads((self.dir / "campaign.json").read_text())
        self.cfg, self.runs = frozen["config"], frozen["runs"]
        self.child = None
        self.stop_now = False
        self.env_id = None
        self.recent, self.failed = [], {}
        self.done = {}
        self.ratios = []
        self.started_ms = now_ms()
        self.current = None
        self.problems = []
        self.status = "running"

    def event(self, kind, **data):
        line = {"unix_ms": now_ms(), "event": kind} | data
        with open(self.dir / "events.jsonl", "a") as f:
            f.write(dump(line) + "\n")
        print(time.strftime("%F %T"), kind, " ".join(f"{k}={v}" for k, v in data.items()), flush=True)

    def result_of(self, run):
        """The result of a finished run, if it has one."""
        try:
            return json.loads((self.dir / "runs" / run["run"] / "result.json").read_text())
        except (OSError, ValueError):
            return None

    def requested(self, name):
        return (self.dir / "control" / name).exists()

    # ------------------------------------------------------------------------------ state

    def eta_s(self):
        left = [r for r in self.runs if r["run"] not in self.done and r["run"] not in self.failed]
        ratio = statistics.median(self.ratios[-50:]) if self.ratios else 1
        eta = sum(expected_s(self.cfg, r) for r in left) * ratio
        if self.current:
            eta -= min((now_ms() - self.current["started_ms"]) / 1000, self.current["expected_s"])
        return max(0, round(eta))

    def save_state(self):
        sets = {}
        for r in self.runs:
            s = sets.setdefault(r["set"], {"total": 0, "done": 0, "failed": 0})
            s["total"] += 1
            s["done"] += r["run"] in self.done
            s["failed"] += r["run"] in self.failed
        write_atomic(self.dir / "state.json", dump({
            "schema": SCHEMA, "updated_ms": now_ms(), "pid": os.getpid(), "status": self.status,
            "started_ms": self.started_ms, "total": len(self.runs), "done": len(self.done),
            "failed": self.failed, "eta_s": self.eta_s(), "sets": sets, "current": self.current,
            "recent": self.recent[-30:], "problems": self.problems,
            "stopping": self.requested("stop"),
        }))

    # ---------------------------------------------------------------------------- one run

    def kill_group(self, pgid):
        """Ends every process of a run. They share a process group, started by us."""
        for sig, wait in [(signal.SIGTERM, 8), (signal.SIGKILL, 5)]:
            try:
                os.killpg(pgid, sig)
            except (ProcessLookupError, PermissionError):
                return
            end = time.monotonic() + wait
            while time.monotonic() < end:
                if self.child:
                    self.child.poll()
                try:
                    os.killpg(pgid, 0)
                except (ProcessLookupError, PermissionError):
                    return
                time.sleep(0.1)

    def clean_up_after_crash(self):
        """If the last runner died, its run may still be going."""
        old = read(self.dir / "running.json")
        if old:
            old = json.loads(old)
            command = command_output("ps", "-o", "command=", "-g", str(old["pgid"])) \
                if sys.platform == "linux" else command_output("ps", "-o", "command=", "-p", str(old["pgid"]))
            # A process id can be reused: only kill what looks like a run.
            if command and re.search(r"w3\.sh|arena-(server|bots|snapshot)|pubsub-server|qemu-system|/broker ", command):
                self.event("killing_leftovers", run=old["run"], pgid=old["pgid"])
                self.kill_group(old["pgid"])
            (self.dir / "running.json").unlink(missing_ok=True)

    def attempt(self, run, number):
        out = self.dir / "runs" / run["run"] / f"attempt-{number}"
        if out.exists():
            shutil.rmtree(out)  # an interrupted attempt of the same number
        out.mkdir(parents=True)
        command, env = w3_command(self.cfg, run, out)
        expected = expected_s(self.cfg, run)
        self.current = {
            "run": run["run"], "attempt": number, "started_ms": now_ms(), "expected_s": expected,
            "phase": "start", "live": {}, "warmup": run["warmup"], "duration": run["duration"],
        }
        self.save_state()
        started, t0 = now_ms(), time.monotonic()
        with open(out / "run.log", "w") as log:
            self.child = subprocess.Popen(command, env=os.environ | env, stdout=log, stderr=log,
                                          stdin=subprocess.DEVNULL, start_new_session=True)
        write_atomic(self.dir / "running.json", dump({"run": run["run"], "pgid": self.child.pid}))
        try:
            problem = self.follow(run, out, t0, expected)
        finally:
            self.kill_group(self.child.pid)
            exit_code = self.child.wait()
            self.child = None
            (self.dir / "running.json").unlink(missing_ok=True)
        if not problem and exit_code != 0:
            last = read(out / "run.log", "").split("\n")[-1].strip()
            problem = f"w3.sh exited with {exit_code}" + (f": {last[:300]}" if last else "")
        return self.collect(run, number, out, command, env, started, exit_code, problem)

    def follow(self, run, out, t0, expected):
        """Samples until the run ends. Returns why it was killed, if it was."""
        deadline = expected + self.cfg["margin_s"]
        # Silence is only suspicious once something writes: not while measuring idle.
        stall = self.cfg["stall_s"]
        last, phase_since, phase = None, time.monotonic(), "start"
        with open(out / "samples.jsonl", "w") as samples:
            while self.child.poll() is None:
                if self.stop_now or self.requested("stop-now"):
                    raise Interrupted
                if self.requested("skip"):
                    (self.dir / "control/skip").unlink(missing_ok=True)
                    return "skipped by the user"
                new = read(out / "phase", "start")
                if new != phase:
                    phase, phase_since = new, time.monotonic()
                    self.current |= {"phase": phase, "phase_ms": now_ms()}
                pids = json.loads(read(out / "pids.json") or "{}")
                s = sample(pids) | {"phase": phase}
                samples.write(dump(s) + "\n")
                samples.flush()
                if last:
                    self.current["live"] = live(last, s)
                last = s
                self.save_state()
                if time.monotonic() - t0 > deadline:
                    return f"stuck: still in phase {phase} after {deadline:.0f} s"
                if phase in ("warmup", "measure"):
                    logs = [f.stat().st_mtime for f in out.glob("server-*.log")]
                    oldest = min(logs, default=None)
                    if time.monotonic() - phase_since > stall and oldest and time.time() - oldest > stall:
                        return f"stuck: a game server has said nothing for {stall} s"
                try:
                    self.child.wait(self.cfg["sample_s"])
                except subprocess.TimeoutExpired:
                    pass
        return None

    def collect(self, run, number, out, command, env, started, exit_code, problem):
        """Everything known about an attempt, in one JSON object."""

        def load(path):
            try:
                return json.loads(path.read_text())
            except (OSError, ValueError):
                return None

        summary = load(out / "summary.json")
        if not problem and not summary:
            problem = "no summary.json"
        reports = []
        for log in sorted(out.glob("server-*.log")):
            for line in read(log, "").split("\n"):
                if line.startswith("{"):
                    try:
                        reports.append({"server": int(log.stem.split("-")[1])} | json.loads(line))
                    except ValueError:
                        pass  # cut off when the server was killed
        bots = [b for f in sorted(out.glob("bots-*.json")) if (b := load(f))]
        result = {
            "schema": SCHEMA, "run": run["run"], "status": "failed" if problem else "ok",
            "problem": problem, "attempt": number, "case": run, "environment": self.env_id,
            "started_unix_ms": started, "ended_unix_ms": now_ms(), "exit_code": exit_code,
            "command": command, "env": env, "summary": summary,
            "window": None if problem else window(out, summary),
            "bots": bots, "server_reports": reports,
            "log_tail": read(out / "run.log", "")[-2000:] if problem else None,
        }
        result["warnings"] = [] if problem else quality(result)
        write_atomic(out / "result.json", dump(result))
        return result

    # ------------------------------------------------------------------------- everything

    def go(self, force):
        self.lock = lock = open(self.dir / "lock", "w")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            sys.exit("this campaign is already running")
        (self.dir / "control").mkdir(exist_ok=True)
        for f in (self.dir / "control").iterdir():
            f.unlink()

        def on_signal(*_):
            self.stop_now = True

        signal.signal(signal.SIGTERM, on_signal)
        signal.signal(signal.SIGINT, on_signal)
        self.clean_up_after_crash()

        problems = [text for level, text in check(self.cfg, self.runs) if level == "fail"]
        env = environment(self.cfg, self.runs)
        first = read(self.dir / "environments/1.json")
        if first:
            old = json.loads(first)["programs_sha256"]
            changed = [n for n, h in env["programs_sha256"].items() if old.get(n) != h]
            if changed:
                problems.append(f"changed since the campaign began: {', '.join(changed)}; "
                                "start a new campaign, so its results stay comparable")
        if problems and not force:
            self.status = "refused"
            self.problems = problems
            self.save_state()
            sys.exit("not starting (--force overrides):\n  " + "\n  ".join(problems))
        (self.dir / "environments").mkdir(exist_ok=True)
        self.env_id = len(list((self.dir / "environments").glob("*.json"))) + 1
        write_atomic(self.dir / f"environments/{self.env_id}.json", json.dumps(env, indent=1))

        for run in self.runs:
            if (old := self.result_of(run)) and old["status"] == "ok":
                self.done[run["run"]] = True
        export(self.dir)
        self.event("started", total=len(self.runs), done=len(self.done), environment=self.env_id,
                   forced=problems or None)
        in_a_row = 0
        try:
            for run in self.runs:
                if run["run"] in self.done:
                    continue
                self.one(run)
                in_a_row = in_a_row + 1 if run["run"] in self.failed else 0
                if in_a_row >= self.cfg["max_failures_in_a_row"]:
                    # Not bad luck: something is broken, and the rest would fail the same way.
                    self.problems = [f"{in_a_row} runs in a row failed for good: fix the cause, then start again"]
                    raise Interrupted
                if self.requested("stop"):
                    raise Interrupted
            self.status = "finished"
        except Interrupted:
            self.status = "stopped"
        except BaseException as e:
            self.status = "crashed"
            self.event("crashed", error=repr(e))
            raise
        finally:
            self.current = None
            self.save_state()
        export(self.dir)
        self.event(self.status, done=len(self.done), failed=len(self.failed))

    def one(self, run):
        dir_ = self.dir / "runs" / run["run"]
        # Attempts of earlier starts stay on disk; numbers go on from them.
        first = 1 + max((int(p.parent.name.split("-")[1]) for p in dir_.glob("attempt-*/result.json")), default=0)
        for number in range(first, first + 1 + self.cfg["retries"]):
            self.event("run", run=run["run"], attempt=number)
            result = self.attempt(run, number)
            s = result["summary"] or {}
            took = (result["ended_unix_ms"] - result["started_unix_ms"]) / 1000
            self.recent.append({
                "run": run["run"], "attempt": number, "status": result["status"],
                "problem": result["problem"], "took_s": round(took, 1), "ended_ms": now_ms(),
                "cores": s.get("cores"), "host": (result["window"] or {}).get("busy_cores"),
                "watts": (result["window"] or {}).get("package_w"), "delivered": s.get("delivered"),
                "p99": (s.get("staleness_ms") or {}).get("p99"), "warnings": result["warnings"],
            })
            if result["status"] == "ok":
                write_atomic(dir_ / "result.json", dump(result))
                with open(self.dir / "results.jsonl", "a") as f:
                    f.write(dump(result) + "\n")
                self.done[run["run"]] = True
                self.ratios.append((took + self.cfg["cooldown"]) / expected_s(self.cfg, run))
                self.event("ok", run=run["run"], warnings=result["warnings"] or None)
                self.pause()
                return
            self.event("failed", run=run["run"], attempt=number, problem=result["problem"])
            if result["problem"] == "skipped by the user":
                break
            self.pause()
        self.failed[run["run"]] = result["problem"]

    def pause(self):
        end = time.monotonic() + self.cfg["cooldown"]
        self.current = None
        self.save_state()
        while time.monotonic() < end:
            if self.stop_now or self.requested("stop-now"):
                raise Interrupted
            time.sleep(0.1)


def window(out, summary):
    """Host and process figures over the measured window, from the samples nearest its edges."""
    t0, t1 = summary["window_unix_ms"]
    inside = []
    for line in read(out / "samples.jsonl", "").split("\n"):
        if line and (s := json.loads(line)) and "cpu" in s and t0 <= s["unix_ms"] <= t1:
            inside.append(s)
    if len(inside) < 2:
        return None
    a, b = inside[0], inside[-1]
    dt, tck = (b["unix_ms"] - a["unix_ms"]) / 1000, os.sysconf("SC_CLK_TCK")
    names = ["user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal", "guest", "guest_nice"]
    cpu = {n: dict(zip(names, (round((y - x) / tck / dt, 4) for x, y in zip(a["cpu"][n], v))))
           for n, v in b["cpu"].items() if n in a["cpu"]}
    # Between neighbouring samples, so a counter that wraps loses one interval at most.
    joules = 0
    for x, y in zip(inside, inside[1:]):
        joules += sum(max(0, y["energy_uj"].get(z, 0) - e) for z, e in x["energy_uj"].items() if z.count(":") == 1)
    total = cpu["cpu"]
    return {
        "seconds": dt, "samples": len(inside),
        "busy_cores": round(sum(total[k] for k in ("user", "nice", "system", "irq", "softirq", "steal")), 4),
        "cores_by_cpu": cpu,
        "package_w": round(joules / 1e6 / dt, 3) if a["energy_uj"] else None,
        "khz_mean": [round(statistics.mean(k)) for k in zip(*(s["khz"] for s in inside))],
        "temp_mc_max": max((v for s in inside for v in s["temp_mc"].values()), default=None),
        "process_cores": {
            n: {k: round((p[k] - a["processes"][n][k]) / tck / dt, 4) for k in ("utime", "stime", "guest")}
            for n, p in b["processes"].items() if n in a["processes"]},
        "udp": {k: v - a["udp"].get(k, 0) for k, v in b.get("udp", {}).items()} if "udp" in a else None,
        "context_switches_per_s": round((b["context_switches"] - a["context_switches"]) / dt),
    }


def quality(result):
    """Reasons to look twice at a run that finished."""
    s, w, bots, run = result["summary"], result["window"], result["bots"], result["case"]
    out = []
    if s["disconnects"]:
        out.append(f"{s['disconnects']} disconnects")
    if len(bots) != run["sessions"]:
        out.append(f"{len(bots)} bot reports for {run['sessions']} sessions")
    if s["delivered"] < 0.97:
        out.append(f"delivered {s['delivered']:.1%}")
    inputs = min(b["per_bot_per_s"]["inputs_sent"] / b["scenario"]["tick_hz"] for b in bots)
    if inputs < 0.98:
        out.append(f"bots overloaded: {inputs:.0%} of their inputs sent")
    t0, t1 = s["window_unix_ms"]
    ticks = [r["ticks"] for r in result["server_reports"] if t0 + 2000 <= r["unix_ms"] <= t1]
    if ticks and statistics.mean(ticks) < 59:
        out.append(f"game servers overloaded: {statistics.mean(ticks) / 2:.1f} ticks/s")
    if w:
        for name, p in w["process_cores"].items():
            limit = result["env"].get("PIN_" + {"broker": "BROKER", "servers": "SERVERS", "bots": "BOTS"}[name.split("-")[0]], "")
            if limit and p["utime"] + p["stime"] > 0.95 * len(cpu_list(limit)):
                out.append(f"{name} fills its cores")
        if w["udp"] and w["udp"].get("RcvbufErrors"):
            out.append(f"{w['udp']['RcvbufErrors']} UDP packets dropped by full sockets")
    return out


def cpu_list(text):
    cpus = set()
    for part in text.split(","):
        a, _, b = part.partition("-")
        cpus |= set(range(int(a), int(b or a) + 1))
    return cpus


# ------------------------------------------------------------------------------ the results


def flat(result):
    """The main figures of a run, as one table row."""
    c, s, w = result["case"], result["summary"], result["window"] or {}
    stale, frame, host = s.get("staleness_ms") or {}, s.get("frame_us") or {}, s["host"]
    idle = host.get("idle") or {}
    return {
        "run": result["run"], "set": c["set"], "label": c["label"], "cond": c["cond"],
        "vm": c["vm"], "sessions": c["sessions"], "players": c["players"], "props": c["props"],
        "compare": c["compare"], "batch_send": c["batch_send"], "stamp": c["stamp"], "rep": c["rep"],
        "attempt": result["attempt"], "environment": result["environment"],
        "started_unix_ms": result["started_unix_ms"], "window_s": s["window_s"],
        "broker_cores": s["cpu_s"]["broker"] / s["window_s"],
        "servers_cores": s["cpu_s"]["servers"] / s["window_s"], "process_cores": s["cores"],
        "host_busy_cores": host["busy_s"] / s["window_s"] if host["busy_s"] is not None else None,
        "host_idle_cores": idle["busy_s"] / idle["s"] if idle.get("busy_s") is not None else None,
        "bots_on_host": host["bots_on_host"],
        "package_w": host["energy_j"] / s["window_s"] if host["energy_j"] is not None else None,
        "idle_w": idle["energy_j"] / idle["s"] if idle.get("energy_j") is not None else None,
        "net_w": host["net_w"],
        "bytes_per_bot_s": s["per_bot_per_s"]["udp_rx_bytes"],
        "packets_per_bot_s": s["per_bot_per_s"]["udp_rx_packets"],
        "states_per_bot_s": s["per_bot_per_s"]["states"], "delivered": s["delivered"],
        "visible_players": s["mean_visible_players"], "visible_npcs": s["mean_visible_npcs"],
        "staleness_p50_ms": stale.get("p50"), "staleness_p99_ms": stale.get("p99"),
        "staleness_max_ms": stale.get("max"), "sim_us": frame.get("sim"),
        "replication_us": frame.get("replication"), "compare_us": frame.get("compare"),
        "pairs_per_tick": frame.get("pairs"), "disconnects": s["disconnects"],
        "temp_mc_max": w.get("temp_mc_max"), "warnings": "; ".join(result["warnings"]),
    }


def export(dir_):
    """Rebuilds results.jsonl (everything) and results.csv (main figures) from the runs."""
    dir_ = Path(dir_)
    order = [r["run"] for r in json.loads((dir_ / "campaign.json").read_text())["runs"]]
    rows = []
    tmp = dir_ / "results.jsonl.tmp"
    with open(tmp, "w") as f:
        for run in order:
            text = read(dir_ / "runs" / run / "result.json")
            if text:
                f.write(text + "\n")
                rows.append(flat(json.loads(text)))
    os.replace(tmp, dir_ / "results.jsonl")
    if rows:
        with open(dir_ / "results.csv", "w", newline="") as f:
            table = csv.DictWriter(f, rows[0])
            table.writeheader()
            table.writerows(rows)
    return len(rows)


# --------------------------------------------------------------------------- the dashboard


def clock(seconds):
    m, s = divmod(int(max(0, seconds)), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02}:{s:02}"


def bar(part, width):
    n = round(max(0, min(1, part)) * width)
    return "█" * n + "░" * (width - n)


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def number(v, form="{:.2f}", none="-"):
    return none if v is None else form.format(v)


def screen(dir_, width=100):
    """The dashboard as (style, text) lines."""
    text = read(Path(dir_) / "state.json")
    if not text:
        return [("bad", f"{dir_}: not started")]
    s = json.loads(text)
    running = s["status"] == "running" and alive(s["pid"])
    status = s["status"] if running or s["status"] != "running" else "died"
    note = {
        "running": "stopping after this run" if s["stopping"] else "running",
        "died": "THE RUNNER DIED: resume with `campaign.py start`",
        "stopped": "stopped: resume with `campaign.py start`",
        "crashed": "CRASHED: see runner.log, then `campaign.py start`",
        "refused": "REFUSED TO START: see below",
        "finished": "finished",
    }[status]
    style = "good" if status in ("running", "finished") else "bad"
    out = [("title", f" {Path(dir_).name}"), (style, f" {note}"), ("", "")]
    settled = s["done"] + len(s["failed"])
    out.append(("", f" {bar(settled / max(1, s['total']), 40)} {s['done']}/{s['total']} done"
                    + (f", {len(s['failed'])} failed" if s["failed"] else "")
                    + (f"   left {clock(s['eta_s'])}   ends {time.strftime('%a %H:%M', time.localtime(time.time() + s['eta_s']))}"
                       if running else "")))
    for name, p in s["sets"].items():
        out.append(("", f"   {name:<10} {bar((p['done'] + p['failed']) / p['total'], 24)} {p['done']:>4}/{p['total']}"
                        + (f"  {p['failed']} failed" if p["failed"] else "")))
    out.append(("", ""))
    c = s["current"]
    out += [("bad", f"   {p}") for p in s["problems"]]
    if c and running:
        t = (now_ms() - c["started_ms"]) / 1000
        attempt = f"  (attempt {c['attempt']})" if c["attempt"] > 1 else ""
        out.append(("title", f" now: {c['run']}{attempt}"))
        out.append(("", f"   {bar(t / c['expected_s'], 40)} {c['phase']:<8} {t:.0f} of ~{c['expected_s']:.0f} s"))
        v = c["live"]
        if v:
            out.append(("", f"   cores   broker {number(v['broker'])}   servers {number(v['servers'])}   bots {number(v['bots'])}"))
            out.append(("", f"   host    {number(v['watts'], '{:.1f}')} W   {number(v['mhz'], '{}')} MHz   {number(v['temp_c'], '{}')} °C"
                            f"   UDP drops {v['udp_errors']}"))
            out.append(("", "   by cpu  " + " ".join(f"{i}:{x:4.0%}" for i, x in enumerate(v["cpus"]))))
    out.append(("", ""))
    out.append(("title", f" {'last runs':<44}{'cores':>7}{'host':>7}{'W':>7}{'deliv.':>8}{'p99 ms':>8}"))
    for r in reversed(s["recent"][-12:]):
        name = r["run"] + (f" #{r['attempt']}" if r["attempt"] > 1 else "")
        if r["status"] == "ok":
            line = (f" {name:<44}{number(r['cores']):>7}{number(r['host']):>7}{number(r['watts'], '{:.1f}'):>7}"
                    f"{number(r['delivered'], '{:.1%}'):>8}{number(r['p99'], '{:.1f}'):>8}")
            out.append(("warn" if r["warnings"] else "", line))
            out += [("warn", f"     ! {w}") for w in r["warnings"]]
        else:
            out.append(("bad", f" {name:<44} {r['problem']}"))
    if s["failed"]:
        out += [("", ""), ("bad", f" failed for good ({len(s['failed'])}), tried again on the next start:")]
        out += [("bad", f"   {run}: {why}") for run, why in list(s["failed"].items())[-6:]]
    return [(st, line[:width]) for st, line in out]


def watch(dir_):
    import curses

    def loop(win):
        curses.curs_set(0)
        curses.use_default_colors()
        styles = {"": 0, "title": curses.A_BOLD}
        for i, (name, color) in enumerate([("good", curses.COLOR_GREEN), ("warn", curses.COLOR_YELLOW), ("bad", curses.COLOR_RED)], 1):
            curses.init_pair(i, color, -1)
            styles[name] = curses.color_pair(i)
        win.timeout(500)
        ask = None
        while True:
            height, width = win.getmaxyx()
            win.erase()
            for y, (style, line) in enumerate(screen(dir_, width - 1)[: height - 2]):
                win.addstr(y, 0, line, styles[style])
            keys = " q leave (runs go on)   s stop after this run   x stop now   k skip this run"
            win.addstr(height - 1, 0, (f" {ask[1]}? y/n" if ask else keys)[: width - 1], curses.A_REVERSE)
            win.refresh()
            key = win.getch()
            if ask:
                if key == ord("y"):
                    control(dir_, ask[0])
                if key != -1:
                    ask = None
            elif key == ord("q"):
                return
            elif key in (ord("s"), ord("x"), ord("k")):
                ask = {"s": ("stop", "stop after this run"), "x": ("stop-now", "stop now, losing this run"),
                       "k": ("skip", "give up on this run")}[chr(key)]

    os.environ.setdefault("ESCDELAY", "25")
    curses.wrapper(loop)


def control(dir_, name):
    (Path(dir_) / "control").mkdir(exist_ok=True)
    (Path(dir_) / "control" / name).touch()


# -------------------------------------------------------------------------------- commands


def show_check(cfg, runs):
    marks = {"ok": "  ok  ", "warn": " WARN ", "fail": " FAIL "}
    found = check(cfg, runs)
    for level, text in found:
        print(f"[{marks[level]}] {text}")
    return not any(level == "fail" for level, _ in found)


def show_plan(cfg, runs):
    for name in cfg["sets"]:
        of = [r for r in runs if r["set"] == name]
        hours = sum(expected_s(cfg, r) for r in of) / 3600
        print(f"{name:<10} {len({r['id'] for r in of}):>4} configurations {len(of):>5} runs {hours:6.1f} h   "
              f"{' '.join(SETS[name].__doc__.split())}")
    print(f"{'total':<30} {len(runs):>5} runs {sum(expected_s(cfg, r) for r in runs) / 3600:6.1f} h")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ["check", "plan", "start", "run", "watch", "status", "stop", "export"]:
        p = sub.add_parser(name)
        if name in ("check", "plan", "start", "run"):
            p.add_argument("-c", "--config", help="TOML file (campaign.example.toml)")
        if name not in ("check", "plan"):
            p.add_argument("dir", type=lambda d: Path(d).resolve())
        if name in ("start", "run"):
            p.add_argument("--force", action="store_true", help="start in spite of failed checks")
        if name == "plan":
            p.add_argument("--runs", action="store_true", help="list every run")
        if name == "status":
            p.add_argument("--json", action="store_true")
        if name == "stop":
            p.add_argument("--now", action="store_true", help="kill the current run")
    a = parser.parse_args()

    if a.command in ("check", "plan"):
        cfg = load_config(a.config)
        runs = expand(cfg)
        if a.command == "check":
            sys.exit(0 if show_check(cfg, runs) else 1)
        show_plan(cfg, runs)
        if a.runs:
            print("\n".join(r["run"] for r in runs))
    elif a.command in ("start", "run"):
        frozen = a.dir / "campaign.json"
        if not frozen.exists():
            cfg = load_config(a.config)
            a.dir.mkdir(parents=True, exist_ok=True)
            write_atomic(frozen, json.dumps({"schema": SCHEMA, "config": cfg, "runs": expand(cfg)}, indent=1))
        elif a.config and load_config(a.config) != json.loads(frozen.read_text())["config"]:
            sys.exit(f"{a.dir} was created with another configuration: use a new folder for this one")
        if a.command == "run":
            Runner(a.dir).go(a.force)
            return
        before = read(a.dir / "state.json")
        with open(a.dir / "runner.log", "a") as log:
            child = subprocess.Popen(
                [sys.executable, __file__, "run", str(a.dir), *(["--force"] if a.force else [])],
                stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
        while child.poll() is None and read(a.dir / "state.json") == before:
            time.sleep(0.2)
        time.sleep(0.5)
        if child.poll():
            sys.exit(f"it did not start:\n{read(a.dir / 'runner.log', '')[-1500:]}")
        print(f"running in the background. Follow it with:\n  {sys.argv[0]} watch {a.dir}")
    elif a.command == "watch":
        watch(a.dir)
    elif a.command == "status":
        print(read(a.dir / "state.json", "{}") if a.json else "\n".join(line for _, line in screen(a.dir)))
    elif a.command == "stop":
        control(a.dir, "stop-now" if a.now else "stop")
        print("stopping now" if a.now else "stopping after the current run")
    elif a.command == "export":
        print(f"{export(a.dir)} runs in {a.dir}/results.jsonl and results.csv")


if __name__ == "__main__":
    main()
