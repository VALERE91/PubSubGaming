#!/usr/bin/env python3
"""Tests campaign.py with a stand-in for w3.sh. Usage: arena/campaign_test.py"""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.dont_write_bytecode = True
import campaign  # noqa: E402

# Behaves by its --props: 1 goes silent, 2 fails the first time, 3 never ends, 4 always fails.
FAKE = r"""#!/bin/bash
out=$4; mkdir -p "$out"; cd "$out" || exit 1
props=${GAME_ARGS##*--props }
sleep 300 & child=$!
trap 'kill $child 2>/dev/null' EXIT
echo $child >child
say() { echo "{\"unix_ms\": $(date +%s)000, \"ticks\": 60}" >>server-0.log; }
echo "{\"broker\":[],\"servers\":[$child],\"bots\":[]}" >pids.json
t0=$(date +%s); say; echo measure >phase
case $props in
1) sleep 100 ;;
2) [[ $out == *attempt-1 ]] && { echo "boom"; exit 7; } ;;
3) for _ in $(seq 100); do say; sleep 0.5; done ;;
4) exit 9 ;;
esac
sleep "$DURATION"; say; echo finish >phase
echo '{"per_bot_per_s":{"inputs_sent":30},"scenario":{"tick_hz":30}}' >bots-0.json
cat >summary.json <<E
{"window_unix_ms":[${t0}000,$(date +%s)999],"window_s":$DURATION,"disconnects":0,"delivered":1.0,"cores":0.5,
"cpu_s":{"broker":0.2,"servers":0.3},"staleness_ms":{"p50":1,"p99":2,"max":3},"frame_us":null,
"host":{"busy_s":null,"energy_j":null,"idle":null,"net_w":null,"bots_on_host":true},
"per_bot_per_s":{"udp_rx_bytes":1,"udp_rx_packets":1,"states":1},"mean_visible_players":1,"mean_visible_npcs":0}
E
"""


class Campaign(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        t = Path(self.tmp.name).resolve()
        self.dir = t / "results"
        (t / "bin").mkdir()
        for name in ["pubsub-server", "arena-server", "arena-bots", "arena-snapshot-server"]:
            (t / "bin" / name).write_text(name)
        (t / "w3.sh").write_text(FAKE)
        (t / "w3.sh").chmod(0o755)
        self.t = t

    def config(self, props, duration=1, reps=1, retries=1):
        path = self.t / "c.toml"
        path.write_text(f"""
sets = ["sweep"]
reps = {reps}
idle = 0
warmup = 0
duration = {duration}
cooldown = 0
retries = {retries}
stall_s = 2
margin_s = 1
sample_s = 0.2
paths = {{ bin = "{self.t}/bin", arena_bin = "{self.t}/bin", w3 = "{self.t}/w3.sh" }}
set.sweep = {{ sessions = [1], props = {props} }}
""")
        return str(path)

    def start(self, *args):
        return subprocess.Popen([sys.executable, HERE / "campaign.py", "run", self.dir, *args],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def run_all(self, *args):
        p = self.start(*args)
        out = p.communicate(timeout=120)[0]
        return p.returncode, out

    def state(self):
        return json.loads((self.dir / "state.json").read_text())

    def results(self):
        return [json.loads(line) for line in (self.dir / "results.jsonl").read_text().splitlines()]

    def wait_for(self, what, seconds=20):
        end = time.time() + seconds
        while time.time() < end:
            try:
                if value := what():
                    return value
            except (OSError, ValueError, KeyError, TypeError, StopIteration):
                pass
            time.sleep(0.05)
        self.fail("timed out")

    def assert_dead(self, pid):
        self.wait_for(lambda: not campaign.alive(pid) or "Z" in subprocess.run(
            ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout)

    def test_failures_are_retried_and_do_not_stop_the_rest(self):
        code, out = self.run_all("-c", self.config([0, 2, 4]))
        self.assertEqual(code, 0, out)
        s = self.state()
        self.assertEqual((s["status"], s["done"], len(s["failed"])), ("finished", 6, 3), out)
        by_props = {r["case"]["props"]: r["attempt"] for r in self.results()}
        self.assertEqual(by_props, {0: 1, 2: 2})
        self.assertIn("exited with 9", next(iter(s["failed"].values())))
        first = json.loads((self.dir / "runs/sweep/S-k1-n50-p2/r01/attempt-1/result.json").read_text())
        self.assertEqual((first["status"], first["exit_code"]), ("failed", 7))
        self.assertIn("boom", first["log_tail"])
        self.assertEqual(len((self.dir / "results.csv").read_text().splitlines()), 7)

    def test_stuck_runs_are_killed(self):
        for props, why in [(1, "said nothing"), (3, "still in phase measure")]:
            with self.subTest(props):
                self.dir = self.t / f"stuck-{props}"
                p = self.start("-c", self.config([props], retries=0))
                child = self.wait_for(lambda: int(next(self.dir.glob("runs/**/child")).read_text()))
                self.wait_for(lambda: self.state()["failed"], 30)
                self.assertIn(why, next(iter(self.state()["failed"].values())))
                self.assert_dead(child)
                p.send_signal(signal.SIGTERM)
                p.communicate(timeout=30)

    def test_resume_after_the_runner_is_killed(self):
        cfg = self.config([0], duration=2, reps=2)
        p = self.start("-c", cfg)
        self.wait_for(lambda: self.state()["done"] >= 1)
        child = self.wait_for(lambda: self.state()["current"]["phase"] == "measure" and int(
            (self.dir / "runs" / self.state()["current"]["run"] / "attempt-1/child").read_text()))
        os.kill(p.pid, signal.SIGKILL)
        p.communicate()
        self.assertIn("RUNNER DIED", "\n".join(line for _, line in campaign.screen(self.dir)))
        done = len(self.results())
        code, out = self.run_all()
        self.assertEqual(code, 0, out)
        self.assert_dead(child)
        self.assertIn(f"done={done}", out)
        runs = [r["run"] for r in self.results()]
        self.assertEqual((len(runs), len(set(runs))), (6, 6))
        self.assertEqual(runs, [r["run"] for r in json.loads((self.dir / "campaign.json").read_text())["runs"]])
        self.assertEqual({r["attempt"] for r in self.results()}, {1}, "an interrupted run is no failure")

    def test_a_broken_setup_does_not_burn_the_night(self):
        path = self.config([4], reps=4, retries=0)
        code, out = self.run_all("-c", path)
        self.assertEqual(code, 0, out)
        s = self.state()
        self.assertEqual((s["status"], len(s["failed"]), s["total"]), ("stopped", 5, 12))
        self.assertIn("5 runs in a row", s["problems"][0])

    def test_stop_and_skip(self):
        p = self.start("-c", self.config([0], duration=2))
        self.wait_for(lambda: self.state()["current"]["phase"] == "measure")
        self.assertNotEqual(self.run_all()[0], 0, "a second runner is refused")
        campaign.control(self.dir, "skip")
        self.wait_for(lambda: self.state()["failed"])
        campaign.control(self.dir, "stop")
        p.communicate(timeout=30)
        s = self.state()
        self.assertEqual((s["status"], len(s["failed"]), s["done"]), ("stopped", 1, 1))

    def test_changed_programs_are_refused(self):
        self.assertEqual(self.run_all("-c", self.config([0]))[0], 0)
        (self.t / "bin/arena-server").write_text("another build")
        code, out = self.run_all()
        self.assertNotEqual(code, 0)
        self.assertIn("changed since the campaign began: arena-server", out)
        self.assertEqual(self.run_all("--force")[0], 0)

    def test_the_plan_is_interleaved_and_reproducible(self):
        cfg = campaign.load_config(None)
        runs = campaign.expand(cfg)
        self.assertEqual(runs, campaign.expand(cfg))
        self.assertEqual(len({r["run"] for r in runs}), len(runs))
        self.assertEqual([r["rep"] for r in runs], sorted(r["rep"] for r in runs))
        run = next(r for r in runs if r["set"] == "vm" and r["label"] == "hermit")
        command, env = campaign.w3_command(cfg, run, "/out")
        self.assertEqual((command[1], env["BROKER_VM"], "batch" in env["BROKER_TOML"]), ("PD", "hermit", False))
        run = next(r for r in runs if r["label"] == "Sh")
        self.assertIn("--compare shared --batch-send", campaign.w3_command(cfg, run, "/out")[1]["SNAP_ARGS"])

    @unittest.skipUnless(sys.platform == "linux", "/proc")
    def test_samples(self):
        a = campaign.sample({"servers": [os.getpid()]})
        x = 0
        end = time.time() + 0.5
        while time.time() < end:
            x += 1
        b = campaign.sample({"servers": [os.getpid()]})
        v = campaign.live(a, b)
        self.assertGreater(v["servers"], 0.7)
        self.assertEqual(len(v["cpus"]), len(b["cpu"]) - 1)
        self.assertIn(str(os.getpid()), b["processes"]["servers-0"]["threads"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
