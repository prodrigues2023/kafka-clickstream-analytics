#!/usr/bin/env python3
"""Load and failure measurements against the running stack (Milestone 4).

Usage: python3 scripts/load.py sustained|producer|scaling|failures

It stops, kills and reconfigures services of this compose project, and deletes its data. Run it on a
disposable machine. Results are printed as Markdown tables.
"""
import json
import os
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request

CONSOLE = "http://localhost:8080"
GENERATOR = "http://localhost:8090"
TOPIC = "clickstream.events"
KAFKA = "/opt/kafka/bin/"
problems = []


# ---------------------------------------------------------------- plumbing

def http(method, url, body=None, timeout=120):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        text = response.read().decode()
    return json.loads(text) if text.strip().startswith(("{", "[")) else text


def sh(*args, env=None, check=True):
    result = subprocess.run(args, capture_output=True, text=True, env={**os.environ, **(env or {})})
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)}: {result.stderr[-800:]}")
    return result.stdout


def compose(*args, **kwargs):
    return sh("docker", "compose", *args, **kwargs)


def kafka(tool, *args):
    return compose("exec", "-T", "kafka-1", KAFKA + tool, "--bootstrap-server", "localhost:9092", *args)


def clickhouse(sql):
    return compose("exec", "-T", "clickhouse", "clickhouse-client", "--user", "clickstream",
                   "--password", "clickstream", "-q", sql).strip()


def report(title, header, rows, notes=()):
    lines = [f"### {title}", "", "| " + " | ".join(header) + " |", "|" + " --- |" * len(header)]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    lines += [""] + [f"- {note}" for note in notes]
    text = "\n".join(lines)
    print(text, flush=True)
    if os.environ.get("GITHUB_ACTIONS"):
        escaped = text.replace("%", "%25").replace("\r", "").replace("\n", "%0A")
        print(f"::notice title={title}::{escaped}", flush=True)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(text + "\n\n")


def number(value):
    return f"{value:,.0f}"


# ---------------------------------------------------------------- the system under test

def wait_for(url, seconds=180):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return http("GET", url, timeout=20)
        except (urllib.error.URLError, OSError):
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def start_run(rate, scenarios=(), scenario_seconds=3600):
    run = http("POST", GENERATOR + "/api/runs", {"seed": 42, "rate": rate, "workers": 4})["runId"]
    for scenario in scenarios:
        http("POST", GENERATOR + "/api/runs/current/scenarios",
             {"type": scenario, "durationSeconds": scenario_seconds})
    return run


def stop_run():
    http("POST", GENERATOR + "/api/runs/current/stop")


def manifest(run):
    return http("GET", f"{GENERATOR}/api/runs/{run}/manifest")


def acknowledged(run):
    return manifest(run)["acknowledged"]["events"]


def lag():
    """Records the warehouse-writer group has not confirmed, or None if it cannot be read."""
    try:
        partitions = http("GET", CONSOLE + "/api/overview", timeout=30).get("lag")
    except (urllib.error.URLError, OSError):
        return None
    return None if partitions is None else sum(p["lag"] for p in partitions)


def wait_lag_zero(seconds=900):
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        if lag() == 0:
            return time.monotonic() - started
        time.sleep(1)
    raise RuntimeError("the writer did not catch up")


def reconcile(run, label, seconds=900):
    deadline = time.monotonic() + seconds
    result = None
    while time.monotonic() < deadline:
        try:
            result = http("GET", f"{CONSOLE}/api/runs/{run}/reconciliation")
            if result["verdict"] != "PENDING":
                break
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(3)
    verdict = result["verdict"] if result else "NO ANSWER"
    if verdict != "PASS":
        problems.append(f"{label}: {verdict} {json.dumps(result)}")
    return verdict


def cpu_snapshot():
    """CPU per group of containers, as percent of one core."""
    totals = {}
    for line in sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}").split("\n"):
        if not line.startswith("kafka-clickstream-"):
            continue
        name, percent = line.split()
        service = name[len("kafka-clickstream-"):].rsplit("-", 1)[0]
        service = "brokers" if service.startswith("kafka") else service
        totals[service] = totals.get(service, 0) + float(percent.rstrip("%"))
    order = ["generator", "brokers", "writer", "dashboard", "clickhouse"]
    return ", ".join(f"{s} {totals[s]:.0f}" for s in order if s in totals)


def writer_restarts():
    ids = compose("ps", "-a", "-q", "writer").split()
    states = [sh("docker", "inspect", "-f", "{{.RestartCount}} {{.State.OOMKilled}}", i).split() for i in ids]
    return sum(int(count) for count, _ in states), any(oom == "true" for _, oom in states)


def offsets(time_spec):
    out = kafka("kafka-get-offsets.sh", "--topic", TOPIC, "--time", time_spec)
    return {int(p): int(o) for _, p, o in (line.split(":") for line in out.split())}


def reset_topic():
    """Empty events topic with the same settings."""
    kafka("kafka-topics.sh", "--delete", "--topic", TOPIC)
    while TOPIC in kafka("kafka-topics.sh", "--list").split():
        time.sleep(2)
    time.sleep(3)
    compose("run", "--rm", "setup")


def writers(count, env=None):
    if count == 0:
        compose("stop", "writer")
    else:
        compose("up", "-d", "--no-deps", "--scale", f"writer={count}", "writer", env=env)


def hardware():
    cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "?")
    memory = next(int(l.split()[1]) for l in open("/proc/meminfo") if l.startswith("MemTotal"))
    disk = sh("df", "-h", "--output=avail", "/").split()[-1]
    return f"{os.cpu_count()} vCPU ({cpu}), {memory / 1048576:.1f} GiB RAM, {disk} disk free at start"


# ---------------------------------------------------------------- experiments

def one_rate(rate, seconds, label):
    run = start_run(rate)
    time.sleep(10)  # warm-up, not measured
    first, t0 = acknowledged(run), time.monotonic()
    time.sleep(max(0, seconds - 10) / 2)
    cpu = cpu_snapshot()
    time.sleep(max(0, seconds - 10) / 2)
    last, t1 = acknowledged(run), time.monotonic()
    behind = lag()
    stop_run()
    drain = wait_lag_zero()
    delay = clickhouse("SELECT toUInt64(quantile(0.95)(dateDiff('millisecond', occurred_at, ingested_at))) "
                       f"FROM clickstream_events WHERE run_id = '{run}'")
    verdict = reconcile(run, label)
    achieved = (last - first) / (t1 - t0)
    # Delay to the database, not committed offsets: those trail by the 5 s commit interval.
    held = achieved >= 0.95 * rate and int(delay) < 5000
    clickhouse("TRUNCATE TABLE clickstream_events")
    row = [number(rate), number(achieved), "?" if behind is None else number(behind), f"{drain:.0f} s",
           f"{int(delay):,} ms", "yes" if held else "no", verdict, cpu]
    return held, row


RATE_HEADER = ["Requested/s", "Acknowledged/s", "Committed-offset lag at end", "Commits done after stop", "Delay p95",
               "Held", "Reconciliation", "CPU % mid-run"]


def sustained():
    rows, best = [], None
    for rate in (5000, 10000, 20000, 40000, 80000):
        held, row = one_rate(rate, 60, f"rate {rate}")
        rows.append(row)
        report(f"Rate step {rate}", RATE_HEADER, [row])
        if held:
            best = rate
        elif best is not None:
            break
    report("Rate steps, 60 s each, one writer", RATE_HEADER, rows,
           ["Held: at least 95% of the requested rate acknowledged, and delay p95 under 5 s.",
            "Offsets are committed every 5 s, so the lag column includes records already stored."])
    if best:
        _, row = one_rate(best, 300, f"5 minutes at {best}")
        restarts, oom = writer_restarts()
        report("5 minutes at the highest rate that held", RATE_HEADER, [row],
               [f"Writer restarts: {restarts}, out of memory: {oom}"])


def producer():
    """Producer settings, alone: the writer and the console are stopped."""
    compose("stop", "writer", "dashboard")
    configs = [("acks=all, lz4, linger 20 (default)", {}),
               ("acks=1", {"PRODUCER_ACKS": "1"}),
               ("acks=0", {"PRODUCER_ACKS": "0"}),
               ("no compression", {"PRODUCER_COMPRESSION": "none"}),
               ("zstd", {"PRODUCER_COMPRESSION": "zstd"}),
               ("linger 0", {"PRODUCER_LINGER_MS": "0"}),
               ("linger 100", {"PRODUCER_LINGER_MS": "100"})]
    results = {name: [] for name, _ in configs}
    rounds = [("warm-up", {})] + configs * 3  # the first run on a cold cluster is not counted
    for name, env in rounds:
        reset_topic()
        compose("up", "-d", "--no-deps", "generator", env=env)
        wait_for(GENERATOR + "/api/status")
        run = start_run(200000)  # more than it can send: measures the ceiling
        time.sleep(5)
        first, t0 = acknowledged(run), time.monotonic()
        time.sleep(10)
        cpu = cpu_snapshot()
        time.sleep(5)
        last, t1 = acknowledged(run), time.monotonic()
        stop_run()
        unknown = manifest(run)["unknown"]["events"]
        end, start = offsets("-1"), offsets("-2")
        retained = sum(end.values()) - sum(start.values())
        described = json.loads(kafka("kafka-log-dirs.sh", "--describe", "--topic-list", TOPIC)
                               .strip().split("\n")[-1])
        size = sum(p["size"] for b in described["brokers"] for d in b["logDirs"] for p in d["partitions"])
        if name != "warm-up":
            results[name].append(((last - first) / (t1 - t0), size / 3 / max(retained, 1), unknown, cpu))
    rows = []
    for name, runs in results.items():
        rates = sorted(r[0] for r in runs)
        rows.append([name, number(rates[1]), f"{number(rates[0])} to {number(rates[2])}", f"{runs[-1][1]:.0f}",
                     sum(r[2] for r in runs), runs[-1][3]])
    report("Producer settings, maximum rate for 15 s",
           ["Setting", "Median acknowledged/s", "Range of 3 runs", "Bytes on disk per event (one replica)",
            "Unknown deliveries", "CPU % mid-run (last run)"], rows,
           ["Writer and console stopped. Idempotence is on only with acks=all.",
            "With acks=0 the client reports success without any answer from the broker."])


def backlog(scenarios=()):
    """Writes about 2 million events while no writer is running."""
    writers(0)
    reset_topic()
    run = start_run(50000, scenarios)
    deadline = time.monotonic() + 300
    while acknowledged(run) < 2_000_000 and time.monotonic() < deadline:
        time.sleep(1)
    stop_run()
    return run, offsets("-1")


def drain(run, count, label):
    writers(0)
    clickhouse("TRUNCATE TABLE clickstream_events")
    # Rewind the group, so every writer count reads the same records.
    for _ in range(12):  # the group must be empty before Kafka accepts the reset
        kafka("kafka-consumer-groups.sh", "--group", "warehouse-writer", "--topic", TOPIC,
              "--reset-offsets", "--to-earliest", "--execute")
        total = lag()
        if total:
            break
        time.sleep(5)
    else:
        raise RuntimeError(f"{label}: offsets were not reset")
    events = manifest(run)["acknowledged"]["events"]
    started = time.monotonic()
    writers(count)
    # Timed by rows in the database: committed offsets only move every 5 s.
    first, cpu, snapshot = None, [], None
    while True:
        stored = int(clickhouse(f"SELECT uniqExact(event_id) FROM clickstream_events WHERE run_id = '{run}'"))
        now = time.monotonic()
        if stored and first is None:
            first = (now, stored)
        if stored > events / 2 and snapshot is None:
            snapshot = threading.Thread(target=lambda: cpu.append(cpu_snapshot()))
            snapshot.start()
        if stored >= events:
            break
        if now - started > 900:
            raise RuntimeError(f"{label}: not drained")
        time.sleep(0.2)
    elapsed = now - started
    rate = (stored - first[1]) / (now - first[0]) if now > first[0] else 0
    if snapshot:
        snapshot.join()
    wait_lag_zero()
    restarts, oom = writer_restarts()
    verdict = reconcile(run, label)
    return [count, number(total), f"{elapsed:.0f} s", number(rate), restarts, oom, verdict, "".join(cpu)]


DRAIN_HEADER = ["Writers", "Backlog", "Start to all stored", "Events/s from first row", "Writer restarts",
                "Out of memory", "Reconciliation", "CPU % at half way"]


def scaling():
    run, _ = backlog()
    rows = []
    for count in (1, 2, 4, 12):
        rows.append(drain(run, count, f"{count} writers"))
        report(f"Balanced backlog, {count} writers", DRAIN_HEADER, [rows[-1]])
    report("Consumer scaling, balanced keys", DRAIN_HEADER, rows)

    run, end = backlog(["bot"])
    hottest = max(end, key=end.get)
    share = end[hottest] / sum(end.values())
    rows = [drain(run, count, f"bot, {count} writers") for count in (1, 4)]
    report("Hot partition (bot scenario)", DRAIN_HEADER, rows,
           [f"Partition {hottest} holds {share:.0%} of the records; an even share is {1 / 12:.0%}."])


class Sampler(threading.Thread):
    """Acknowledged count every half second, to see pauses in writing."""

    def __init__(self, run):
        super().__init__(daemon=True)
        self.run_id, self.samples, self.done = run, [], threading.Event()

    def run(self):
        while not self.done.wait(0.5):
            try:
                self.samples.append((time.monotonic(), acknowledged(self.run_id)))
            except (urllib.error.URLError, OSError, ValueError):
                pass

    def longest_pause(self):
        longest, since = 0.0, None
        for (at, count), (_, previous) in zip(self.samples[1:], self.samples):
            if count > previous:
                since = at
            elif since is not None:
                longest = max(longest, at - since)
        return longest


def broker_loss(rate, label, action):
    run = start_run(rate, ["duplicates", "malformed"])
    sampler = Sampler(run)
    sampler.start()
    time.sleep(20)
    compose(action, "kafka-2")
    time.sleep(30)
    compose("start", "kafka-2")
    time.sleep(30)
    sampler.done.set()
    sampler.join()
    stop_run()
    result = manifest(run)
    wait_lag_zero()
    verdict = reconcile(run, label)
    return [label, number(result["acknowledged"]["events"]), result["unknown"]["events"],
            f"{sampler.longest_pause():.1f} s", verdict]


def writer_crash(rate):
    writers(2)
    time.sleep(10)
    run = start_run(rate, ["duplicates", "malformed"])
    peak = 0
    for second in range(0, 90, 5):
        if second in (20, 55):
            sh("docker", "kill", "kafka-clickstream-writer-1")
        if second in (40, 70):
            sh("docker", "start", "kafka-clickstream-writer-1")
        time.sleep(5)
        peak = max(peak, lag() or 0)
    stop_run()
    caught_up = wait_lag_zero()
    verdict = reconcile(run, "writer crash")
    raw = int(clickhouse(f"SELECT count() FROM clickstream_events WHERE run_id = '{run}'"))
    exact = int(clickhouse(f"SELECT count() FROM clickstream_events FINAL WHERE run_id = '{run}'"))
    writers(1)
    return [number(exact), number(raw - exact), number(peak), f"{caught_up:.0f} s", verdict]


def writer_takeover(rate):
    """One of two writers dies and stays dead: how long do its partitions wait?"""
    writers(2)
    time.sleep(15)
    run = start_run(rate)
    time.sleep(20)
    sh("docker", "kill", "kafka-clickstream-writer-1")
    time.sleep(70)
    stop_run()
    wait_lag_zero()
    verdict = reconcile(run, "writer takeover")
    pauses = clickhouse(
        "SELECT arrayMax(arrayDifference(arraySort(groupUniqArray(toUnixTimestamp64Milli(ingested_at))))) AS pause "
        f"FROM clickstream_events WHERE run_id = '{run}' GROUP BY kafka_partition ORDER BY pause")
    pauses = [int(p) / 1000 for p in pauses.split()]
    writers(0)
    writers(1)
    stalled = [p for p in pauses if p > 5]
    return [len(stalled), f"{max(pauses):.1f} s", f"{pauses[0]:.1f} s", verdict]


def replay():
    writers(0)
    reset_topic()
    writers(1)
    run = start_run(10000, ["duplicates", "malformed", "late_events"])
    time.sleep(60)
    stop_run()
    wait_lag_zero()
    reconcile(run, "before replay")
    totals = ("SELECT event_type, count(), sum(ifNull(amount_cents, 0)) FROM clickstream_events FINAL "
              f"WHERE run_id = '{run}' GROUP BY event_type ORDER BY event_type")
    before = clickhouse(totals)
    writers(0)
    clickhouse("TRUNCATE TABLE clickstream_events")
    records = sum(offsets("-1").values()) - sum(offsets("-2").values())
    started = time.monotonic()
    writers(1, env={"WRITER_GROUP": "replay"})
    while clickhouse(totals) != before:
        if time.monotonic() - started > 600:
            problems.append("replay: results differ")
            break
        time.sleep(1)
    elapsed = time.monotonic() - started
    same = clickhouse(totals) == before
    verdict = reconcile(run, "after replay")
    writers(0)
    writers(1)
    return [number(records), f"{elapsed:.0f} s", "yes" if same else "no", verdict]


def failures():
    rate = 10000
    rows = [broker_loss(rate, "graceful stop", "stop"), broker_loss(rate, "abrupt kill", "kill")]
    report(f"Broker loss at {rate}/s, one of 3 brokers away for 30 s",
           ["How", "Acknowledged", "Unknown", "Longest pause in acknowledgements", "Reconciliation"], rows,
           ["Pauses are sampled from the run manifest, which is saved once a second."])
    report(f"Writer killed twice at {rate}/s, two writers",
           ["Events stored", "Extra rows before FINAL", "Peak lag", "Catch-up after stop", "Reconciliation"],
           [writer_crash(rate)])
    report(f"One of two writers killed and not restarted, {rate}/s",
           ["Partitions that paused over 5 s", "Longest pause", "Shortest pause", "Reconciliation"],
           [writer_takeover(rate)],
           ["Pause: longest time without a new row for a partition. The client's session timeout is 45 s."])
    report("Replay by a new consumer group into an empty table",
           ["Records read", "Time to same results", "Funnel identical", "Reconciliation"], [replay()])


if __name__ == "__main__":
    experiment = {"sustained": sustained, "producer": producer, "scaling": scaling, "failures": failures}[sys.argv[1]]
    wait_for(CONSOLE + "/api/overview")
    wait_for(GENERATOR + "/api/status")
    report(f"Hardware ({sys.argv[1]})", ["Machine"], [[hardware()]])
    try:
        experiment()
    except Exception:
        problems.append(traceback.format_exc()[-1500:])
        problems.append(compose("logs", "--no-color", "--tail", "8", "writer", "generator", "dashboard",
                                check=False)[-2000:])
    if problems:
        for problem in problems[:8]:
            print("::error title=problem::" + problem.replace("%", "%25").replace("\n", "%0A"))
        sys.exit(1)
