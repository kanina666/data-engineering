import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path

HOME_DIR = Path(__file__).resolve().parents[1]
WORK = HOME_DIR / "work"
EVIDENCE = HOME_DIR / "evidence"
RESULTS = HOME_DIR / "results"
COMPOSE = ["docker", "compose", "-f", str(HOME_DIR / "compose.yaml")]
KAFKA = ["exec", "-T", "kafka"]
TOPICS = [*KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092"]
GROUPS = [*KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092",
          "--describe", "--group", "hw7-decision"]
APP = ["run", "--rm", "--no-deps", "app", "python"]
STOP_SECONDS = 120


def docker(*args, capture=False, check=True):
    return subprocess.run(
        [*COMPOSE, *args], check=check, encoding="utf-8", errors="replace",
        stdout=subprocess.PIPE if capture else None, stderr=subprocess.STDOUT if capture else None,
    )


def logged(name, *args):
    with (EVIDENCE / name).open("w", encoding="utf-8", newline="") as output:
        process = subprocess.Popen(
            [*COMPOSE, *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            encoding="utf-8", errors="replace",
        )
        for line in process.stdout:
            output.write(line)
            print(line, end="", flush=True)
        if process.wait():
            raise RuntimeError(f"Failed command. See {EVIDENCE / name}")


def now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def prepare():
    volume = os.environ.get("HW7_CATALOG", "hw7-catalog")
    subprocess.run(["docker", "volume", "create", volume], check=True)
    docker("up", "-d", "kafka", "ollama")
    for _ in range(30):
        state = docker(*TOPICS, "--list", capture=True, check=False)
        if state.returncode == 0:
            break
        time.sleep(2)
    else:
        raise RuntimeError(state.stdout)
    for topic in ("vacancies", "answers"):
        docker(*TOPICS, "--create", "--if-not-exists", "--topic", topic, "--partitions", "1",
               "--replication-factor", "1")
    logged("topics.log", *TOPICS, "--describe")
    docker("build", "app")
    docker("exec", "-T", "ollama", "ollama", "pull", "qwen2.5:1.5b")
    logged("model.log", "exec", "-T", "ollama", "ollama", "show", "qwen2.5:1.5b")
    logged("prepare.log", *APP, "scripts/prepare.py")


def experiment():
    logged("experiment.log", *APP, "scripts/decision.py", "experiment")
    shutil.copyfile(WORK / "experiment.csv", RESULTS / "experiment.csv")


def service_log(service):
    return docker("logs", "--no-color", "--no-log-prefix", service, capture=True).stdout


def events(raw, event):
    return [record for line in raw.splitlines() if line.startswith("{")
            and (record := json.loads(line))["event"] == event]


def stream():
    if (WORK / "answers.csv").exists():
        raise FileExistsError("Use a fresh project for a new run")
    batch = json.loads((WORK / "batch.json").read_text(encoding="utf-8"))
    total = len(batch)
    phase = "before_stop"
    pause_started = None
    pause_seconds = 0.0
    stopped_offset = None
    resumed_offset = None
    before_restart_lines = 0
    samples = []
    kafka_log = EVIDENCE / "lag.log"
    kafka_log.write_text("", encoding="utf-8")

    def sample(label):
        raw = docker(*GROUPS, capture=True, check=False).stdout
        sink_events = events(service_log("sink"), "iceberg_commit")
        rows = sink_events[-1]["rows"] if sink_events else 0
        group = re.search(r"^hw7-decision\s+vacancies\s+0\s+(\d+)\s+(\d+)\s+(\d+)", raw, re.MULTILINE)
        with kafka_log.open("a", encoding="utf-8") as output:
            output.write(f"{now()} {label} iceberg_rows={rows}\n{raw}\n")
        if group:
            offset, end, lag = map(int, group.groups())
            samples.append({"at": now(), "phase": label, "group_offset": offset, "log_end": end,
                            "lag": lag, "iceberg_rows": rows, "end_to_end_lag": end - rows})
            return offset
        return None

    docker("up", "-d", "--no-deps", "sink", "decision")
    started = time.monotonic()
    try:
        logged("producer.log", *APP, "scripts/producer.py")
        next_sample = started
        while time.monotonic() - started < 1800:
            decision_log = service_log("decision")
            committed = events(decision_log, "committed")
            if phase == "before_stop" and committed and committed[-1]["next_offset"] >= total // 2:
                docker("kill", "-s", "SIGKILL", "decision")
                pause_started = time.monotonic()
                stopped_offset = sample("stopped")
                if stopped_offset is None or not 0 < stopped_offset < total:
                    raise RuntimeError(f"Service was stopped outside the input batch: {stopped_offset}")
                before_restart_lines = len(service_log("decision").splitlines())
                phase = "paused"
                print(f"Stopped at input offset {stopped_offset}", flush=True)

            if phase == "paused" and time.monotonic() - pause_started >= STOP_SECONDS:
                if sample("before_restart") != stopped_offset:
                    raise RuntimeError("The group offset moved while the service was stopped")
                pause_seconds = time.monotonic() - pause_started
                docker("start", "decision")
                phase = "after_restart"

            if phase == "after_restart" and resumed_offset is None:
                new_events = "\n".join(decision_log.splitlines()[before_restart_lines:])
                resumed = events(new_events, "begin")
                if resumed:
                    resumed_offset = resumed[0]["offset"]
                    if resumed_offset != stopped_offset:
                        raise RuntimeError(f"Resumed at {resumed_offset}, expected {stopped_offset}")
                    print(f"Resumed at input offset {resumed_offset}", flush=True)

            if time.monotonic() >= next_sample:
                sample(phase)
                next_sample = time.monotonic() + 10

            sink_log = service_log("sink")
            if "Traceback (most recent call last):" in decision_log or "Traceback (most recent call last):" in sink_log:
                raise RuntimeError("A service failed. See evidence/decision.log and evidence/sink.log")
            if events(sink_log, "verified"):
                elapsed = time.monotonic() - started
                if resumed_offset is None or sample("finished") != total:
                    raise RuntimeError("Incomplete restart test")
                break
            time.sleep(0.7 if phase != "paused" else 3)
        else:
            raise TimeoutError("The stream did not finish")
    finally:
        for service in ("decision", "sink"):
            (EVIDENCE / f"{service}.log").write_text(service_log(service), encoding="utf-8")

    with (RESULTS / "lag.csv").open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(samples[0]))
        writer.writeheader()
        writer.writerows(samples)
    stats = {
        "sent": total, "stopped_offset": stopped_offset, "resumed_offset": resumed_offset,
        "pause_seconds": round(pause_seconds, 2), "elapsed_seconds": round(elapsed, 2),
        "vacancies_per_minute": round(total * 60 / (elapsed - pause_seconds), 2),
        "vacancies_per_minute_with_pause": round(total * 60 / elapsed, 2),
        "final_group_lag": samples[-1]["lag"], "final_end_to_end_lag": samples[-1]["end_to_end_lag"],
    }
    (RESULTS / "metrics.json").write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")
    shutil.copyfile(WORK / "answers.csv", RESULTS / "answers.csv")
    print(stats)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["prepare", "experiment", "stream"])
    args = parser.parse_args()
    for directory in (WORK, EVIDENCE, RESULTS):
        directory.mkdir(exist_ok=True)
    {"prepare": prepare, "experiment": experiment, "stream": stream}[args.command]()
