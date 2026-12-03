#!/usr/bin/env python3
"""Run the content-aware production verifier on the actual delivery Worker with a read-only volume."""

import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4


WORKSPACE = Path(__file__).resolve().parent
HELPER = WORKSPACE.parent / "production-history-worker.py"
ALLOWED_IMAGES = {
    "archive-delivery-worker:20261130-provider-correction",
    "archive-delivery-worker:20261201-sha-shared-parent",
}
MAIN = "com.powerjob.archive.worker.ProductionHistoryVerification"
PROBE = "HISTORY VERIFIER CLASSPATH READY"
ALLOWED_LOG_LINE = re.compile(r"^REAL (?:CONTENT VERIFIED|VERIFIED|VERIFY TIMING|E2E PASSED)\b")
MAX_LOG_BYTES = 2 * 1024**2


def local_worker(group):
    # Reuse exact Compose group placement without querying or emitting deploy .env files.
    spec = importlib.util.spec_from_file_location("archive_history_worker", HELPER)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    active = runner.workers(group)
    images = {image for _, _, image in active}
    if len(images) != 1 or not images <= ALLOWED_IMAGES:
        raise RuntimeError("Unexpected production Worker image")
    [image] = images
    data = json.loads(runner.docker("inspect", "--type", "container", active[0][0]))[0]
    runtime = dict(entry.split("=", 1) for entry in data["Config"]["Env"] if "=" in entry)
    [volume] = [row for row in data["Mounts"] if row["Destination"] == "/data" and row["Type"] == "volume"]
    if runtime.get("ARCHIVE_WORKER_GROUP") != group or Path(volume["Source"]) != runner.actual_work_mount(active):
        raise RuntimeError("Actual Worker group and data volume do not agree")
    return data["HostConfig"]["NetworkMode"], volume["Name"], runtime, image


def readonly_database(url):
    # Pin the JDBC session to read-only access; credentials remain inherited variables.
    parsed = urlsplit(url.removeprefix("jdbc:"))
    if parsed.scheme != "postgresql" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError("Invalid execution database locator")
    parameters = dict(parse_qsl(parsed.query, keep_blank_values=True))
    parameters["options"] = (parameters.get("options", "") + " -c default_transaction_read_only=on").strip()
    parameters["currentSchema"] = "archive_delivery"
    return "jdbc:" + urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(parameters), ""))


def filtered_log(command, env, container, probe):
    # At most 2 MiB of sanitized diagnostics ever reaches this wrapper. Docker keeps no container log.
    total = 0
    probe_ready = False
    emitted = False
    try:
        with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
            while part := process.stdout.readline(8192):
                total += len(part)
                if total > MAX_LOG_BYTES:
                    process.terminate()
                    raise RuntimeError("Verifier stopped after excess diagnostics")
                line = part.decode(errors="replace").rstrip("\n")
                probe_ready |= line == PROBE
                if not probe and len(part) < 8192 and ALLOWED_LOG_LINE.match(line):
                    emitted = True
                    print(line, flush=True)
            status = process.wait()
        if status != 0 or not (probe_ready if probe else emitted):
            raise RuntimeError("Independent verifier did not complete")
    finally:
        # Bound daemons when timeout or a subprocess signal interrupts the docker client.
        subprocess.run(["docker", "rm", "-f", container], capture_output=True, check=False, timeout=10)


def run(args):
    # Data volume and checked helper bundle are read only. Temporary real downloads stay in a private bounded tmpfs.
    network, volume, runtime, image = local_worker(args.group)
    container = "archive-history-verify-" + uuid4().hex
    options = ["timeout", "--signal=TERM", "--kill-after=5s", "1770", "docker", "run", "--pull=never",
               "--name", container, "--rm", "--log-driver", "none", "--read-only", "--cap-drop", "ALL",
               "--security-opt", "no-new-privileges", "--user", "10001:10001", "--memory=4g", "--pids-limit=200",
               "--network", "none" if args.probe else network, "--tmpfs", "/tmp:rw,nosuid,nodev,exec,size=2g,mode=1777",
               "-e", "PYTHONDONTWRITEBYTECODE=1", "-v", f"{WORKSPACE}:/workspace:ro", "-v", f"{volume}:/data:ro",
               "-w", "/workspace", "--entrypoint", "java"]
    environment = os.environ.copy()
    if not args.probe:
        verification = {"ARCHIVE_DB_URL": readonly_database(runtime["ARCHIVE_DB_URL"]),
                        "ARCHIVE_DB_USER": runtime["ARCHIVE_DB_USER"],
                        "ARCHIVE_DB_PASSWORD": runtime["ARCHIVE_DB_PASSWORD"], "ARCHIVE_REAL_E2E": "true",
                        "ARCHIVE_VERIFY_EXPECTED_TASKS": str(args.expected),
                        "ARCHIVE_VERIFY_DELIVERY_ID": str(args.delivery),
                        "ARCHIVE_VERIFY_SOURCE_CONTENT": "true", "ARCHIVE_VERIFY_ALLOW_CLEANED_WORK": "true"}
        environment.update(verification)
        for key in verification:
            options.extend(("-e", key))
    java = [image, "-Xms128m", "-Xmx512m", f"-Djava.util.concurrent.ForkJoinPool.common.parallelism={args.parallelism}",
            "-Dlogback.configurationFile=/workspace/quiet-logback.xml", "-Dloader.path=/workspace/classes,/workspace/junit",
            f"-Dloader.main={MAIN}", "-cp", "/app/app.jar", "org.springframework.boot.loader.PropertiesLauncher"]
    if args.probe:
        java.append("--probe")
    filtered_log(options + java, environment, container, args.probe)
    if args.probe:
        print(PROBE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=("group1", "group2", "group3", "group4"))
    parser.add_argument("--delivery", type=int)
    parser.add_argument("--expected", type=int)
    parser.add_argument("--parallelism", choices=range(1, 4), type=int, default=2)
    parser.add_argument("--probe", action="store_true")
    args = parser.parse_args()
    if args.probe:
        invalid = args.delivery is not None or args.expected is not None
    else:
        invalid = not (args.delivery and args.delivery > 0 and args.expected and 1 <= args.expected <= 64)
    if invalid:
        parser.error("Provide a probe or one explicit production submission with 1..64 packages")
    run(args)


if __name__ == "__main__":
    try:
        sys.dont_write_bytecode = True
        main()
    except Exception as error:
        print(f"Independent history verifier failed ({type(error).__name__})", file=sys.stderr)
        sys.exit(1)
