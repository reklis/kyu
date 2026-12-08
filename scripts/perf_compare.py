#!/usr/bin/env python3
"""Compare saved broker binaries with one fixed, external load generator (Linux).

Example:
  python3 scripts/perf_compare.py --baseline /tmp/kyu-before \
      --candidate target/release/kyu-server --scenarios rtt queue paced

Each repetition starts a fresh broker on a dynamically assigned port. Broker
and client use separate CPU sets; order alternates. Logs and broker user CPU,
kernel CPU, peak RSS, and wall time are saved in the output directory.
"""

import argparse
import json
import os
from pathlib import Path
import re
import resource
import select
import subprocess
import tempfile
import time


def usage(pid):
    """Read only the broker process, including all its threads."""
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    status = Path(f"/proc/{pid}/status").read_text()
    peak = re.search(r"VmHWM:\s+(\d+)", status)
    return dict(user_seconds=int(fields[11]) / ticks,
                system_seconds=int(fields[12]) / ticks,
                peak_rss_kib=int(peak[1]))


def measure(args, binary, log):
    env = {k: v for k, v in os.environ.items()
           if k not in ("KYU_ADDR", "KYU_LOGIN", "KYU_PASSCODE")}
    env["KYU_HEARTBEAT"] = "100,100"
    broker = subprocess.Popen(
        ["taskset", "-c", args.broker_cpus, str(binary), "127.0.0.1:0"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    try:
        if not select.select([broker.stdout], [], [], 10)[0]:
            raise RuntimeError("broker did not start within 10 seconds")
        startup = broker.stdout.readline().decode()
        address = re.search(r"kyu listening on (\S+)", startup)
        if address is None:
            raise RuntimeError(f"broker failed to start: {startup}")
        started = time.monotonic()
        with log.open("w") as output:
            subprocess.run(
                ["taskset", "-c", args.client_cpus, str(args.loadtest),
                 "--addr", address[1], "--server-pid", str(broker.pid),
                 *args.scenarios], stdout=output, stderr=subprocess.STDOUT,
                check=True, timeout=args.timeout)
        return dict(wall_seconds=time.monotonic() - started, **usage(broker.pid))
    finally:
        broker.terminate()
        try:
            broker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            broker.kill()
            broker.wait()
        broker.stdout.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--loadtest", type=Path, default=Path("target/release/examples/loadtest"))
    parser.add_argument("--broker-cpus", default="0-3")
    parser.add_argument("--client-cpus", default="4-7")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--scenarios", nargs="+", default=["rtt", "queue", "paced", "ack", "fanout"])
    args = parser.parse_args()
    if args.repeats < 1 or args.timeout <= 0:
        parser.error("repeats and timeout must be positive")
    for name in ("baseline", "candidate", "loadtest"):
        binary = getattr(args, name).resolve()
        if not binary.is_file() or not os.access(binary, os.X_OK):
            parser.error(f"{name} is not executable: {binary}")
        setattr(args, name, binary)
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(65536, hard) if hard != resource.RLIM_INFINITY else 65536, hard))
    if args.output:
        args.output.mkdir(parents=True, exist_ok=False)
        output = args.output
    else:
        output = Path(tempfile.mkdtemp(prefix="kyu-perf-"))
    print(f"Results: {output}", flush=True)
    metadata = {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}
    (output / "config.json").write_text(json.dumps(metadata, indent=2))
    results = []
    for run in range(1, args.repeats + 1):
        order = ["baseline", "candidate"] if run % 2 else ["candidate", "baseline"]
        for variant in order:
            result = dict(variant=variant, run=run, **measure(
                args, getattr(args, variant), output / f"{variant}-{run}.log"))
            results.append(result)
            (output / "resources.json").write_text(json.dumps(results, indent=2))
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
