#!/usr/bin/env python3
"""End-to-end benchmarks for kaf (docs/performance.md). Standard library only.

  scripts/bench.py startup    [--kaf PATH] [--runs 40]
  scripts/bench.py throughput [--kaf PATH] [--small 1000000] [--large 100000] [--no-kcat]
  scripts/bench.py memory     [--kaf PATH]
  scripts/bench.py size       [--kaf PATH]

Use a release build (cargo build --release -p kaf), a quiet machine, and run it
at low priority: nice -n 19 ionice -c3 scripts/bench.py ... The broker comes from
--brokers / KAF_BROKERS (default localhost:9092); topics are prefixed perf-bench-
and deleted afterwards. The kcat comparison needs docker and edenhill/kcat:1.7.1.
"""

import argparse
import base64
import os
import random
import resource
import statistics
import string
import subprocess
import sys
import tempfile
import time

KCAT = "docker run --rm -i --network host edenhill/kcat:1.7.1"


def sh(cmd, **kw):
    return subprocess.run(cmd, shell=True, **kw)


def timed(cmd, stdin=None):
    t = time.perf_counter()
    with open(stdin, "rb") if stdin else open(os.devnull, "rb") as fi:
        p = subprocess.run(cmd, shell=True, stdin=fi, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return time.perf_counter() - t, p.returncode


def startup(a):
    cmds = [
        "--version",
        "--help",
        "config get-clusters",
        "topics",
        "topics -o json",
        "topic describe %s" % a.topic if a.topic else None,
        "groups",
    ]
    print("kaf startup, %d runs each, median / min (ms):" % a.runs)
    for c in filter(None, cmds):
        ts = [timed("%s %s" % (a.kaf, c))[0] * 1000 for _ in range(a.runs)]
        print("  %-28s %7.1f %7.1f" % (c, statistics.median(ts), min(ts)))


def make_data(d, small, large):
    random.seed(1)
    with open(d + "/small.txt", "w") as f:
        for i in range(small):
            msg = "".join(random.choices(string.ascii_lowercase, k=40))
            f.write('{"id":%d,"user":"user-%d","ts":%d,"msg":"%s"}\n' % (i, i % 977, 1700000000 + i, msg))
    with open(d + "/large.txt", "w") as f:
        for _ in range(large):
            f.write(base64.b64encode(os.urandom(7500)).decode() + "\n")
    return os.path.getsize(d + "/small.txt") / 1e6, os.path.getsize(d + "/large.txt") / 1e6


def throughput(a):
    brokers = a.brokers
    tag = "perf-bench-%d" % os.getpid()
    kcat = not a.no_kcat
    with tempfile.TemporaryDirectory() as d:
        print("generating data ...", flush=True)
        small_mb, large_mb = make_data(d, a.small, a.large)
        sets = {"small": (a.small, small_mb), "large": (a.large, large_mb)}
        topics = []
        for kind in sets:
            for tool in ("kaf", "kcat"):
                t = "%s-%s-%s" % (tag, kind, tool)
                topics.append(t)
                sh("%s topic create %s -p 1 -r 1" % (a.kaf, t), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        def row(label, cmd, kind, stdin=None):
            n, mb = sets[kind]
            dt, rc = timed(cmd, stdin)
            print("  %-26s %7.2fs %10.0f rec/s %8.1f MB/s%s" % (label, dt, n / dt, mb / dt, "" if rc == 0 else "  (exit %d)" % rc), flush=True)

        print("produce (1 partition, acks=all):")
        for kind in sets:
            data = "%s/%s.txt" % (d, kind)
            t = "%s-%s-" % (tag, kind)
            row("kaf %s" % kind, "%s produce %sKaf -y" % (a.kaf, t), kind, data)
            if kcat:
                extra = "-X message.max.bytes=2000000" if kind == "large" else ""
                row("kcat %s" % kind, "%s -P -b %s -t %skcat -q %s" % (KCAT, brokers, t, extra), kind, data)
        print("consume (to /dev/null):")
        for kind in sets:
            t = "%s-%s-" % (tag, kind)
            for o in ("value", "jsonl", "raw"):
                row("kaf %s -o %s" % (kind, o), "%s consume %skaf --offset oldest -o %s" % (a.kaf, t, o), kind)
            if kcat:
                row("kcat %s" % kind, "%s -C -b %s -t %skcat -o beginning -e -q" % (KCAT, brokers, t), kind)
        for t in topics:
            sh("%s topic delete %s -y" % (a.kaf, t), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def memory(a):
    cmds = ["--version", "topics", "consume %s --offset oldest -o value" % a.topic if a.topic else None]
    prog = "import subprocess,resource,sys;subprocess.run(sys.argv[1:],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL);print(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)"
    print("peak RSS:")
    for c in filter(None, cmds):
        out = subprocess.run([sys.executable, "-c", prog, a.kaf] + c.split(), capture_output=True, text=True).stdout.strip()
        print("  %-48s %6.1f MB" % (c, int(out) / 1024))


def size(a):
    print("%s: %.1f MB" % (a.kaf, os.path.getsize(a.kaf) / 1e6))
    sh("size %s" % a.kaf)
    out = subprocess.run(["readelf", "-SW", a.kaf], capture_output=True, text=True).stdout
    for line in out.splitlines():
        f = line.replace("[", " ").replace("]", " ").split()
        # index name type addr off size ...
        if len(f) > 5 and f[1] in (".text", ".rodata", ".eh_frame", ".gcc_except_table", ".data.rel.ro"):
            print("  %-18s %6.1f MB" % (f[1], int(f[5], 16) / 1e6))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cmd", choices=["startup", "throughput", "memory", "size"])
    p.add_argument("--kaf", default="target/release/kaf")
    p.add_argument("--brokers", default=os.environ.get("KAF_BROKERS", "localhost:9092"))
    p.add_argument("--runs", type=int, default=40)
    p.add_argument("--topic", help="existing topic for describe/consume measurements")
    p.add_argument("--small", type=int, default=1_000_000)
    p.add_argument("--large", type=int, default=100_000)
    p.add_argument("--no-kcat", action="store_true")
    a = p.parse_args()
    os.environ["KAF_BROKERS"] = a.brokers
    {"startup": startup, "throughput": throughput, "memory": memory, "size": size}[a.cmd](a)


main()
