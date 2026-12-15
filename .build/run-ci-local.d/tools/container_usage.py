#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Per-step CPU and memory of run-ci-local cells from sample.py --containers samples, and from the usage files of
finished cells (<results-dir>/<label>/usage.csv).

    tools/container_usage.py [--samples <tsv>] [--labels <label>...] [--min-minutes 5]

Per container (sample file): average cores over its life (cgroup usage_usec / time since its start, at its last
sample), the most cores over one sampling interval, memory.peak and the most anon memory seen. A cell's usage file
averages over its whole time on the host instead (also the runner's CPU, and the tree extraction and result
collection around the container), which gives somewhat fewer cores, most for short cells. Per step: count,
mean, p50, p90 and max of the average cores, p90 and max of the anon and memory.peak, and ceil(p90 cores x 1.25).
"""
import collections
import csv
import math
import re
import sys

import common


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, math.ceil(p / 100 * len(xs)) - 1))] if xs else 0


def step_of(job):
    """dtest-latest_jdk21_3_64 -> (dtest-latest, 21)"""
    m = re.match(r"(.+?)_jdk(\d+)", job)
    return (m.group(1), m.group(2)) if m else (job, "")


NUMERIC = ("time", "start", "usage_usec", "mem_peak", "anon")


def from_samples(paths, min_minutes):
    rows = collections.defaultdict(list)  # a container's samples, from every file
    for path in paths:
        with open(path) as f:
            for r in csv.DictReader(f, delimiter="\t"):
                # a container stopped between reading its files leaves a field empty
                if r["job"] != "-" and all((r[k] or "").isdigit() for k in NUMERIC):
                    rows[(r["host"], r["name"])].append(r)
    out = []
    for (host, name), rs in rows.items():
        rs.sort(key=lambda r: int(r["time"]))
        last = rs[-1]
        life = int(last["time"]) - int(last["start"])
        if life <= 0 or life < min_minutes * 60:
            continue
        cores_max = 0
        for a, b in zip(rs, rs[1:]):
            dt = int(b["time"]) - int(a["time"])
            if dt > 0:
                cores_max = max(cores_max, (int(b["usage_usec"]) - int(a["usage_usec"])) / 1e6 / dt)
        step, jdk = step_of(last["job"])
        out.append(dict(step=step, jdk=jdk, host=host, label=last["label"], cell=last["job"], wall_s=life,
                        cores=int(last["usage_usec"]) / 1e6 / life, cores_max=cores_max,
                        anon_gb=max(int(r["anon"]) for r in rs) / 2**30,
                        peak_gb=max(int(r["mem_peak"]) for r in rs) / 2**30,
                        cpus=last.get("cpus") or "", first=int(rs[0]["time"])))
    return out


def from_labels(results, labels):
    out = []
    for label in labels:
        p = results / common.ci.check_name(label) / "usage.csv"
        if not p.exists():
            print(f"{label}: no usage.csv", file=sys.stderr)
            continue
        with open(p) as f:
            for r in csv.DictReader(f):
                if not r["cores"]:  # nothing measured
                    continue
                jdk = re.search(r"_jdk(\d+)", r["cell"])
                out.append(dict(step=step_of(r["cell"])[0], jdk=jdk.group(1) if jdk else "", host=r["host"],
                                label=label, cell=r["cell"], wall_s=float(r["wall_s"]), cores=float(r["cores"]),
                                cores_max=float(r["cores_max"]), anon_gb=float(r["anon_peak_mb"]) / 1024,
                                peak_gb=float(r["mem_peak_mb"]) / 1024, cpus=r["cpus"]))
    return out


def main(argv=None):
    ap = common.parser(__doc__)
    ap.add_argument("--samples", action="append", default=[])
    ap.add_argument("--labels", nargs="*", default=[])
    ap.add_argument("--min-minutes", type=float, default=5, help="leave out containers that lived less")
    ap.add_argument("--by-jdk", action="store_true")
    ap.add_argument("--by-cpus", action="store_true", help="group by the containers' --cpus too")
    ap.add_argument("--cells", action="store_true", help="print every container")
    a = ap.parse_args(argv)
    cells = from_samples(a.samples, a.min_minutes) + from_labels(common.settings(a), a.labels)
    groups = collections.defaultdict(list)
    for c in cells:
        groups[(c["step"], c["jdk"] if a.by_jdk else "", c["cpus"] if a.by_cpus else "")].append(c)
        if a.cells:
            print(f"{c['host']:14} {c['label']:28} {c['cell']:34} {c['wall_s'] / 60:6.1f}m cores {c['cores']:5.2f} "
                  f"max {c['cores_max']:5.2f} anon {c['anon_gb']:5.2f} peak {c['peak_gb']:5.2f}")
    print(f"{'step':22} {'jdk':4} {'cpus':4} {'n':>4} {'cores mean':>10} {'p50':>5} {'p90':>5} {'max':>5} "
          f"{'int max':>7} {'anon p90':>8} {'max':>5} {'peak p90':>8} {'max':>5} {'units':>5}")
    for (step, jdk, cpus), cs in sorted(groups.items()):
        co = [c["cores"] for c in cs]
        print(f"{step:22} {jdk:4} {cpus:4} {len(cs):4} {sum(co) / len(co):10.2f} {pct(co, 50):5.2f} {pct(co, 90):5.2f} "
              f"{max(co):5.2f} {pct([c['cores_max'] for c in cs], 90):7.2f} "
              f"{pct([c['anon_gb'] for c in cs], 90):8.2f} {max(c['anon_gb'] for c in cs):5.2f} "
              f"{pct([c['peak_gb'] for c in cs], 90):8.2f} {max(c['peak_gb'] for c in cs):5.2f} "
              f"{math.ceil(pct(co, 90) * 1.25):5d}")


if __name__ == "__main__":
    main()
