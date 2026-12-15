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
"""Balance the JUnit steps of the committed tree by suite time."""
import collections
import lzma
import math
import re
import statistics
import subprocess
from pathlib import Path


# the post-commit unit test steps run the classes of test/unit with another config
POST_COMMIT_UNIT_STEPS = ["test-cdc", "test-compression", "test-oa", "test-system-keyspace-directory"]
STEP_DIRS = {"jvm-dtest": "distributed", "jvm-dtest-latest": "distributed", "test": "unit", "test-latest": "unit",
             "test-burn": "burn", "microbench-test": "microbench", **{s: "unit" for s in POST_COMMIT_UNIT_STEPS}}
DEFAULT_STEPS = ["test", "test-latest", "jvm-dtest", "jvm-dtest-latest", "test-burn", "microbench-test",
                 *POST_COMMIT_UNIT_STEPS]
TIME_FALLBACK = {"test-latest": "test", "jvm-dtest-latest": "jvm-dtest", **{s: "test" for s in POST_COMMIT_UNIT_STEPS}}
UNITS_PER_CELL = 3
MAX_CELL_MINUTES = 20
# Time outside the suite, for the container and for each test JVM.
CELL_OVERHEAD_MIN = 0.8
CLASS_OVERHEAD_MIN = 0.05


def tree_classes(paths, step, read):
    """Group classes of the same name, which a single -t entry runs together."""
    prefix = f"test/{STEP_DIRS[step]}/"
    names = collections.defaultdict(list)
    for path in paths:
        if not path.startswith(prefix):
            continue
        if not path.endswith("Bench.java" if step == "microbench-test" else "Test.java"):
            continue
        names[Path(path).stem].append(path[len(prefix):])
    if step == "microbench-test" and names:
        pattern = re.search(r'name="microbench.exclude.pattern"\s+value="([^"]*)"', read(".build/build-bench.xml"))
        for name, files in list(names.items()):
            names[name] = [p for p in files if not (pattern and re.search(f"({pattern[1]})\\.java$", p))
                           and not re.search(rf"\babstract\s+class\s+{name}\b", read(prefix + p))]
            if not names[name]:
                del names[name]
    return names


def suite_time(path):
    """Minutes from the suite header, without reading the test output."""
    try:
        with (lzma.open if path.suffix == ".xz" else open)(path, "rt", errors="replace") as handle:
            match = re.search(r'<testsuite\b[^>]*\btime="([^"]+)"', handle.read(8192))
            seconds = float(match[1]) if match else 0
            return seconds / 60 if math.isfinite(seconds) and seconds > 0 else 0
    except (OSError, ValueError, EOFError, lzma.LZMAError):
        return 0


def build(src, sha, timings, steps, units, step_units, max_cell_minutes=MAX_CELL_MINUTES):
    """Return cells longest first. Timings are minutes by step and class."""
    def read(path):
        return subprocess.check_output(["git", "-C", src, "show", f"{sha}:{path}"], text=True)

    paths = subprocess.check_output(["git", "-C", src, "ls-tree", "-r", "--name-only", sha, "test"],
                                    text=True).splitlines()
    notes = []
    items = []
    for step in steps:
        names = tree_classes(paths, step, read)
        times = dict(timings.get(TIME_FALLBACK.get(step), {}))
        times.update(timings.get(step, {}))
        known = [times[n] for n in names if n in times]
        default = statistics.median(known) if known else 0.5
        missing = sorted(n for n in names if n not in times)
        entry = {n: f"/{n}.java" for n in names}
        if STEP_DIRS[step] == "distributed":
            # with -t, run-tests.sh doesn't leave out the upgrade tests as its splits do: drop them, and name a class
            # that shares its name with an upgrade test by its directory too
            for n in sorted(n for n, ps in names.items() if any("upgrade" in p for p in ps)):
                kept = [p for p in names[n] if "upgrade" not in p]
                if not kept:
                    del names[n], entry[n]
                    continue
                suffixes = {"/" + "/".join(p.split("/")[-2:]) for p in kept}
                if any(any(p.endswith(s) for s in suffixes) for p in names[n] if "upgrade" in p):
                    raise SystemExit(f"{step} {n}: can't tell {kept} from its upgrade tests")
                entry[n] = ",".join(sorted(suffixes))
            missing = [n for n in missing if n in names]
        if missing:
            notes.append(f"{step}: {len(missing)} classes without a time, counted as {default:.1f} min: "
                         f"{' '.join(missing[:20])}{' ...' if len(missing) > 20 else ''}")
        for n in names:
            items.append((times.get(n, default) + CLASS_OVERHEAD_MIN, step, entry[n]))
    if not items:
        return [], notes

    unit_minutes = sum(t * step_units.get(s, UNITS_PER_CELL) for t, s, _ in items)
    target = min(max(unit_minutes / (max(1, units) * 2), 1.0), max_cell_minutes - CELL_OVERHEAD_MIN)
    cells = []  # [minutes, step, [names]]
    by_step = collections.defaultdict(list)
    for it in sorted(items, reverse=True):
        by_step[it[1]].append(it)
    for step, its in by_step.items():
        # first fit, longest first: a class longer than the target gets a cell of its own
        open_cells = []
        for t, _, n in its:
            if t + CELL_OVERHEAD_MIN > max_cell_minutes:
                notes.append(f"{step} {n}: about {t + CELL_OVERHEAD_MIN:.0f} min alone, over the "
                             f"{max_cell_minutes:g}-min cap")
            for c in open_cells:
                if c[0] + t <= target:
                    c[0] += t
                    c[2].append(n)
                    break
            else:
                c = [t, step, [n]]
                open_cells.append(c)
                cells.append(c)
    for c in cells:
        c[0] += CELL_OVERHEAD_MIN
    cells.sort(key=lambda c: -c[0])

    for step in by_step:
        sc = [t for t, s, _ in cells if s == step]
        notes.append(f"  {step}: {len(sc)} cells, longest {max(sc):.1f} min")
    return cells, notes


def map_lines(cells):
    return [f"{step} {','.join(sorted(names))}" for _, step, names in cells]
