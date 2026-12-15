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
"""Settings and recorded test results shared by the local CI tools."""
import argparse
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import run_ci_local as ci

# the tag the JUnit formatter adds to test and suite names: build.xml's testtag of the unit test variant and the JDK
FORMATTER_TAG = re.compile(r"-((latest|cdc|compression|oa|system_keyspace_directory)?_jdk|cassandra\.testtag).*$")
# the steps whose run-tests.sh target runs only the classes -t names, and the python dtest steps, which run only the
# tests -t names
CLASS_STEPS = re.compile(r"test(-.+)?|long-test|simulator-dtest|jvm-dtest(-.+)?|microbench-test")
PYTHON_DTEST_STEPS = re.compile(r"dtest(-.+)?")


def parser(description):
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--config")
    ap.add_argument("--results-dir")
    return ap


def settings(args):
    path = args.config or ci.default_config_file()
    ci.apply_settings(args, ci.load_config(path, required=bool(args.config or os.environ.get("RUN_CI_LOCAL_CONFIG"))))
    return Path(args.results_dir).expanduser().resolve()


def outcomes(results, label):
    out = results / ci.check_name(label)
    if not (out / "state.json").is_file():
        raise SystemExit(f"no results for {label}")
    state = json.loads((out / "state.json").read_text())
    statuses = {}
    for key in state.get("plan") or state["cells"]:
        entry = state["cells"].get(key)
        attempt = ci.recorded_attempt(out, key, entry)
        if not attempt:
            continue
        step = entry["name"].split()[0]
        for path in ci.junit_files(attempt / "output"):
            for cls, name, _, outcome in ci.testcases(path):
                if cls == "<unreadable>":
                    print(f"unreadable: {path}", file=sys.stderr)
                    continue
                # the name of a suite counted as its tests has the tag too
                name = FORMATTER_TAG.sub("", name)
                cls = FORMATTER_TAG.sub("", cls)
                if cls == "junit.framework.TestSuite" or not cls:
                    cls, name = name.split("-")[0], "<class>"
                cls = re.sub(r"^dtest(-latest)?\.", "", cls)
                case = step, cls, name
                if statuses.get(case) != "FAIL":
                    statuses[case] = "FAIL" if outcome in ("failure", "error") else outcome
    return statuses
