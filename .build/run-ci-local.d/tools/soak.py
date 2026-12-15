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
"""Run the same test in a fresh cell for each repetition."""
import re
import sys
import tempfile
from pathlib import Path

import common


def main():
    parser = common.parser(__doc__)
    parser.add_argument("--hosts")
    parser.add_argument("--remote-home")
    parser.add_argument("--src", default=str(common.ci.CASSANDRA_DIR))
    parser.add_argument("--label", required=True)
    parser.add_argument("--jdk")
    parser.add_argument("--repeat", type=int, default=10)
    parser.add_argument("--submit", action="store_true")
    parser.add_argument("step")
    parser.add_argument("test")
    args = parser.parse_args()
    if args.repeat < 1 or "\n" in args.test:
        parser.error("give a positive repetition count and one test expression")
    if not (common.CLASS_STEPS.fullmatch(args.step) or common.PYTHON_DTEST_STEPS.fullmatch(args.step)):
        parser.error(f"{args.step} runs the whole step whatever the test expression")
    options = []
    for key in ("config", "hosts", "remote_home", "results_dir"):
        if getattr(args, key):
            options += ["--" + key.replace("_", "-"), getattr(args, key)]
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "soak.map"
        path.write_text(f"{args.step} {args.test}\n" * args.repeat)
        options += ["submit" if args.submit else "run", "--src", args.src, "--label", args.label,
                    "-p", "custom", "-e", re.escape(args.step), "--test-map", str(path), "--no-fail-fast"]
        if args.jdk:
            options += ["--jdk", args.jdk]
        return common.ci.main(options)


if __name__ == "__main__":
    sys.exit(main())
