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
"""Print a test map of failing classes by step, for the steps that select classes."""
import collections
import re
import sys

import common


def main():
    parser = common.parser(__doc__)
    parser.add_argument("label")
    parser.add_argument("steps", nargs="?", default=".*")
    args = parser.parse_args()
    classes, other = collections.defaultdict(set), set()
    for (step, cls, _), outcome in common.outcomes(common.settings(args), args.label).items():
        if outcome == "FAIL" and re.fullmatch(args.steps, step):
            name = cls.split(".")[-1].split("$")[0]
            if not common.CLASS_STEPS.fullmatch(step):
                other.add(step)
            elif name:
                classes[step].add(f"/{name}.java")
    for step in sorted(other):
        print(f"{step}: failures left out, the step does not select Java classes", file=sys.stderr)
    for step in sorted(classes):
        print(step, ",".join(sorted(classes[step])))


if __name__ == "__main__":
    main()
