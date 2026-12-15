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
"""Compare failing testcases with one or more baselines."""
import common


def main():
    parser = common.parser(__doc__)
    parser.add_argument("label")
    parser.add_argument("baseline", nargs="+")
    args = parser.parse_args()
    results = common.settings(args)
    tests = common.outcomes(results, args.label)
    baselines = [common.outcomes(results, label) for label in args.baseline]
    print("step", "class", "test", *args.baseline, sep="\t")
    for case in sorted(tests):
        if tests[case] == "FAIL":
            print(*case, *(base.get(case, "-") for base in baselines), sep="\t")


if __name__ == "__main__":
    main()
