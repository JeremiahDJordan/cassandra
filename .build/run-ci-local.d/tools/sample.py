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
"""Print host or container measurements as tab-separated values."""
import sys
import time

import common

HOST = r"""
read -r _ u n s i w q sq st _ < /proc/stat
echo $((u+n+s+q+sq+st)) $((u+n+s+i+w+q+sq+st)) $(cut -d' ' -f1 /proc/loadavg) \
  $(awk '/MemTotal/ {t=$2} /MemAvailable/ {a=$2} END {printf "%.1f %.1f", (t-a)/1048576, a/1048576}' /proc/meminfo)
"""
CONTAINERS = r"""
for f in "$home"/runs/*/jobs/*/cids/*.cid; do
  [ -s "$f" ] || continue
  cid=$(cat "$f")
  job=${f%/cids/*}
  label=${job%/jobs/*}
  engine=$(cat "$job.runtime") || continue
  case "$engine" in docker|podman) ;; *) continue ;; esac
  pid=$("$engine" inspect --format '{{.State.Pid}}' "$cid" 2>/dev/null) || continue
  cg=$(sed -n 's/^0:://p' "/proc/$pid/cgroup" 2>/dev/null)
  [ -n "$cg" ] || continue
  d="/sys/fs/cgroup$cg"
  [ -r "$d/cpu.stat" ] || continue
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "${label##*/}" "${job##*/}" "$cid" "$(stat -c %Y "$f")" \
    "$(awk '/^usage_usec/ {print $2}' "$d/cpu.stat")" "$(cat "$d/memory.peak" 2>/dev/null || cat "$d/memory.current")" \
    "$(awk '/^anon / {print $2}' "$d/memory.stat")" "$(awk '{print ($1 == "max" ? 0 : $1 / $2)}' "$d/cpu.max")"
done
"""


def main():
    parser = common.parser(__doc__)
    parser.add_argument("--hosts")
    parser.add_argument("--remote-home")
    parser.add_argument("--seconds", type=float, default=0)
    parser.add_argument("--interval", type=float, default=30)
    parser.add_argument("--containers", action="store_true")
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be positive")
    common.settings(args)
    hosts = common.ci.load_hosts(args.hosts, args.remote_home)
    previous = {}
    fields = "label job name start usage_usec mem_peak anon cpus" if args.containers else \
             "cpu_busy_pct load1 mem_used_gb mem_avail_gb units_used"
    print("time", "host", *fields.split(), sep="\t")
    end = time.monotonic() + args.seconds
    while True:
        for host in hosts:
            now = int(time.time())
            try:
                if args.containers:
                    cmd = f"home={host.remote.home}\n" + CONTAINERS
                    for row in host.run(cmd).stdout.decode().splitlines():
                        print(now, host.name, row, sep="\t", flush=True)
                else:
                    busy, total, *memory = host.run(HOST).stdout.decode().split()
                    busy, total = int(busy), int(total)
                    last, ticks = previous.get(host.name, (0, 0))
                    previous[host.name] = busy, total
                    slots = host.run(host.remote.job("capacity"), check=False).stdout.split()
                    used = int(slots[1]) - int(slots[0]) if len(slots) == 2 else "-"
                    pct = 100 * (busy - last) / max(1, total - ticks)
                    print(now, host.name, f"{pct:.1f}", *memory, used, sep="\t", flush=True)
            except (common.ci.HostError, ValueError) as e:
                print(f"{host}: {e}", file=sys.stderr)
        if time.monotonic() >= end:
            return
        time.sleep(min(args.interval, max(0, end - time.monotonic())))


if __name__ == "__main__":
    main()
