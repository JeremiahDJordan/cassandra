/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tools.nodetool;

import io.airlift.airline.Arguments;
import io.airlift.airline.Command;

import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool.NodeToolCmd;

@Command(name = "setindexbuildthroughput", description = "Set the MiB/s throughput cap for SAI index builds in the system, or 0 to disable throttling")
public class SetIndexBuildThroughput extends NodeToolCmd
{
    @Arguments(title = "index_build_throughput", usage = "<value_in_mib>", description = "Value in MiB/s, 0 to disable throttling", required = true)
    private Integer indexBuildThroughput = null;

    @Override
    public void execute(NodeProbe probe)
    {
        probe.setIndexBuildThroughput(indexBuildThroughput);
    }
}
