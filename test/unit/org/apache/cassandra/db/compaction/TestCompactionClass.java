/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.compaction;

import java.util.Map;

public class TestCompactionClass extends SizeTieredCompactionStrategy
{
    int periodicReportsCalled = 0;
    /** Runs at the start of each periodic report, if set. */
    volatile Runnable onPeriodicReport;
    /** Runs at the start of each call to {@link #getMaxOverlapsMap()}, if set. */
    volatile Runnable onGetMaxOverlapsMap;
    /** Runs at the start of each shutdown, if set. */
    volatile Runnable onShutdown;

    public TestCompactionClass(CompactionStrategyFactory factory, Map<String, String> options)
    {
        super(factory, options);
    }

    @Override
    public void periodicReport()
    {
        Runnable action = onPeriodicReport;
        if (action != null)
            action.run();
        super.periodicReport();
        ++periodicReportsCalled;
    }

    @Override
    public Map<String, String> getMaxOverlapsMap()
    {
        Runnable action = onGetMaxOverlapsMap;
        if (action != null)
            action.run();
        return super.getMaxOverlapsMap();
    }

    @Override
    public void shutdown()
    {
        Runnable action = onShutdown;
        if (action != null)
            action.run();
        super.shutdown();
    }
}
