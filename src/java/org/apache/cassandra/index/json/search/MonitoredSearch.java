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

package org.apache.cassandra.index.json.search;

import java.util.function.Supplier;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.monitoring.MonitorableImpl;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * One request of a sorted or ranked query on a node, for the log of slow queries and of those whose time was over. The
 * command itself can't be used for it, as several requests have it at the same time.
 */
final class MonitoredSearch extends MonitorableImpl
{
    private final Supplier<String> command;
    private final String part;
    private final boolean isForRows;
    private final PageLimit work;

    /**
     * @param part of the query that the request is for
     * @param isForRows whether it can read rows of the table
     * @param createdAtNanos when the request was made, so that the time is in it for which it waits
     */
    MonitoredSearch(Supplier<String> command, String part, boolean isForRows, PageLimit work, InetAddressAndPort coordinator, long createdAtNanos)
    {
        this.command = command;
        this.part = part;
        this.isForRows = isForRows;
        this.work = work;
        long timeout = work.expiresAtNanos == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(0, work.expiresAtNanos - createdAtNanos);
        setMonitoringTime(createdAtNanos, !coordinator.equals(FBUtilities.getBroadcastAddressAndPort()), timeout, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
    }

    <T> T run(Supplier<T> search)
    {
        try
        {
            return search.get();
        }
        finally
        {
            end();
        }
    }

    /**
     * To be called when the request has its answer, also after {@link #run}, as a search can end before it begins.
     */
    void end()
    {
        // A coordinator can stop the search at the deadline before the sampled clock has reached it.
        if (!QueryContext.DISABLE_TIMEOUT && work.remainingNanos() <= 0)
            abort();
        if (isInProgress())
            complete();
    }

    @Override
    public String name()
    {
        return command.get();
    }

    @Override
    public ExecutionInfo executionInfo()
    {
        return CassandraRelevantProperties.MONITORING_EXECUTION_INFO_ENABLED.getBoolean() ? executionInfo(part, isForRows, work) : ExecutionInfo.EMPTY;
    }

    static ExecutionInfo executionInfo(String part, boolean isForRows, PageLimit work)
    {
        // the limit goes on being used by the search
        long steps = work.usedSteps();
        String rows = isForRows ? ", rowsFetched: " + work.rowsRead() + ", rowsReturned: " + work.rowsFound() : "";
        return unique -> '\n' + ExecutionInfo.INDENT + (unique ? "JSON index " : "JSON index, slowest ") + part + ": " + steps +
                         " steps of " + PageLimit.maxSteps() + " that the page can use on this node" + rows;
    }
}
