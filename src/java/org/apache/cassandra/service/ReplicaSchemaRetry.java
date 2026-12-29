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
package org.apache.cassandra.service;

import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Decides whether a request that failed because replicas don't know its table or a column yet is sent again. Such a
 * replica fetches the schema change when it refuses the request. The pause holds the thread of the request, as waiting for
 * the replicas does, so there are only a few, which all partitions and ranges of the request share.
 */
public final class ReplicaSchemaRetry
{
    private static final long[] PAUSES_MILLIS = { 25, 50, 100, 200, 400 };

    private final Dispatcher.RequestTime requestTime;
    private int pauses;

    public ReplicaSchemaRetry(Dispatcher.RequestTime requestTime)
    {
        this.requestTime = requestTime;
    }

    /**
     * The number of pauses so far. A failed attempt that was sent before the last one is sent again without a pause.
     */
    public int pauses()
    {
        return pauses;
    }

    public boolean pauseBeforeRetry(ReadFailureException failure, ReadCommand command, int pausesWhenSent)
    {
        return isOnlyMissingSchema(failure)
               && isKnown(command.metadata().id, command.columnFilter().fetchedColumns())
               && pause(command.verb(), pausesWhenSent);
    }

    public boolean pauseBeforeRetry(WriteFailureException failure, Mutation mutation, int pausesWhenSent)
    {
        if (!isOnlyMissingSchema(failure))
            return false;

        for (PartitionUpdate update : mutation.getPartitionUpdates())
        {
            if (!isKnown(update.metadata().id, update.columns()))
                return false;
        }
        return pause(Verb.MUTATION_REQ, pausesWhenSent);
    }

    private static boolean isOnlyMissingSchema(RequestFailureException failure)
    {
        for (RequestFailureReason reason : failure.failureReasonByEndpoint.values())
        {
            if (reason != RequestFailureReason.INCOMPATIBLE_SCHEMA)
                return false;
        }
        return !failure.failureReasonByEndpoint.isEmpty();
    }

    // the table or column can have been dropped meanwhile
    private static boolean isKnown(TableId id, RegularAndStaticColumns columns)
    {
        TableMetadata table = Schema.instance.getTableMetadata(id);
        if (table == null)
            return false;

        for (ColumnMetadata column : columns)
        {
            if (table.getColumn(column.name) == null)
                return false;
        }
        return true;
    }

    private boolean pause(Verb verb, int pausesWhenSent)
    {
        long remainingNanos = requestTime.computeTimeout(nanoTime(), verb.expiresAfterNanos());
        if (pausesWhenSent < pauses)
            return remainingNanos > 0;

        if (pauses == PAUSES_MILLIS.length)
            return false;

        long pauseNanos = TimeUnit.MILLISECONDS.toNanos(PAUSES_MILLIS[pauses]);
        if (remainingNanos <= pauseNanos)
            return false;

        pauses++;
        Tracing.trace("Replicas don't know the latest schema yet, will retry in {} ms", TimeUnit.NANOSECONDS.toMillis(pauseNanos));
        Uninterruptibles.sleepUninterruptibly(pauseNanos, TimeUnit.NANOSECONDS);
        return true;
    }
}
