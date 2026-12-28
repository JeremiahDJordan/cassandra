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

package org.apache.cassandra.service.accord.txn;

import java.util.Collections;
import java.util.Map;

import com.google.common.collect.ImmutableMap;

import org.apache.cassandra.cql3.FunctionContext;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.RowUpdateBuilder;
import org.apache.cassandra.cql3.terms.Lists;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.utils.TimeUUID;

import static java.util.concurrent.TimeUnit.MICROSECONDS;

public class AccordUpdateParameters
{
    private final TxnData data;
    private final QueryOptions options;
    private final long timestamp;

    public AccordUpdateParameters(TxnData data, QueryOptions options, long timestamp)
    {
        this.data = data;
        this.options = options;
        this.timestamp = timestamp;
    }

    static class AccordUpdateBuilder extends RowUpdateBuilder implements FunctionContext.PartialFunctionContext
    {
        // not the timestamp of the statement, as an element would be in the wrong place of the list then
        private final long executeAtMicros;
        // a batch can add elements to the same list more than once, so each statement has its own numbers
        private long timeUuidNanos;
        private long prependTimeUuidNanos;

        public AccordUpdateBuilder(long executeAtMicros, int statementIndex, TableMetadata metadata, ClientState clientState, QueryOptions options, long timestamp, long nowInSec, int ttl, Map<DecoratedKey, Partition> prefetchedRows) throws InvalidRequestException
        {
            super(metadata, clientState, options, timestamp, nowInSec, ttl, prefetchedRows);
            this.executeAtMicros = executeAtMicros;
            this.timeUuidNanos = (long) statementIndex << 32;
            this.prependTimeUuidNanos = -timeUuidNanos;
        }

        @Override
        public byte[] nextTimeUUIDAsBytes()
        {
            return TimeUUID.toBytes(Ballot.unixMicrosToMsb(executeAtMicros), TimeUUIDType.signedBytesToNativeLong(timeUuidNanos++));
        }

        // each node that executes the transaction has to give the elements the same UUIDs
        @Override
        public byte[][] prependTimeUUIDsAsBytes(int count)
        {
            long msb = Ballot.unixMicrosToMsb(Lists.Prepender.prependMicros(executeAtMicros));
            byte[][] uuids = new byte[count][];
            for (int i = count - 1; i >= 0; i--)
                uuids[i] = TimeUUID.toBytes(msb, TimeUUIDType.signedBytesToNativeLong(--prependTimeUuidNanos));
            return uuids;
        }

        public long nowMicros()
        {
            return timestamp;
        }
    }

    public TxnData getData()
    {
        return data;
    }

    /**
     * @param overrideTimestamp a custom timestamp, or {@link TxnWrite#NO_TIMESTAMP} to use the transaction's timestamp
     * @param ttl the ttl to use unconditionally (up to caller to get default if necessary)
     */
    public RowUpdateBuilder updateBuilder(TableMetadata metadata, DecoratedKey dk, int rowIndex, long overrideTimestamp, int ttl)
    {
        // This is currently only used by Guardrails, but this logically have issues with Accord as drifts in config
        // values could cause unexpected issues in Accord. (ex. some nodes reject writes while others accept)
        // For the time being, guardrails are disabled for Accord queries.
        ClientState disabledGuardrails = ClientState.forInternalCalls();

        return new AccordUpdateBuilder(timestamp,
                                       rowIndex,
                                       metadata,
                                       disabledGuardrails,
                                       options,
                                       overrideTimestamp == TxnWrite.NO_TIMESTAMP ? timestamp : overrideTimestamp,
                                       MICROSECONDS.toSeconds(timestamp),
                                       ttl,
                                       prefetchRow(dk, rowIndex));
    }

    private Map<DecoratedKey, Partition> prefetchRow(DecoratedKey dk, int index)
    {
        if (data != null)
        {
            for (Map.Entry<Integer, TxnDataValue> e : data.entrySet())
            {
                int name = e.getKey();
                TxnDataKeyValue value = (TxnDataKeyValue)e.getValue();
                switch (TxnData.txnDataNameKind(name))
                {
                    case CAS_READ:
                        // if none of the rows exists, only the read for the static row can have a result
                        TxnDataValue casRead = data.get(TxnData.txnDataName(TxnData.TxnDataNameKind.CAS_READ));
                        if (casRead == null)
                            casRead = data.get(TxnData.casStaticReadName());
                        return casRead == null ? Collections.emptyMap() : ImmutableMap.of(dk, (TxnDataKeyValue)casRead);
                    case AUTO_READ:
                        if (TxnData.txnDataNameIndex(name) == index)
                            return ImmutableMap.of(dk, value);
                    default:
                }
            }
        }
        return Collections.emptyMap();
    }
}
