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
package org.apache.cassandra.net;

import java.util.Map;

import javax.annotation.Nullable;

import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.service.accord.debug.AccordRemoteTracing;
import org.apache.cassandra.service.writes.thresholds.WriteThresholdMapSerializer;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.Int32Serializer;
import org.apache.cassandra.utils.Int64Serializer;
import org.apache.cassandra.utils.RangesSerializer;
import org.apache.cassandra.utils.StringSerializer;
import org.apache.cassandra.utils.TimeUUID;

import static java.lang.Math.max;
import static org.apache.cassandra.locator.InetAddressAndPort.FwdFrmSerializer.fwdFrmSerializer;

/**
 * Type names and serializers for various parameters that can be put in {@link Message} params map.
 *
 * It should be safe to add new params without bumping messaging version - {@link Message} serializer
 * will skip over any params it doesn't recognise.
 *
 * Please don't add boolean params here. Extend and use {@link MessageFlag} instead.
 *
 * Do not re-use old, nor fill gaps in the sequence of, ids.  New IDs must be higher.
 */
public enum ParamType
{
    FORWARD_TO                       (0,  ForwardingInfo.serializer),
    RESPOND_TO                       (1,  fwdFrmSerializer),

    TRACE_SESSION                    (5,  TimeUUID.Serializer.instance),
    TRACE_TYPE                       (6,  Tracing.traceTypeSerializer),

    TOMBSTONE_FAIL                   (8,  Int32Serializer.serializer),
    TOMBSTONE_WARNING                (9,  Int32Serializer.serializer),
    LOCAL_READ_SIZE_FAIL             (10, Int64Serializer.serializer),
    LOCAL_READ_SIZE_WARN             (11, Int64Serializer.serializer),
    ROW_INDEX_READ_SIZE_FAIL         (12, Int64Serializer.serializer),
    ROW_INDEX_READ_SIZE_WARN         (13, Int64Serializer.serializer),
    CUSTOM_MAP                       (14, CustomParamsSerializer.serializer),
    /**
     * Ranges of a diagnostic snapshot, for nodes without the 6.0 serialization changes; later nodes carry them in
     * {@link org.apache.cassandra.db.SnapshotCommand}.
     */
    SNAPSHOT_RANGES                  (15, RangesSerializer.serializer),
    TOO_MANY_REFERENCED_INDEXES_WARN (16, Int32Serializer.serializer),
    TOO_MANY_REFERENCED_INDEXES_FAIL (17, Int32Serializer.serializer),
    WRITE_SIZE_WARN                  (18, WriteThresholdMapSerializer.serializer),
    WRITE_TOMBSTONE_WARN             (19, WriteThresholdMapSerializer.serializer),
    ACCORD_TRACING                   (20, AccordRemoteTracing.tracingSerializer),

    // DataStax-only params use ids from 100; DataStax 5.0 nodes use 18 and 19 for the next two, DataStax 4.0 nodes 8
    // and 9
    /**
     * Messages with tracing sessions are decorated with the traced keyspace.
     */
    TRACE_KEYSPACE                   (100, StringSerializer.serializer),
    /**
     * Failure response messages contain verb name of the incoming message.
     */
    REQUEST_VERB_NAME                (101, StringSerializer.serializer),
    ;

    final int id;
    final IVersionedSerializer serializer;

    ParamType(int id, IVersionedSerializer serializer)
    {
        if (id < 0)
            throw new IllegalArgumentException("ParamType id must be non-negative");

        this.id = id;
        this.serializer = serializer;
    }

    private static final ParamType[] idToTypeMap;

    /** The ids of {@link #TRACE_KEYSPACE} and {@link #REQUEST_VERB_NAME} on DataStax 4.0 nodes. */
    private static final int DS_40_TRACE_KEYSPACE_ID = 8;
    private static final int DS_40_REQUEST_VERB_NAME_ID = 9;
    /** The ids of {@link #TRACE_KEYSPACE} and {@link #REQUEST_VERB_NAME} on DataStax 5.0-based nodes. */
    private static final int DS_50_TRACE_KEYSPACE_ID = 18;
    private static final int DS_50_REQUEST_VERB_NAME_ID = 19;

    static
    {
        ParamType[] types = values();

        int max = -1;
        for (ParamType t : types)
            max = max(t.id, max);

        ParamType[] idMap = new ParamType[max + 1];

        for (ParamType type : types)
        {
            if (idMap[type.id] != null)
                throw new RuntimeException("Two ParamType-s that map to the same id: " + type.id);
            idMap[type.id] = type;

        }

        idToTypeMap = idMap;
    }

    /**
     * The id of this param in messages to nodes on the given messaging version, or -1 if it can't be sent to them:
     * nodes on versions without the 6.0 serialization changes (see {@link MessagingService#isVersion60OrLater}) don't
     * know the params of Apache Cassandra 6.0, and those that are DataStax nodes use other ids for
     * {@link #TRACE_KEYSPACE} and {@link #REQUEST_VERB_NAME}: DataStax 5.0 those of {@link #WRITE_SIZE_WARN} and
     * {@link #WRITE_TOMBSTONE_WARN}, DataStax 4.0 those of {@link #TOMBSTONE_FAIL} and {@link #TOMBSTONE_WARNING},
     * which it doesn't know. Nodes with the 6.0 changes don't know {@link #SNAPSHOT_RANGES}. {@link #sendableCount}
     * leaves out the same params from its count.
     */
    int idFor(int version)
    {
        if (MessagingService.isVersion60OrLater(version))
            return this == SNAPSHOT_RANGES ? -1 : id;

        boolean dataStax40 = isDataStax40(version);
        switch (this)
        {
            case TRACE_KEYSPACE:
                return dataStax40 ? DS_40_TRACE_KEYSPACE_ID : DS_50_TRACE_KEYSPACE_ID;
            case REQUEST_VERB_NAME:
                return dataStax40 ? DS_40_REQUEST_VERB_NAME_ID : DS_50_REQUEST_VERB_NAME_ID;
            case TOMBSTONE_FAIL:
            case TOMBSTONE_WARNING:
                return dataStax40 ? -1 : id;
            case WRITE_SIZE_WARN:
            case WRITE_TOMBSTONE_WARN:
                return -1;
            default:
                return id;
        }
    }

    /**
     * The number of the given params that can be sent to nodes on the given messaging version (see {@link #idFor}).
     */
    static int sendableCount(Map<ParamType, ?> params, int version)
    {
        int count = params.size();
        if (count == 0)
            return 0;

        if (MessagingService.isVersion60OrLater(version))
            return params.containsKey(SNAPSHOT_RANGES) ? count - 1 : count;

        if (params.containsKey(WRITE_SIZE_WARN))
            count--;
        if (params.containsKey(WRITE_TOMBSTONE_WARN))
            count--;
        if (isDataStax40(version))
        {
            if (params.containsKey(TOMBSTONE_FAIL))
                count--;
            if (params.containsKey(TOMBSTONE_WARNING))
                count--;
        }
        return count;
    }

    /**
     * The param with the given id in a message from a node on the given messaging version (see {@link #idFor}), or
     * {@code null} if it's unknown.
     */
    @Nullable
    static ParamType lookUpById(int id, int version)
    {
        if (!MessagingService.isVersion60OrLater(version))
        {
            boolean dataStax40 = isDataStax40(version);
            if (id == (dataStax40 ? DS_40_TRACE_KEYSPACE_ID : DS_50_TRACE_KEYSPACE_ID))
                return TRACE_KEYSPACE;
            if (id == (dataStax40 ? DS_40_REQUEST_VERB_NAME_ID : DS_50_REQUEST_VERB_NAME_ID))
                return REQUEST_VERB_NAME;
        }
        else if (id == SNAPSHOT_RANGES.id)
        {
            return null;
        }
        return lookUpById(id);
    }

    /**
     * Whether the given messaging version is DataStax 4.0's ({@link MessagingService#VERSION_DS_10} to
     * {@link MessagingService#VERSION_DS_12}).
     */
    private static boolean isDataStax40(int version)
    {
        return version >= MessagingService.VERSION_DS_10 && version < MessagingService.VERSION_DS_20;
    }

    @Nullable
    static ParamType lookUpById(int id)
    {
        if (id < 0)
            throw new IllegalArgumentException("ParamType id must be non-negative (got " + id + ')');

        return id < idToTypeMap.length ? idToTypeMap[id] : null;
    }

}
