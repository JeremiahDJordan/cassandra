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

import java.util.HashMap;
import java.util.Map;

import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.RequestFailureReason;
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
 *
 * Pre-4.0 peers (DSE 6 mode) name params by alias; params without one are not sent to them.
 */
public enum ParamType
{
    FORWARD_TO                       (0,  "FWD_TO",        ForwardingInfo.serializer),
    RESPOND_TO                       (1,  "FWD_FRM",       fwdFrmSerializer),

    /** Pre-4.0 only: marks a failure response (DSE 6 compatibility). */
    FAILURE_RESPONSE                 (2,  "FAIL",          LegacyFlag.serializer),
    /** Pre-4.0 only: the reason of a failure response (DSE 6 compatibility). */
    FAILURE_REASON                   (3,  "FAIL_REASON",   RequestFailureReason.serializer),
    /** Pre-4.0 only: the {@link MessageFlag#CALL_BACK_ON_FAILURE} flag (DSE 6 compatibility). */
    FAILURE_CALLBACK                 (4,  "CAL_BAC",       LegacyFlag.serializer),

    TRACE_SESSION                    (5,  "TraceSession",  TimeUUID.Serializer.instance),
    TRACE_TYPE                       (6,  "TraceType",     Tracing.traceTypeSerializer),

    /** Pre-4.0 only: the {@link MessageFlag#TRACK_REPAIRED_DATA} flag (DSE 6 compatibility). */
    TRACK_REPAIRED_DATA              (7,  "TrackRepaired", LegacyFlag.serializer),

    TOMBSTONE_FAIL                   (8,  Int32Serializer.serializer),
    TOMBSTONE_WARNING                (9,  Int32Serializer.serializer),
    LOCAL_READ_SIZE_FAIL             (10, Int64Serializer.serializer),
    LOCAL_READ_SIZE_WARN             (11, Int64Serializer.serializer),
    ROW_INDEX_READ_SIZE_FAIL         (12, Int64Serializer.serializer),
    ROW_INDEX_READ_SIZE_WARN         (13, Int64Serializer.serializer),
    CUSTOM_MAP                       (14, "CUSTOM",        CustomParamsSerializer.serializer),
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
    TRACE_KEYSPACE                   (100, "TraceKeyspace", StringSerializer.serializer),
    /**
     * Failure response messages contain verb name of the incoming message.
     */
    REQUEST_VERB_NAME                (101, StringSerializer.serializer),
    ;

    final int id;
    /** The pre-4.0 name of the param, or null when the param does not exist in that dialect. */
    @Nullable
    final String legacyAlias;
    final IVersionedSerializer serializer;

    ParamType(int id, IVersionedSerializer serializer)
    {
        this(id, null, serializer);
    }

    ParamType(int id, String legacyAlias, IVersionedSerializer serializer)
    {
        if (id < 0)
            throw new IllegalArgumentException("ParamType id must be non-negative");

        this.id = id;
        this.legacyAlias = legacyAlias;
        this.serializer = serializer;
    }

    private static final ParamType[] idToTypeMap;
    private static final Map<String, ParamType> aliasToTypeMap;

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
        Map<String, ParamType> aliasMap = new HashMap<>();

        for (ParamType type : types)
        {
            if (idMap[type.id] != null)
                throw new RuntimeException("Two ParamType-s that map to the same id: " + type.id);
            idMap[type.id] = type;

            if (type.legacyAlias != null && aliasMap.put(type.legacyAlias, type) != null)
                throw new RuntimeException("Two ParamType-s that map to the same legacy alias: " + type.legacyAlias);
        }

        // the pre-4.0-only params are never sent from 4.0 on: a value under one of their ids is skipped
        for (ParamType type : types)
            if (type.isPre40Only())
                idMap[type.id] = null;

        idToTypeMap = idMap;
        aliasToTypeMap = aliasMap;
    }

    /** True for the params that exist only in the pre-4.0 dialect: the message flags and the failure responses of 3.0. */
    boolean isPre40Only()
    {
        return this == FAILURE_RESPONSE || this == FAILURE_REASON || this == FAILURE_CALLBACK || this == TRACK_REPAIRED_DATA;
    }

    /** The param a pre-4.0 peer named by this alias, or null when the alias is unknown (the value is skipped). */
    @Nullable
    static ParamType lookUpByAlias(String alias)
    {
        return aliasToTypeMap.get(alias);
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

        boolean dataStax40 = MessagingService.isDataStax40(version);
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
        if (MessagingService.isDataStax40(version))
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
        if (id < 0)
            throw new IllegalArgumentException("ParamType id must be non-negative (got " + id + ')');

        if (!MessagingService.isVersion60OrLater(version))
        {
            boolean dataStax40 = MessagingService.isDataStax40(version);
            if (id == (dataStax40 ? DS_40_TRACE_KEYSPACE_ID : DS_50_TRACE_KEYSPACE_ID))
                return TRACE_KEYSPACE;
            if (id == (dataStax40 ? DS_40_REQUEST_VERB_NAME_ID : DS_50_REQUEST_VERB_NAME_ID))
                return REQUEST_VERB_NAME;
        }
        else if (id == SNAPSHOT_RANGES.id)
        {
            return null;
        }
        return id < idToTypeMap.length ? idToTypeMap[id] : null;
    }
}
