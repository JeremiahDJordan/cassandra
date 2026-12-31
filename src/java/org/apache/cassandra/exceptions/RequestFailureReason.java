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
package org.apache.cassandra.exceptions;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.json.search.RowsNotComparedException;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.search.TooManySearchesException;
import org.apache.cassandra.index.sai.plan.QueryReferencingTooManyIndexesException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;

public enum RequestFailureReason
{
    UNKNOWN                  (0),
    READ_TOO_MANY_TOMBSTONES (1),
    TIMEOUT                  (2),
    INCOMPATIBLE_SCHEMA      (3),
    READ_SIZE                (4),
    NODE_DOWN                (5),
    INDEX_NOT_AVAILABLE      (6),
    READ_TOO_MANY_INDEXES    (7),
    TRUNCATE_FAILED          (12),
    // The following codes are not present in Apache Cassandra's RequestFailureReason
    // We should add new codes in HCD (which do not exist in Apache Cassandra) only with big numbers, to avoid conflicts
    UNKNOWN_COLUMN           (500),
    UNKNOWN_TABLE            (501),
    REMOTE_STORAGE_FAILURE   (502),
    INDEX_BUILD_IN_PROGRESS  (503),
    /**
     * The index uses an old version that doesn't support the requested feature.
     * The problematic old index version can be being used by either the entire index or only some sstables.
     * Enabling the feature requires setting the right index version and running a sstable upgrade.
     */
    FEATURE_NEEDS_INDEX_REBUILD(504),
    INDEX_SEARCH_TOO_EXPENSIVE(505),
    INDEX_TOO_MANY_SEARCHES(506),
    INDEX_COMPARING_SSTABLES(507);

    public static final Serializer serializer = new Serializer();

    public final int code;

    RequestFailureReason(int code)
    {
        this.code = code;
    }

    public int codeForNativeProtocol()
    {
        // We explicitly indicated in the protocol spec that drivers should not error out on unknown code, and we
        // currently support a superset of the OSS codes, so we don't yet worry about the version.
        return code;
    }

    private static final Map<Integer, RequestFailureReason> codeToReasonMap = new HashMap<>();
    private static final Map<Class<? extends Throwable>, RequestFailureReason> exceptionToReasonMap = new HashMap<>();

    static
    {
        RequestFailureReason[] reasons = values();

        for (RequestFailureReason reason : reasons)
        {
            if (codeToReasonMap.put(reason.code, reason) != null)
                throw new RuntimeException("Two RequestFailureReason-s that map to the same code: " + reason.code);
        }

        exceptionToReasonMap.put(TombstoneOverwhelmingException.class, READ_TOO_MANY_TOMBSTONES);
        exceptionToReasonMap.put(QueryReferencingTooManyIndexesException.class, READ_TOO_MANY_INDEXES);
        exceptionToReasonMap.put(IncompatibleSchemaException.class, INCOMPATIBLE_SCHEMA);
        exceptionToReasonMap.put(AbortedOperationException.class, TIMEOUT);
        exceptionToReasonMap.put(IndexNotAvailableException.class, INDEX_NOT_AVAILABLE);
        exceptionToReasonMap.put(UnknownColumnException.class, UNKNOWN_COLUMN);
        exceptionToReasonMap.put(UnknownTableException.class, UNKNOWN_TABLE);
        exceptionToReasonMap.put(IndexBuildInProgressException.class, INDEX_BUILD_IN_PROGRESS);
        exceptionToReasonMap.put(FeatureNeedsIndexRebuildException.class, FEATURE_NEEDS_INDEX_REBUILD);
        exceptionToReasonMap.put(TruncateException.class, TRUNCATE_FAILED);
        exceptionToReasonMap.put(SearchTooExpensiveException.class, INDEX_SEARCH_TOO_EXPENSIVE);
        exceptionToReasonMap.put(TooManySearchesException.class, INDEX_TOO_MANY_SEARCHES);
        exceptionToReasonMap.put(RowsNotComparedException.class, INDEX_COMPARING_SSTABLES);

        if (exceptionToReasonMap.size() != reasons.length-4)
            throw new RuntimeException("A new RequestFailureReasons was probably added and you may need to update the exceptionToReasonMap");
    }

    public static RequestFailureReason fromCode(int code)
    {
        if (code < 0)
            throw new IllegalArgumentException("RequestFailureReason code must be non-negative (got " + code + ')');

        // be forgiving and return UNKNOWN if we aren't aware of the code - for forward compatibility
        return codeToReasonMap.getOrDefault(code, UNKNOWN);
    }

    public static RequestFailureReason forException(Throwable t)
    {
        RequestFailureReason r = exceptionToReasonMap.get(t.getClass());
        if (r != null)
            return r;

        for (Map.Entry<Class<? extends Throwable>, RequestFailureReason> entry : exceptionToReasonMap.entrySet())
            if (entry.getKey().isInstance(t))
                return entry.getValue();

        return UNKNOWN;
    }

    /** The highest code the pre-4.0 dialect knows; any other reason is sent there as {@link #UNKNOWN}. */
    private static final int MAX_PRE40_CODE = READ_TOO_MANY_TOMBSTONES.code;

    private static int pre40Code(RequestFailureReason reason)
    {
        return reason.code <= MAX_PRE40_CODE ? reason.code : UNKNOWN.code;
    }

    /**
     * The reason of a code DSE 6 sends below 4.0, from its own table, which it uses at 12
     * ({@link DseCompat#pre40HandshakeVersion}): 1 too many tombstones, 2 index not available, 5 unknown table and
     * 7 unknown column are reasons here too, 6 unknown keyspace is reported here as an incompatible schema; its other
     * codes (3 CDC segment full, 4 counter forwarding failure, its own from 256) are not.
     */
    private static RequestFailureReason fromDse6Code(int code)
    {
        switch (code)
        {
            case 1: return READ_TOO_MANY_TOMBSTONES;
            case 2: return INDEX_NOT_AVAILABLE;
            case 5: return UNKNOWN_TABLE;
            case 6: return INCOMPATIBLE_SCHEMA;
            case 7: return UNKNOWN_COLUMN;
            default: return UNKNOWN;
        }
    }

    public static final class Serializer implements IVersionedSerializer<RequestFailureReason>
    {
        private Serializer()
        {
        }

        @Override
        public void serialize(RequestFailureReason reason, DataOutputPlus out, int version) throws IOException
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= VERSION_40;
            if (pre40)
                out.writeShort(pre40Code(reason));
            else
                out.writeUnsignedVInt32(codeFor(reason, version));
        }

        @Override
        public RequestFailureReason deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= VERSION_40;
            if (pre40 && DseCompat.isDse6())
                return fromDse6Code(in.readUnsignedShort());
            return fromCode(pre40 ? in.readUnsignedShort() : in.readUnsignedVInt32());
        }

        @Override
        public long serializedSize(RequestFailureReason reason, int version)
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= VERSION_40;
            return pre40 ? 2 : VIntCoding.computeUnsignedVIntSize(codeFor(reason, version));
        }

        /**
         * Apache Cassandra nodes (messaging versions below {@code VERSION_DS_10}) don't know
         * {@link #UNKNOWN_COLUMN} and {@link #UNKNOWN_TABLE}, and report their exceptions as {@link #INCOMPATIBLE_SCHEMA}.
         */
        private static int codeFor(RequestFailureReason reason, int version)
        {
            if (version < VERSION_DS_10 && (reason == UNKNOWN_COLUMN || reason == UNKNOWN_TABLE))
                return INCOMPATIBLE_SCHEMA.code;
            return reason.code;
        }
    }
}
