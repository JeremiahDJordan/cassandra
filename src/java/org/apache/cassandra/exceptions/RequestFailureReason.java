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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;

import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.tcm.NotCMSException;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_DSE_68;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_30;

public enum RequestFailureReason
{
    UNKNOWN                                 (0),
    READ_TOO_MANY_TOMBSTONES                (1),
    TIMEOUT                                 (2),
    INCOMPATIBLE_SCHEMA                     (3),
    READ_SIZE                               (4),
    // below reason is only logged, but it does not have associated exception
    NODE_DOWN                               (5),
    INDEX_NOT_AVAILABLE                     (6),
    // below reason does not have an associated exception
    READ_TOO_MANY_INDEXES                   (7),
    NOT_CMS                                 (8),
    INVALID_ROUTING                         (9),
    COORDINATOR_BEHIND                      (10),
    RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM   (11),
    TRUNCATE_FAILED                         (12),
    // The following codes are not present in Apache Cassandra's RequestFailureReason
    // We should add new codes in HCD (which do not exist in Apache Cassandra) only with big numbers, to avoid conflicts
    UNKNOWN_COLUMN                          (500),
    UNKNOWN_TABLE                           (501),
    REMOTE_STORAGE_FAILURE                  (502),
    // The following codes have been ported from an external fork, where they were offset explicitly to avoid conflicts.
    INDEX_BUILD_IN_PROGRESS                 (503),
    /**
     * The index uses an old version that doesn't support the requested feature.
     * The problematic old index version can be being used by either the entire index or only some sstables.
     * Enabling the feature requires setting the right index version and running a sstable upgrade.
     */
    FEATURE_NEEDS_INDEX_REBUILD             (504),
    /**
     * The replica received a write from a sender with a later version of the table's schema than its own, see
     * {@link ReplicaBehindSchemaException}.
     */
    REPLICA_BEHIND_SCHEMA                   (505),
    ;

    static
    {
        // Load RequestFailure class to check that all request failure reasons are handled
        RequestFailure.init();
    }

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
        EnumSet<RequestFailureReason> withoutExceptions = EnumSet.of(UNKNOWN, NODE_DOWN, READ_TOO_MANY_INDEXES, REMOTE_STORAGE_FAILURE);
        Sets.SetView<RequestFailureReason> withExceptions =  Sets.difference(EnumSet.allOf(RequestFailureReason.class), withoutExceptions);
        RequestFailureReason[] reasons = values();

        for (RequestFailureReason reason : reasons)
        {
            if (codeToReasonMap.put(reason.code, reason) != null)
                throw new RuntimeException("Two RequestFailureReason-s that map to the same code: " + reason.code);
        }

        exceptionToReasonMap.put(TombstoneOverwhelmingException.class, READ_TOO_MANY_TOMBSTONES);
        exceptionToReasonMap.put(WriteTimeoutException.class, TIMEOUT);
        exceptionToReasonMap.put(AbortedOperationException.class, TIMEOUT);
        exceptionToReasonMap.put(IncompatibleSchemaException.class, INCOMPATIBLE_SCHEMA);
        exceptionToReasonMap.put(ReadSizeAbortException.class, READ_SIZE);
        exceptionToReasonMap.put(IndexNotAvailableException.class, INDEX_NOT_AVAILABLE);
        exceptionToReasonMap.put(NotCMSException.class, NOT_CMS);
        exceptionToReasonMap.put(InvalidRoutingException.class, INVALID_ROUTING);
        exceptionToReasonMap.put(CoordinatorBehindException.class, COORDINATOR_BEHIND);
        exceptionToReasonMap.put(UnknownColumnException.class, UNKNOWN_COLUMN);
        exceptionToReasonMap.put(UnknownTableException.class, UNKNOWN_TABLE);
        exceptionToReasonMap.put(IndexBuildInProgressException.class, INDEX_BUILD_IN_PROGRESS);
        exceptionToReasonMap.put(FeatureNeedsIndexRebuildException.class, FEATURE_NEEDS_INDEX_REBUILD);
        exceptionToReasonMap.put(RetryOnDifferentSystemException.class, RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM);
        exceptionToReasonMap.put(TruncateException.class, TRUNCATE_FAILED);
        exceptionToReasonMap.put(ReplicaBehindSchemaException.class, REPLICA_BEHIND_SCHEMA);

        EnumSet<RequestFailureReason> actual = EnumSet.copyOf(exceptionToReasonMap.values());
        if (!actual.equals(withExceptions))
        {
            Sets.SetView<RequestFailureReason> missing = Sets.difference(withExceptions, actual);
            Sets.SetView<RequestFailureReason> added = Sets.difference(actual, withExceptions);
            StringBuilder sb = new StringBuilder();
            if (!missing.isEmpty())
                sb.append("Expected the following RequestFailureReason, but were missing: ").append(missing).append('\n');
            if (!added.isEmpty())
                sb.append("Unexpected RequestFailureReason found: ").append(added);
            throw new AssertionError(sb.toString());
        }
    }

    public static RequestFailureReason fromCode(int code)
    {
        if (code < 0)
            throw new IllegalArgumentException("RequestFailureReason code must be non-negative (got " + code + ')');

        // be forgiving and return UNKNOWN if we aren't aware of the code - for forward compatibility
        return codeToReasonMap.getOrDefault(code, UNKNOWN);
    }

    @VisibleForTesting
    static Set<Class<? extends Throwable>> exceptionClasses()
    {
        return exceptionToReasonMap.keySet();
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
         * Only DataStax 6.0 nodes know {@link #REPLICA_BEHIND_SCHEMA}, which is also an {@link #INCOMPATIBLE_SCHEMA} for
         * the others.
         */
        private static int codeFor(RequestFailureReason reason, int version)
        {
            if (version < VERSION_DS_10 && (reason == UNKNOWN_COLUMN || reason == UNKNOWN_TABLE))
                return INCOMPATIBLE_SCHEMA.code;
            if (reason == REPLICA_BEHIND_SCHEMA && (version < VERSION_DS_30 || version == VERSION_DSE_68))
                return INCOMPATIBLE_SCHEMA.code;
            return reason.code;
        }
    }
}
