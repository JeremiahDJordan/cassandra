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

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.NotCMSException;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.cassandra.exceptions.ExceptionSerializer.nullableRemoteExceptionSerializer;

/**
 * Allow inclusion of a serialized exception in failure response messages
 * This continues to use the same verb as the old failure response (whether a message payload or parameter)
 * and has a nullable failure field that may contain a serialized exception in later versions.
 *
 * It's important to note RequestFailure is not a singleton for each type, unlike RequestFailureReason,
 * since it might include a stack trace so don't compare using identity.
 */
public class RequestFailure
{
    public static final RequestFailure UNKNOWN = new RequestFailure(RequestFailureReason.UNKNOWN);
    public static final RequestFailure READ_TOO_MANY_TOMBSTONES = new RequestFailure(RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
    public static final RequestFailure TIMEOUT = new RequestFailure(RequestFailureReason.TIMEOUT);
    public static final RequestFailure INCOMPATIBLE_SCHEMA = new RequestFailure(RequestFailureReason.INCOMPATIBLE_SCHEMA);
    public static final RequestFailure READ_SIZE = new RequestFailure(RequestFailureReason.READ_SIZE);
    public static final RequestFailure NODE_DOWN = new RequestFailure(RequestFailureReason.NODE_DOWN);
    public static final RequestFailure NOT_CMS = new RequestFailure(RequestFailureReason.NOT_CMS);
    public static final RequestFailure INVALID_ROUTING = new RequestFailure(RequestFailureReason.INVALID_ROUTING);
    public static final RequestFailure INDEX_NOT_AVAILABLE = new RequestFailure(RequestFailureReason.INDEX_NOT_AVAILABLE);
    public static final RequestFailure COORDINATOR_BEHIND = new RequestFailure(RequestFailureReason.COORDINATOR_BEHIND);
    public static final RequestFailure READ_TOO_MANY_INDEXES = new RequestFailure(RequestFailureReason.READ_TOO_MANY_INDEXES);
    public static final RequestFailure RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM = new RequestFailure(RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM);
    public static final RequestFailure INDEX_BUILD_IN_PROGRESS = new RequestFailure(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
    public static final RequestFailure TRUNCATE_FAILED = new RequestFailure(RequestFailureReason.TRUNCATE_FAILED);
    public static final RequestFailure UNKNOWN_COLUMN = new RequestFailure(RequestFailureReason.UNKNOWN_COLUMN);
    public static final RequestFailure UNKNOWN_TABLE = new RequestFailure(RequestFailureReason.UNKNOWN_TABLE);
    public static final RequestFailure REMOTE_STORAGE_FAILURE = new RequestFailure(RequestFailureReason.REMOTE_STORAGE_FAILURE);
    public static final RequestFailure FEATURE_NEEDS_INDEX_REBUILD = new RequestFailure(RequestFailureReason.FEATURE_NEEDS_INDEX_REBUILD);

    static
    {
        // Validate all reasons are handled
        for (RequestFailureReason reason : RequestFailureReason.values())
            forReason(reason);
    }

    // Allow RequestFailureReason to force class load to check failure reasons are handled
    public static void init() {}

    public static final IVersionedSerializer<RequestFailure> serializer = new IVersionedSerializer<RequestFailure>()
    {
        @Override
        public void serialize(RequestFailure t, DataOutputPlus out, int version) throws IOException
        {
            RequestFailureReason.serializer.serialize(t.reason, out, version);
            if (includesFailure(version))
                nullableRemoteExceptionSerializer.serialize(t.failure, out, version);
        }

        @Override
        public RequestFailure deserialize(DataInputPlus in, int version) throws IOException
        {
            RequestFailureReason reason = RequestFailureReason.serializer.deserialize(in, version);
            Throwable failure = null;
            if (includesFailure(version))
                failure = nullableRemoteExceptionSerializer.deserialize(in, version);
            if (failure == null)
                return forReason(reason);
            else
                return new RequestFailure(reason, failure);
        }

        @Override
        public long serializedSize(RequestFailure t, int version)
        {
            long size = RequestFailureReason.serializer.serializedSize(t.reason, version);
            if (includesFailure(version))
                size += nullableRemoteExceptionSerializer.serializedSize(t.failure, version);
            return size;
        }
    };

    /**
     * Whether a failure response at the given messaging version has the serialized exception after the reason.
     * DataStax versions up to {@link MessagingService#VERSION_DS_21} and DSE 6.8 are numbered above
     * {@link MessagingService#VERSION_60} but send the reason only.
     */
    static boolean includesFailure(int version)
    {
        return version >= MessagingService.VERSION_60
               && !(version >= MessagingService.VERSION_DS_10 && version <= MessagingService.VERSION_DS_21)
               && version != MessagingService.VERSION_DSE_68;
    }

    @Nonnull
    public final RequestFailureReason reason;

    @Nullable
    public final Throwable failure;

    public static RequestFailure forException(Throwable t)
    {
        if (t instanceof InternalRequestExecutionException)
        {
            RequestFailureReason reason = ((InternalRequestExecutionException) t).getReason();
            if (reason != RequestFailureReason.UNKNOWN)
                return forReason(reason);
        }

        if (t instanceof TombstoneOverwhelmingException)
            return READ_TOO_MANY_TOMBSTONES;

        if (t instanceof IncompatibleSchemaException)
            return INCOMPATIBLE_SCHEMA;

        if (t instanceof NotCMSException)
            return NOT_CMS;

        if (t instanceof InvalidRoutingException)
            return INVALID_ROUTING;

        if (t instanceof RetryOnDifferentSystemException)
            return RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;

        if (t instanceof CoordinatorBehindException)
            return COORDINATOR_BEHIND;

        if (t instanceof TruncateException)
            return TRUNCATE_FAILED;

        RequestFailureReason reason = RequestFailureReason.forException(t);
        if (reason != RequestFailureReason.UNKNOWN)
            return forReason(reason);

        return new RequestFailure(t);
    }

    public static RequestFailure forReason(RequestFailureReason reason)
    {
        switch (reason)
        {
            default: throw new IllegalStateException("Unhandled request failure reason " + reason);
            case UNKNOWN: return UNKNOWN;
            case READ_TOO_MANY_TOMBSTONES: return READ_TOO_MANY_TOMBSTONES;
            case TIMEOUT: return TIMEOUT;
            case INCOMPATIBLE_SCHEMA: return INCOMPATIBLE_SCHEMA;
            case READ_SIZE: return READ_SIZE;
            case NODE_DOWN: return NODE_DOWN;
            case NOT_CMS: return NOT_CMS;
            case INVALID_ROUTING: return INVALID_ROUTING;
            case INDEX_NOT_AVAILABLE: return INDEX_NOT_AVAILABLE;
            case COORDINATOR_BEHIND: return COORDINATOR_BEHIND;
            case READ_TOO_MANY_INDEXES: return READ_TOO_MANY_INDEXES;
            case INDEX_BUILD_IN_PROGRESS: return INDEX_BUILD_IN_PROGRESS;
            case RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM: return RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;
            case TRUNCATE_FAILED: return TRUNCATE_FAILED;
            case UNKNOWN_COLUMN: return UNKNOWN_COLUMN;
            case UNKNOWN_TABLE: return UNKNOWN_TABLE;
            case REMOTE_STORAGE_FAILURE: return REMOTE_STORAGE_FAILURE;
            case FEATURE_NEEDS_INDEX_REBUILD: return FEATURE_NEEDS_INDEX_REBUILD;
        }
    }

    private RequestFailure(RequestFailureReason reason)
    {
        this(reason, null);
    }

    public RequestFailure(@Nonnull Throwable failure)
    {
        this(RequestFailureReason.UNKNOWN, failure);
    }

    public RequestFailure(@Nonnull RequestFailureReason reason, @Nullable Throwable failure)
    {
        checkNotNull(reason);
        this.reason = reason;
        this.failure = failure;
    }

    @Override
    public String toString()
    {
        return "RequestFailure{" +
               "reason=" + reason +
               ", failure='" + failure + '\'' +
               '}';
    }
}
