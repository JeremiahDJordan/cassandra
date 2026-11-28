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
package org.apache.cassandra.exceptions;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.NotCMSException;

import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_50;
import static org.apache.cassandra.net.MessagingService.VERSION_60;
import static org.apache.cassandra.net.MessagingService.VERSION_DSE_68;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_11;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_12;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_21;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_30;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RequestFailureTest
{
    private static TableMetadata table;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        table = TableMetadata.builder("ks", "tbl")
                             .addPartitionKeyColumn("k", Int32Type.instance)
                             .addRegularColumn("v", Int32Type.instance)
                             .build();
    }

    private static Map<Throwable, RequestFailureReason> exceptions()
    {
        Index index = mock(Index.class);
        when(index.getIndexMetadata()).thenReturn(IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, Collections.emptyMap()));

        Map<Throwable, RequestFailureReason> exceptions = new LinkedHashMap<>();
        exceptions.put(new TombstoneOverwhelmingException(1, "query", table, table.partitioner.decorateKey(Int32Type.instance.decompose(1)), Clustering.EMPTY),
                       RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        exceptions.put(new WriteTimeoutException(WriteType.SIMPLE, ConsistencyLevel.ONE, 0, 1), RequestFailureReason.TIMEOUT);
        exceptions.put(new AbortedOperationException(), RequestFailureReason.TIMEOUT);
        exceptions.put(new IncompatibleSchemaException(RequestFailureReason.INCOMPATIBLE_SCHEMA, "schema"), RequestFailureReason.INCOMPATIBLE_SCHEMA);
        exceptions.put(new ReadSizeAbortException("size", ConsistencyLevel.ONE, 0, 1, false, Collections.emptyMap()), RequestFailureReason.READ_SIZE);
        exceptions.put(new IndexNotAvailableException(table), RequestFailureReason.INDEX_NOT_AVAILABLE);
        exceptions.put(new NotCMSException("cms"), RequestFailureReason.NOT_CMS);
        exceptions.put(InvalidRoutingException.forTokenRead(InetAddressAndPort.getLoopbackAddress(), table.partitioner.getMinimumToken(), Epoch.FIRST, null),
                       RequestFailureReason.INVALID_ROUTING);
        exceptions.put(new CoordinatorBehindException("behind"), RequestFailureReason.COORDINATOR_BEHIND);
        exceptions.put(new UnknownColumnException("column"), RequestFailureReason.UNKNOWN_COLUMN);
        exceptions.put(new UnknownTableException("table", TableId.generate()), RequestFailureReason.UNKNOWN_TABLE);
        exceptions.put(new IndexBuildInProgressException(index), RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        exceptions.put(new FeatureNeedsIndexRebuildException("feature"), RequestFailureReason.FEATURE_NEEDS_INDEX_REBUILD);
        exceptions.put(new RetryOnDifferentSystemException(), RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM);
        exceptions.put(new TruncateException("truncate"), RequestFailureReason.TRUNCATE_FAILED);
        exceptions.put(new ReplicaBehindSchemaException(table), RequestFailureReason.REPLICA_BEHIND_SCHEMA);
        return exceptions;
    }

    @Test
    public void testForExceptionCoversEveryMappedException()
    {
        Map<Throwable, RequestFailureReason> exceptions = exceptions();
        Set<Class<? extends Throwable>> classes = new HashSet<>();
        for (Throwable t : exceptions.keySet())
            classes.add(t.getClass());
        assertEquals(RequestFailureReason.exceptionClasses(), classes);

        for (Map.Entry<Throwable, RequestFailureReason> entry : exceptions.entrySet())
        {
            Throwable t = entry.getKey();
            assertEquals(t.getClass().getName(), entry.getValue(), RequestFailureReason.forException(t));
            RequestFailure failure = RequestFailure.forException(t);
            assertEquals(t.getClass().getName(), entry.getValue(), failure.reason);
            assertNull(t.getClass().getName(), failure.failure);
        }
    }

    @Test
    public void testForExceptionKeepsUnmappedException()
    {
        RuntimeException t = new RuntimeException("test");
        RequestFailure failure = RequestFailure.forException(t);
        assertEquals(RequestFailureReason.UNKNOWN, failure.reason);
        assertEquals(t, failure.failure);
    }

    @Test
    public void testIncludesFailure()
    {
        for (int version : new int[]{ VERSION_40, VERSION_50, VERSION_DS_10, VERSION_DS_11, VERSION_DS_12, VERSION_DS_20, VERSION_DS_21, VERSION_DSE_68 })
            assertFalse(Integer.toString(version), RequestFailure.includesFailure(version));
        assertTrue(RequestFailure.includesFailure(VERSION_60));
        assertTrue(RequestFailure.includesFailure(VERSION_DS_30));
    }

    @Test
    public void testSerializeReasonOnlyForDataStaxVersions() throws IOException
    {
        RequestFailure failure = new RequestFailure(RequestFailureReason.UNKNOWN_TABLE, new RuntimeException("test"));
        for (int version : new int[]{ VERSION_DS_10, VERSION_DS_11, VERSION_DS_12, VERSION_DS_20, VERSION_DS_21 })
        {
            byte[] bytes = serialize(failure, version);
            assertEquals(RequestFailure.serializer.serializedSize(failure, version), bytes.length);

            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                RequestFailureReason.serializer.serialize(RequestFailureReason.UNKNOWN_TABLE, out, version);
                assertArrayEquals(Integer.toString(version), out.toByteArray(), bytes);
            }

            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                assertEquals(RequestFailure.UNKNOWN_TABLE, RequestFailure.serializer.deserialize(in, version));
                assertEquals(0, in.available());
            }
        }
    }

    @Test
    public void testSerializeFailureForVersion60() throws IOException
    {
        RequestFailure failure = new RequestFailure(RequestFailureReason.UNKNOWN_TABLE, new RuntimeException("test"));
        for (int version : new int[]{ VERSION_60, VERSION_DS_30 })
        {
            byte[] bytes = serialize(failure, version);
            assertEquals(RequestFailure.serializer.serializedSize(failure, version), bytes.length);

            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                RequestFailure deserialized = RequestFailure.serializer.deserialize(in, version);
                assertEquals(version == VERSION_60 ? RequestFailureReason.INCOMPATIBLE_SCHEMA : RequestFailureReason.UNKNOWN_TABLE,
                             deserialized.reason);
                assertNotNull(deserialized.failure);
                assertEquals(0, in.available());
            }
        }
    }

    private static byte[] serialize(RequestFailure failure, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RequestFailure.serializer.serialize(failure, out, version);
            return out.toByteArray();
        }
    }
}
