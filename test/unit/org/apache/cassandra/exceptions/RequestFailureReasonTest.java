/*
 * Copyright DataStax, Inc.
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
import java.util.EnumSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_50;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_11;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_12;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_21;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RequestFailureReasonTest
{
    private static final RequestFailureReason[] REASONS = RequestFailureReason.values();
    private static final Object[][] EXPECTED_VALUES =
    {
    { 0, "UNKNOWN" },
    { 1, "READ_TOO_MANY_TOMBSTONES" },
    { 2, "TIMEOUT" },
    { 3, "INCOMPATIBLE_SCHEMA" },
    { 4, "READ_SIZE" },
    { 5, "NODE_DOWN" },
    { 6, "INDEX_NOT_AVAILABLE" },
    { 7, "READ_TOO_MANY_INDEXES" },
    { 12, "TRUNCATE_FAILED" },
    { 500, "UNKNOWN_COLUMN" },
    { 501, "UNKNOWN_TABLE" },
    { 502, "REMOTE_STORAGE_FAILURE" },
    { 503, "INDEX_BUILD_IN_PROGRESS" },
    { 504, "FEATURE_NEEDS_INDEX_REBUILD" }
    };
    @Test
    public void testEnumCodesAndNames()
    {
        for (int i = 0; i < REASONS.length; i++)
        {
            assertEquals("RequestFailureReason code mismatch for " +
                         REASONS[i].name(), EXPECTED_VALUES[i][0], REASONS[i].code);
            assertEquals("RequestFailureReason name mismatch for code " +
                         REASONS[i].code, EXPECTED_VALUES[i][1], REASONS[i].name());
        }
        assertEquals("Number of RequestFailureReason enum constants has changed. Update the test.",
                     EXPECTED_VALUES.length, REASONS.length);
    }

    @Test
    public void testFromCode()
    {
        // Test valid codes
        for (Object[] expected : EXPECTED_VALUES)
        {
            int code = (Integer) expected[0];
            RequestFailureReason expectedReason = RequestFailureReason.valueOf((String) expected[1]);
            assertEquals(expectedReason, RequestFailureReason.fromCode(code));
        }

        // Test invalid codes
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(200));
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(999));
        assertThrows(IllegalArgumentException.class, () -> RequestFailureReason.fromCode(-1));

        // Below codes will map to UKNOWN until we rebase on the newer Apache Cassandra version, where they are not UNKNOWN.
        // We leave them UNKNOWN for now to prevent future conflicts with Apache
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(9));
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(10));
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(11));
    }

    @Test
    public void testSchemaReasonsForApache() throws IOException
    {
        for (int version : new int[]{ VERSION_40, VERSION_50 })
        {
            assertEquals(RequestFailureReason.INCOMPATIBLE_SCHEMA, roundTrip(RequestFailureReason.UNKNOWN_COLUMN, version));
            assertEquals(RequestFailureReason.INCOMPATIBLE_SCHEMA, roundTrip(RequestFailureReason.UNKNOWN_TABLE, version));
            assertEquals(RequestFailureReason.INDEX_BUILD_IN_PROGRESS, roundTrip(RequestFailureReason.INDEX_BUILD_IN_PROGRESS, version));
        }
        for (int version : new int[]{ VERSION_DS_10, VERSION_DS_11, VERSION_DS_12, VERSION_DS_20, VERSION_DS_21 })
        {
            assertEquals(RequestFailureReason.UNKNOWN_COLUMN, roundTrip(RequestFailureReason.UNKNOWN_COLUMN, version));
            assertEquals(RequestFailureReason.UNKNOWN_TABLE, roundTrip(RequestFailureReason.UNKNOWN_TABLE, version));
        }
    }

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testPre40Reasons() throws IOException
    {
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            // DSE 5.1 reads only codes 0 and 1
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            for (RequestFailureReason reason : RequestFailureReason.values())
                assertEquals(reason == RequestFailureReason.READ_TOO_MANY_TOMBSTONES ? reason : RequestFailureReason.UNKNOWN, roundTrip(reason, VERSION_3014));

            // the reasons DSE 6 also has, which it writes at 12 with its own codes, as the other modes do
            EnumSet<RequestFailureReason> shared = EnumSet.of(RequestFailureReason.READ_TOO_MANY_TOMBSTONES, RequestFailureReason.INDEX_NOT_AVAILABLE,
                                                              RequestFailureReason.UNKNOWN_TABLE, RequestFailureReason.UNKNOWN_COLUMN);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.NONE })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                for (RequestFailureReason reason : RequestFailureReason.values())
                {
                    RequestFailureReason expected = shared.contains(reason) ? reason : RequestFailureReason.UNKNOWN;
                    assertEquals(mode.name(), expected, roundTrip(reason, VERSION_3014));
                }
            }

            // DSE 6's codes: 0 unknown, 1 too many tombstones, 2 index not available, 3 CDC segment full, 4 counter
            // forwarding failure, 5 unknown table, 6 unknown keyspace, 7 unknown column, 256 and up its own
            RequestFailureReason[] dse = { RequestFailureReason.UNKNOWN, RequestFailureReason.READ_TOO_MANY_TOMBSTONES, RequestFailureReason.INDEX_NOT_AVAILABLE,
                                           RequestFailureReason.UNKNOWN, RequestFailureReason.UNKNOWN, RequestFailureReason.UNKNOWN_TABLE,
                                           RequestFailureReason.UNKNOWN, RequestFailureReason.UNKNOWN_COLUMN };
            for (int code = 0; code < dse.length; code++)
                assertEquals(dse[code], readPre40(code));
            assertEquals(RequestFailureReason.UNKNOWN, readPre40(260));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    private static RequestFailureReason readPre40(int code) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeShort(code);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                return RequestFailureReason.serializer.deserialize(in, VERSION_3014);
            }
        }
    }

    private static RequestFailureReason roundTrip(RequestFailureReason reason, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RequestFailureReason.serializer.serialize(reason, out, version);
            assertEquals(out.getLength(), RequestFailureReason.serializer.serializedSize(reason, version));
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                return RequestFailureReason.serializer.deserialize(in, version);
            }
        }
    }

    @Test
    public void testExceptionSubclassMapping()
    {
        // Create a subclass of UnknownTableException
        class CustomUnknownTableException extends UnknownTableException 
        {
            public CustomUnknownTableException()
            {
                super("ks", TableId.generate());
            }
        }

        // Verify the subclass maps correctly
        // `UnknownTableException` extends` IncompatibleSchemaException`
        RequestFailureReason result = RequestFailureReason.forException(new CustomUnknownTableException());
        assertTrue("Expected either UNKNOWN_TABLE or INCOMPATIBLE_SCHEMA but got " + result,
                   result == RequestFailureReason.UNKNOWN_TABLE || 
                   result == RequestFailureReason.INCOMPATIBLE_SCHEMA);
        
        // Verify the parent class still maps correctly
        assertEquals(RequestFailureReason.UNKNOWN_TABLE,
                     RequestFailureReason.forException(new UnknownTableException("ks", TableId.generate())));
        
        // Test unmapped exception returns UNKNOWN
        assertEquals(RequestFailureReason.UNKNOWN, 
                     RequestFailureReason.forException(new RuntimeException("test")));
    }
}
