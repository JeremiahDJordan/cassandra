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

package org.apache.cassandra.db.rows;

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Digest;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Row digests of a frozen UDT column in the DSE modes, against the digests DSE 6.8.66 and 6.9.26 compute for the same
 * rows, and without the modes.
 */
public class DseModeCellDigestTest
{
    private static final long NOW = 1700000000;

    private static ColumnMetadata v;
    private static ByteBuffer twoFields;
    private static ByteBuffer threeFields;
    private static ByteBuffer fourFields;

    private final StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        UserType udt = new UserType("ks",
                                    ByteBufferUtil.bytes("udt"),
                                    Arrays.asList(FieldIdentifier.forUnquoted("a"), FieldIdentifier.forUnquoted("b"), FieldIdentifier.forUnquoted("c")),
                                    Arrays.<AbstractType<?>>asList(Int32Type.instance, UTF8Type.instance, Int32Type.instance),
                                    false);
        TableMetadata table = TableMetadata.builder("ks", "t")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("v", udt)
                                           .build();
        v = table.getColumn(ByteBufferUtil.bytes("v"));
        // a value written before the type had field c
        twoFields = TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes("x"));
        threeFields = TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes("x"), ByteBufferUtil.bytes(2));
        fourFields = TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes("x"), ByteBufferUtil.bytes(2), ByteBufferUtil.bytes(3));
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testDseModes()
    {
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
            assertDigest("c46e22648e2e2968856f041e4057e961", BufferCell.live(v, 1000, twoFields));
            assertDigest("f6ac2670b8886673822e180d602da080", BufferCell.expiring(v, 1000, 3600, NOW, twoFields));
            assertDigest("167ae36d6e2a4a47d833c4847ed1fb95", BufferCell.tombstone(v, 1000, NOW));
            assertDigest("8948d508603defafbfe7edac2ced00e0", BufferCell.live(v, 1000, threeFields));
            assertDigest("6f0f903a8905d5f579ca4e4b45e686dd", BufferCell.live(v, 1000, ByteBufferUtil.EMPTY_BYTE_BUFFER));
            // values that don't split are digested as stored
            assertDigest("fb31aeadadd4536b7ac37547665a0a59", BufferCell.live(v, 1000, fourFields));
            assertDigest("fcfd2612b4384f388369ca2bcf702703", BufferCell.live(v, 1000, ByteBufferUtil.bytes(Integer.MAX_VALUE)));
            assertDigest("fcfd2612b4384f388369ca2bcf702703", new ArrayCell(v, 1000, Cell.NO_TTL, Cell.NO_DELETION_TIME, ByteArrayUtil.bytes(Integer.MAX_VALUE), null));
        }
    }

    @Test
    public void testNone()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertDigest("4e8da791b4030fc06bceebc7715a3768", BufferCell.live(v, 1000, twoFields));
        assertDigest("0f8b101ca35c75e4c0089d58b59c7d5b", BufferCell.expiring(v, 1000, 3600, NOW, twoFields));
        assertDigest("167ae36d6e2a4a47d833c4847ed1fb95", BufferCell.tombstone(v, 1000, NOW));
        assertDigest("8948d508603defafbfe7edac2ced00e0", BufferCell.live(v, 1000, threeFields));
        assertDigest("167ae36d6e2a4a47d833c4847ed1fb95", BufferCell.live(v, 1000, ByteBufferUtil.EMPTY_BYTE_BUFFER));
    }

    private static void assertDigest(String expected, Cell<?> cell)
    {
        Digest digest = Digest.forReadResponse();
        BTreeRow.singleCellRow(Clustering.EMPTY, cell).digest(digest);
        assertThat(Hex.bytesToHex(digest.digest())).isEqualTo(expected);
    }
}
