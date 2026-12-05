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

package org.apache.cassandra.db;

import java.nio.ByteBuffer;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Read digests in the DSE modes of a frozen UDT value with fewer fields than its type: a cell read from an sstable is
 * digested with the type its header records, a cell from a memtable and data sent by another replica with the schema's,
 * and a coordinator also compares the latter as stored.
 */
public class DseModeReadDigestTest extends CQLTester
{
    private static final ByteBuffer TWO_FIELDS = TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(2));

    private StorageCompatibilityMode mode;
    private String type;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testUdtWrittenBeforeAlterType() throws Throwable
    {
        ByteBuffer padded = paddedDigest();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + type + ">)");
        execute("INSERT INTO %s (k, v) VALUES (0, ?) USING TIMESTAMP 1", TWO_FIELDS);
        flush();
        ByteBuffer unpadded = digest(false);
        execute("ALTER TYPE " + KEYSPACE + "." + type + " ADD c int");
        reopenSSTables();

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        assertThat(digest(false)).isEqualTo(unpadded);
        assertThat(digest(true)).isEqualTo(unpadded);
        ReadResponse remote = remoteResponse(command(true));
        assertThat(remote.digest(command(true))).isEqualTo(padded);
        assertThat(remote.digestWithoutUdtPadding(command(true))).isEqualTo(unpadded);

        // rewritten with the type that has c
        compact();
        reopenSSTables();
        assertThat(digest(false)).isEqualTo(padded);
        assertThat(digest(true)).isEqualTo(padded);
        assertThat(response(command(true)).digestWithoutUdtPadding(command(true))).isEqualTo(unpadded);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(digest(false)).isEqualTo(unpadded);
    }

    @Test
    public void testUdtWrittenAfterAlterType() throws Throwable
    {
        ByteBuffer padded = paddedDigest();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + type + ">)");
        execute("ALTER TYPE " + KEYSPACE + "." + type + " ADD c int");
        execute("INSERT INTO %s (k, v) VALUES (0, ?) USING TIMESTAMP 1", TWO_FIELDS);

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_9);
        assertThat(digest(false)).isEqualTo(padded);
        assertThat(digest(true)).isEqualTo(padded);
        flush();
        assertThat(digest(false)).isEqualTo(padded);
        assertThat(digest(true)).isEqualTo(padded);
    }

    @Test
    public void testUdtDigestOfOwnData() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int, c int, s frozen<" + type + "> static, v frozen<" + type + ">, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, s) VALUES (0, ?)", TWO_FIELDS);
        for (int c = 0; c < 4; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, TWO_FIELDS);
        flush();
        execute("DELETE FROM %s WHERE k = 0 AND c >= 1 AND c < 3");
        execute("ALTER TYPE " + KEYSPACE + "." + type + " ADD c int");

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        for (AbstractReadCommandBuilder builder : new AbstractReadCommandBuilder[]{ Util.cmd(getCurrentColumnFamilyStore(), 0),
                                                                                    Util.cmd(getCurrentColumnFamilyStore(), 0).reverse(),
                                                                                    Util.cmd(getCurrentColumnFamilyStore(), 1) })
        {
            ReadCommand command = builder.build();
            assertThat(response(command).digest(command)).isEqualTo(response(command.copyAsDigestQuery()).digest(command));
        }
    }

    /**
     * The digest of the value with c as null, written as such with the type that has c.
     */
    private ByteBuffer paddedDigest() throws Throwable
    {
        type = createType("CREATE TYPE %s (a int, b int)");
        String other = createType("CREATE TYPE %s (a int, b int, c int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + other + ">)");
        execute("INSERT INTO %s (k, v) VALUES (0, {a: 1, b: 2, c: null}) USING TIMESTAMP 1");
        return digest(false);
    }

    private ByteBuffer digest(boolean dataResponse)
    {
        ReadCommand command = command(dataResponse);
        return response(command).digest(command);
    }

    private ReadCommand command(boolean dataResponse)
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build();
        return dataResponse ? command : command.copyAsDigestQuery();
    }

    private void reopenSSTables()
    {
        LifecycleTransaction.waitForDeletions();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.clearUnsafe();
        cfs.loadNewSSTables();
    }

    /**
     * The response to {@code command} as StorageProxy makes it for a local read.
     */
    private static ReadResponse response(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return command.createLocalResponse(iterator, controller.getRepairedDataInfo());
        }
    }

    /**
     * The data response to {@code command} as a coordinator receives it from another replica.
     */
    private static ReadResponse remoteResponse(ReadCommand command) throws Throwable
    {
        ReadResponse response;
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            response = command.createResponse(iterator, controller.getRepairedDataInfo());
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadResponse.serializer.serialize(response, out, MessagingService.current_version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                return ReadResponse.serializer.deserialize(in, MessagingService.current_version);
            }
        }
    }
}
