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

package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.schema.KeyspaceParams;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The states that {@link StorageService#drain()} goes through, the components it stops and the data it flushes. Drain
 * stops the node, so this test has its own class.
 */
public class StorageServiceDrainStateTest
{
    private static final String KEYSPACE = "StorageServiceDrainStateTest";
    private static final String TABLE = "Standard1";

    private static EmbeddedCassandraService service;
    private static ListAppender<ILoggingEvent> logAppender;
    private static ColumnFamilyStore cfs;

    @BeforeClass
    public static void startup() throws IOException
    {
        service = ServerTestUtils.startEmbeddedCassandraService();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE, 0, AsciiType.instance, BytesType.instance));
        cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);

        logAppender = new ListAppender<>();
        logAppender.start();
        ((Logger) LoggerFactory.getLogger(StorageService.class)).addAppender(logAppender);
    }

    @AfterClass
    public static void tearDown()
    {
        if (logAppender != null)
        {
            ((Logger) LoggerFactory.getLogger(StorageService.class)).detachAppender(logAppender);
            logAppender.stop();
        }
        if (service != null)
            service.stop();
    }

    @Test
    public void testDrain() throws Exception
    {
        assertEquals("NORMAL", StorageService.instance.getOperationMode());
        assertFalse(StorageService.instance.isDrained());
        assertFalse(StorageService.instance.isDraining());
        assertTrue(Gossiper.instance.isEnabled());
        assertFalse(Stage.areMutationExecutorsTerminated());

        new RowUpdateBuilder(cfs.metadata.get(), 0, "testkey")
        .clustering("testcol")
        .add("val", ByteBuffer.wrap("testvalue".getBytes()))
        .build()
        .apply();
        assertTrue(cfs.metric.memtableLiveDataSize.getValue() > 0);

        StorageService.instance.drain();

        assertEquals("DRAINED", StorageService.instance.getOperationMode());
        assertTrue(StorageService.instance.isDrained());
        assertFalse(StorageService.instance.isDraining());
        assertFalse(Gossiper.instance.isEnabled());
        assertTrue(Stage.areMutationExecutorsTerminated());
        assertEquals(0, (long) cfs.metric.memtableLiveDataSize.getValue());
        // other threads may log meanwhile: read the events under the appender's lock
        List<ILoggingEvent> events;
        synchronized (logAppender)
        {
            events = new ArrayList<>(logAppender.list);
        }
        assertTrue(events.stream()
                         .filter(event -> Level.INFO == event.getLevel())
                         .anyMatch(event -> event.getFormattedMessage().contains("DRAINED")));
    }
}
