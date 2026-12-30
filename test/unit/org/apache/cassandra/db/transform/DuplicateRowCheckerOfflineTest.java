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

package org.apache.cassandra.db.transform;

import java.util.Iterator;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.Iterators;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tools.OfflineToolUtils;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DuplicateRowCheckerOfflineTest extends OfflineToolUtils
{
    @Test
    public void offlineCompactionLogsDuplicatesWithoutStartingMessaging()
    {
        DatabaseDescriptor.toolInitialization();
        assertFalse(DatabaseDescriptor.isDaemonInitialized());

        boolean prevCheck = DatabaseDescriptor.checkForDuplicateRowsDuringCompaction();
        boolean prevSnapshot = DatabaseDescriptor.snapshotOnDuplicateRowDetection();
        DatabaseDescriptor.setCheckForDuplicateRowsDuringCompaction(true);
        DatabaseDescriptor.setSnapshotOnDuplicateRowDetection(true);

        Logger logger = (Logger) LoggerFactory.getLogger(DuplicateRowChecker.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            TableMetadata metadata = TableMetadata.builder("ks", "tbl")
                                                  .partitioner(Murmur3Partitioner.instance)
                                                  .addPartitionKeyColumn("pk", UTF8Type.instance)
                                                  .addClusteringColumn("ck", Int32Type.instance)
                                                  .addRegularColumn("v", Int32Type.instance)
                                                  .build();
            DecoratedKey key = metadata.partitioner.decorateKey(bytes("key"));
            Row first = BTreeRow.noCellLiveRow(Clustering.make(Int32Type.instance.decompose(1)), LivenessInfo.create(0, 0));
            Row duplicate = BTreeRow.noCellLiveRow(Clustering.make(Int32Type.instance.decompose(1)), LivenessInfo.create(0, 0));
            Iterator<Unfiltered> rows = Iterators.forArray(first, duplicate);
            UnfilteredRowIterator rowIter = new Util.UnfilteredSource(metadata, key, null, rows);

            try (UnfilteredPartitionIterator partitions = DuplicateRowChecker.duringCompaction(new SingletonUnfilteredPartitionIterator(rowIter),
                                                                                               OperationType.UPGRADE_SSTABLES))
            {
                while (partitions.hasNext())
                {
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        partition.forEachRemaining(u -> {});
                    }
                }
            }

            boolean logged = appender.list.stream()
                                          .filter(e -> e.getLevel() == Level.WARN)
                                          .map(ILoggingEvent::getFormattedMessage)
                                          .anyMatch(msg -> msg.contains("Detected 1 duplicate rows")
                                                           && msg.contains(OperationType.UPGRADE_SSTABLES.toString()));
            assertTrue("Expected duplicate row warning in offline tool mode", logged);
            assertClassNotLoaded("org.apache.cassandra.net.MessagingService");
            assertClassNotLoaded("org.apache.cassandra.utils.DiagnosticSnapshotService");
        }
        finally
        {
            logger.detachAppender(appender);
            appender.stop();
            DatabaseDescriptor.setCheckForDuplicateRowsDuringCompaction(prevCheck);
            DatabaseDescriptor.setSnapshotOnDuplicateRowDetection(prevSnapshot);
        }
    }
}
