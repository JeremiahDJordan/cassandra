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

package org.apache.cassandra.db;

import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.service.snapshot.SnapshotOptions;
import org.apache.cassandra.service.snapshot.SnapshotType;
import org.apache.cassandra.service.snapshot.TableSnapshot;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SnapshotTest extends CQLTester
{
    @Test
    public void testEmptyTOC() throws Throwable
    {
        createTable("create table %s (id int primary key, k int)");
        execute("insert into %s (id, k) values (1,1)");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            File toc = sstable.descriptor.fileFor(Components.TOC);
            Files.write(toc.toPath(), new byte[0], StandardOpenOption.TRUNCATE_EXISTING);
        }

        SnapshotManager.instance.takeSnapshot("hello", getCurrentColumnFamilyStore().getKeyspaceTableName());
    }

    @Test
    public void testSnapshotIfAbsentWithNameOfSnapshotBeingTaken() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, k int)");
        execute("INSERT INTO %s (id, k) VALUES (1, 1)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // a snapshot held while it selects its sstables
        CountDownLatch selecting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SnapshotOptions held = new SnapshotOptions.Builder("beingTaken", SnapshotType.USER, sstable -> {
            selecting.countDown();
            Uninterruptibles.awaitUninterruptibly(release, 1, TimeUnit.MINUTES);
            return true;
        }, cfs.getKeyspaceTableName()).skipFlush().cfs(cfs).build();
        CompletableFuture<List<TableSnapshot>> taken = CompletableFuture.supplyAsync(() -> SnapshotManager.instance.takeSnapshot(held));
        assertTrue(selecting.await(1, TimeUnit.MINUTES));
        assertFalse(cfs.snapshotWithoutMemtableIfAbsent("beingTaken", Instant.now()));
        assertFalse(taken.isDone());
        release.countDown();
        assertEquals(1, taken.get(1, TimeUnit.MINUTES).size());
        assertFalse(cfs.snapshotWithoutMemtableIfAbsent("beingTaken", Instant.now()));

        // a snapshot that fails releases its name
        SnapshotOptions failing = new SnapshotOptions.Builder("failed", SnapshotType.USER, sstable -> {
            throw new RuntimeException("failed");
        }, cfs.getKeyspaceTableName()).skipFlush().cfs(cfs).build();
        assertTrue(SnapshotManager.instance.takeSnapshot(failing).isEmpty());
        assertTrue(cfs.snapshotWithoutMemtableIfAbsent("failed", Instant.now()));
    }
}
