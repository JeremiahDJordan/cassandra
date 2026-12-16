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

package org.apache.cassandra.index.sai.disk.apache;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.collect.Iterables;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.V1SearchableIndex;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The lifecycle of SAI indexes in storage_compatibility_mode CASSANDRA_5, whose components are in Apache Cassandra
 * 5.0's format: builds on sstables that have components, rebuilds, and indexes dropped and created again.
 */
public class Cassandra5ModeIndexLifecycleTest extends Cassandra5ModeIndexTester
{
    @Test
    public void testRecreateWhileReaderHeld() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text, t text)");
        String name = createIndex("CREATE INDEX reused ON %s(s) USING 'sai'");
        execute("INSERT INTO %s (pk, s, t) VALUES (1, 'a', 'b')");
        execute("INSERT INTO %s (pk, s, t) VALUES (2, 'b', 'a')");
        flush();
        assertRows(execute("SELECT pk FROM %s WHERE s = 'a'"), row(1));

        SSTableIndex held = Iterables.getOnlyElement(getIndexContext(name).getView().getIndexes());
        assertThat(held.reference()).isTrue();
        try
        {
            dropIndex("DROP INDEX %s.reused");
            createIndex("CREATE INDEX reused ON %s(t) USING 'sai'");
            waitForTableIndexesQueryable();
        }
        finally
        {
            held.release();
        }
        assertWrittenInApacheFormat(name);
        assertRows(execute("SELECT pk FROM %s WHERE t = 'a'"), row(2));
    }

    @Test
    public void testDataStaxWrites() throws Throwable
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            String index = createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            execute("INSERT INTO %s (pk, s) VALUES (0, 'a')");
            flush();
            assertNoApacheComponents(index);
            assertRows(execute("SELECT pk FROM %s WHERE s = 'a'"), row(0));
        }
    }

    @Test
    public void testMixedFormats() throws Throwable
    {
        // As at startup after leaving CASSANDRA_5, the index group opens in UPGRADING on Apache files.
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        createTable(SKINNY);
        disableCompaction();
        String index = createIndex("CREATE INDEX skinny_s ON %s(s) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("skinny");
        assertReadFromApacheComponents(index);
        String query = "SELECT pk FROM %s WHERE s = 's3'";
        assertRowCount(execute(query), 10);

        execute("INSERT INTO %s (pk, s) VALUES (1000, 's3')");
        flush();
        assertThat(getIndexContext(index).getView().getIndexes()).extracting(SSTableIndex::getVersion)
                                                                 .containsExactlyInAnyOrder(Version.APACHE_AA, Version.APACHE_AA, Version.current(KEYSPACE));
        assertRowCount(execute(query), 11);
        assertRows(execute(query + " AND pk = 1000"), row(1000));
        rebuildIndexes(index);
        assertNoApacheComponents(index);
        assertRowCount(execute(query), 11);
        assertRows(execute(query + " AND pk = 1000"), row(1000));
    }

    @Test
    public void testIndexOnRowsExpiredSinceFlush() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text, t text, PRIMARY KEY (pk, ck))");
        String s = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        writeRowsExpiringAfterFlush();

        String t = createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");
        assertWrittenInApacheFormat(s, t);
        assertLiveRows("s", "t");
    }

    @Test
    public void testStaticIndexOnRowsExpiredSinceFlush() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, st text static, s text, t text, PRIMARY KEY (pk, ck))");
        String s = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        for (int pk = 0; pk < 9; pk++)
        {
            // static rows that stay live, but in partition 5, which expires, partition 6, which is deleted, and
            // partition 8, which has none; partition 7 has no live regular row left
            if (pk == 5)
                execute("INSERT INTO %s (pk, st) VALUES (?, 'gone') USING TTL 1", pk);
            else if (pk != 8)
                execute("INSERT INTO %s (pk, st) VALUES (?, ?)", pk, "st" + (pk % 2));
            if (pk == 6)
                execute("DELETE st FROM %s WHERE pk = ?", pk);
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, s, t) VALUES (?, ?, 's', 't') USING TTL " + (pk == 7 || ck % 3 == 0 ? 1 : 0), pk, ck);
        }
        flush();
        Thread.sleep(2000);

        String st = createIndex("CREATE CUSTOM INDEX ON %s(st) USING 'StorageAttachedIndex'");
        String t = createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");
        assertWrittenInApacheFormat(s, st, t);
        assertRowCount(execute("SELECT pk, ck FROM %s WHERE st = 'st0'"), 18);
        assertRowCount(execute("SELECT pk, ck FROM %s WHERE st = 'st1'"), 13);
        assertRowCount(execute("SELECT pk, ck FROM %s WHERE st = 'gone'"), 0);
        assertRowCount(execute("SELECT pk, ck FROM %s WHERE t = 't'"), 48);
        assertRowCount(execute("SELECT pk, ck FROM %s WHERE s = 's'"), 48);
    }

    @Test
    public void testRebuildWhileQueried() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text, t text, PRIMARY KEY (pk, ck))");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        writeRowsExpiringAfterFlush();

        // the rebuild numbers the rows differently from the flush, while a query reads the components of the flush
        Injections.Barrier query = Injections.newBarrier("held_query_" + UUID.randomUUID(), 2, false)
                                             .add(newInvokePoint().onClass(V1SearchableIndex.class).onMethod("search"))
                                             .build();
        Injections.inject(query);
        CompletableFuture<UntypedResultSet> results = CompletableFuture.supplyAsync(() -> {
            try
            {
                return execute("SELECT pk, ck FROM %s WHERE s = 's1'");
            }
            catch (Throwable t)
            {
                throw new RuntimeException(t);
            }
        });
        waitForAssert(() -> assertThat(query.getCount()).isEqualTo(1));
        query.disable();
        try
        {
            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(index));
            assertThat(results.isDone()).isFalse();
        }
        finally
        {
            query.countDown();
        }

        assertRowCount(results.get(), 10);
        assertWrittenInApacheFormat(index);
        assertLiveRows("s");
    }

    @Test
    public void testRebuildOfOneOfTwoIndexes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text, t text, PRIMARY KEY (pk, ck))");
        String s = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        String t = createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");
        disableCompaction();
        writeRowsExpiringAfterFlush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // a failed rebuild of one index leaves neither index on the rows the rewritten components number
        injectWriterFailure();
        assertThatThrownBy(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(s))).hasStackTraceContaining("Injected failure");
        for (String index : new String[]{ s, t })
            assertThat(cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName(index))).as(index).isFalse();

        // a rebuild of one index rebuilds the other too, on the rows the rewritten components number
        cfs.indexManager.rebuildIndexesBlocking(Set.of(s, t));
        assertLiveRows("s", "t");
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(s));
        assertLiveRows("s", "t");
    }

    @Test
    public void testRebuildOfIndexLeftEmpty() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 10; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, 's') USING TTL 2", pk);
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(componentNames(sstable)).contains(APACHE_PREFIX + index + "+TermsData.db");
        Thread.sleep(3000);

        // a failed rebuild, then one that writes no terms: the TOC lists only the files it writes
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        injectWriterFailure();
        assertThatThrownBy(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index))).hasStackTraceContaining("Injected failure");
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index));
        assertThat(componentNames(sstable)).doesNotContain(APACHE_PREFIX + index + "+TermsData.db");
        assertThat(componentNames(sstable)).contains(APACHE_PREFIX + index + "+ColumnComplete.db");
        assertRowCount(execute("SELECT pk FROM %s WHERE s = 's'"), 0);
    }

    /**
     * An index written empty is read again as a complete, empty index.
     */
    @Test
    public void testEmptyIndexReadAgain() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text, n int)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, n) VALUES (1, 1)");
        flush();

        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        IndexContext context = getIndexContext(index);
        IndexComponents.ForRead components = IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context);
        assertThat(components.version()).isEqualTo(Version.APACHE_AA);
        assertThat(components.isComplete()).isTrue();
        assertThat(components.isEmpty()).isTrue();
    }

    /** Fails the next index writer when it completes. */
    private static void injectWriterFailure() throws Throwable
    {
        failWriter.set(true);
        Injections.inject(Injections.newCustom("fail_rebuild_" + UUID.randomUUID())
                                    .add(newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("complete"))
                                    .add(ActionBuilder.newActionBuilder()
                                                      .conditions()
                                                      .when(Expression.expr(Cassandra5ModeIndexLifecycleTest.class.getName()).method("failWriter").args())
                                                      .toActionBuilder()
                                                      .actions()
                                                      .doThrow(RuntimeException.class, Expression.quote("Injected failure")))
                                    .build());
    }

    private static final AtomicBoolean failWriter = new AtomicBoolean();

    // called by byteman
    @SuppressWarnings("unused")
    public static boolean failWriter()
    {
        return failWriter.getAndSet(false);
    }

    /**
     * Writes and flushes rows of {@code s = 's<ck>'} and {@code t = 't<ck>'}, live when flushed, 60 of which stay live,
     * and waits until the others have expired.
     */
    private void writeRowsExpiringAfterFlush() throws Throwable
    {
        for (int pk = 0; pk < 10; pk++)
        {
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, s, t) VALUES (?, ?, ?, ?) USING TTL " + (ck % 3 == 0 ? 3 : 0), pk, ck, "s" + ck, "t" + ck);
        }
        assertRowCount(execute("SELECT pk, ck FROM %s"), 100);
        flush();
        Thread.sleep(4000);
    }

    /** Checks that each of the provided columns finds the live rows of each value, and no expired one. */
    private void assertLiveRows(String... columns) throws Throwable
    {
        for (String column : columns)
        {
            for (int ck = 0; ck < 10; ck++)
                assertRowCount(execute("SELECT pk, ck FROM %s WHERE " + column + " = ?", column + ck), ck % 3 == 0 ? 0 : 10);
        }
    }

    private static List<String> componentNames(SSTableReader sstable)
    {
        List<String> names = new ArrayList<>();
        for (Component component : sstable.components())
            names.add(component.name);
        return names;
    }
}
