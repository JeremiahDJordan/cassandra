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

package org.apache.cassandra.index.sai.functional;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.TopKProcessor;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class SearchDuringRebuildTest extends SAITester
{
    private static final AtomicReference<Runnable> beforeView = new AtomicReference<>();
    private static final AtomicReference<Runnable> afterView = new AtomicReference<>();
    private static volatile CountDownLatch endOfBuild = new CountDownLatch(0);
    private static volatile CountDownLatch endOfDrop = new CountDownLatch(0);

    private String index;

    /** Called by a query after the check whether its index can be queried, and before it takes its view. */
    public static void beforeView()
    {
        runOnce(beforeView);
    }

    /** Called when a query has taken its view. */
    public static void afterView()
    {
        runOnce(afterView);
    }

    /** Called by the build when the sstables have left the view of the index. */
    public static void beforeBuild()
    {
        Uninterruptibles.awaitUninterruptibly(endOfBuild, 1, TimeUnit.MINUTES);
    }

    /** Called by the drop of an index that has left the index manager, and before it is invalidated. */
    public static void beforeInvalidation()
    {
        Uninterruptibles.awaitUninterruptibly(endOfDrop, 1, TimeUnit.MINUTES);
    }

    private static void runOnce(AtomicReference<Runnable> action)
    {
        Runnable current = action.getAndSet(null);
        if (current != null)
            current.run();
    }

    private static Injection call(String method, InvokePointBuilder invokePoint)
    {
        return Injections.newCustom(method)
                         .add(invokePoint)
                         .add(newActionBuilder().actions().doAction(expr(SearchDuringRebuildTest.class.getName() + '.' + method).args()))
                         .build();
    }

    @Before
    public void inject() throws Throwable
    {
        Injections.inject(call("beforeView", newInvokePoint().onClass("org.apache.cassandra.index.sai.plan.QueryView$Builder").onMethod("build").atEntry()),
                          call("afterView", newInvokePoint().onClass("org.apache.cassandra.index.sai.plan.QueryView$Builder").onMethod("build").atExit()),
                          call("beforeBuild", newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("build").atEntry()),
                          call("beforeInvalidation", newInvokePoint().onClass(StorageAttachedIndex.class).onMethod("getInvalidateTask").atEntry()));
    }

    @After
    public void release()
    {
        beforeView.set(null);
        afterView.set(null);
        endOfBuild.countDown();
        endOfDrop.countDown();
        Injections.deleteAll();
    }

    @Test
    public void testFilter() throws Throwable
    {
        testRebuildThatStartsBeforeTheView("n", "", "SELECT k FROM %s WHERE n >= 0 LIMIT 10");
    }

    @Test
    public void testOrderByColumn() throws Throwable
    {
        testRebuildThatStartsBeforeTheView("n", "", "SELECT k FROM %s ORDER BY n LIMIT 10");
    }

    @Test
    public void testAnn() throws Throwable
    {
        testRebuildThatStartsBeforeTheView("v", "", "SELECT k FROM %s ORDER BY v ANN OF [1, 1] LIMIT 10");
    }

    @Test
    public void testBM25() throws Throwable
    {
        testRebuildThatStartsBeforeTheView("t", " WITH OPTIONS = {'index_analyzer': 'standard'}", "SELECT k FROM %s ORDER BY t BM25 OF 'apple' LIMIT 10");
    }

    private void testRebuildThatStartsBeforeTheView(String column, String options, String query) throws Throwable
    {
        createTableWithIndex(column, options);
        assertRowCount(execute(query), 10);

        Rebuild rebuild = new Rebuild();
        try
        {
            beforeView.set(rebuild::start);
            assertThatThrownBy(() -> execute(query)).isInstanceOf(ReadFailureException.class)
                                                    .hasMessageContaining(RequestFailureReason.INDEX_BUILD_IN_PROGRESS.name());
        }
        finally
        {
            rebuild.finish();
        }
        assertRowCount(execute(query), 10);
    }

    @Test
    public void testRebuildAroundTheView() throws Throwable
    {
        createTableWithIndex("n", "");
        Rebuild rebuild = new Rebuild();
        try
        {
            beforeView.set(rebuild::start);
            afterView.set(rebuild::finish);
            assertRowCount(execute("SELECT k FROM %s WHERE n >= 0"), 20);
        }
        finally
        {
            rebuild.finish();
        }
    }

    @Test
    public void testRebuildOfAnIndexThatTheQueryDoesNotUse() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, w int, x int, y int, z int)");
        createIndex("CREATE CUSTOM INDEX ON %s(z) USING 'StorageAttachedIndex'");
        index = createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, w, x, y, z) VALUES (1, 0, 1, 0, 4)");
        execute("INSERT INTO %s (k, w, x, y, z) VALUES (2, 3, 0, 2, 4)");
        execute("INSERT INTO %s (k, w, x, y, z) VALUES (3, 0, 0, 0, 4)");
        flush();

        Rebuild rebuild = new Rebuild();
        try
        {
            rebuild.start();
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE (x = 1 OR (y = 2 AND w = 3)) AND z = 4 ALLOW FILTERING"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE (x IN (1, 2) OR (y = 2 AND w = 3)) AND z = 4 ALLOW FILTERING"), row(1), row(2));
        }
        finally
        {
            rebuild.finish();
        }
    }

    @Test
    public void testIndexDroppedAfterTheView() throws Throwable
    {
        createTableWithIndex("n", "");
        afterView.set(() -> dropIndex("DROP INDEX %s." + index));
        assertThatThrownBy(() -> executeInternal("SELECT k FROM %s WHERE n >= 0")).hasMessage(QueryController.INDEX_MAY_HAVE_BEEN_DROPPED);
    }

    @Test
    public void testOrderingIndexNotInvalidatedYet() throws Throwable
    {
        createTableWithIndex("n", "");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        endOfDrop = new CountDownLatch(1);
        AtomicReference<Future<?>> drop = new AtomicReference<>();
        afterView.set(() -> {
            drop.set(CompletableFuture.runAsync(() -> dropIndex("DROP INDEX %s." + index)));
            await().atMost(1, TimeUnit.MINUTES).until(() -> !cfs.indexManager.isIndexQueryable(index));
        });
        try
        {
            assertThatThrownBy(() -> executeInternal("SELECT k FROM %s ORDER BY n LIMIT 10")).hasMessage(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
        }
        finally
        {
            endOfDrop.countDown();
        }
        FBUtilities.waitOnFuture(drop.get(), Duration.ofMinutes(1));
    }

    private void createTableWithIndex(String column, String options)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>, t text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'" + options);
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (k, n, v, t) VALUES (?, ?, ?, ?)", i, i, vector((float) i, 1f), "apple " + i);
            // the rest stays in the memtable, which a query still finds during the rebuild
            if (i == 14)
                flush();
        }
    }

    /**
     * A full rebuild that waits when the sstables have left the view.
     */
    private final class Rebuild
    {
        private final ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        private final IndexContext context = ((StorageAttachedIndex) cfs.indexManager.getIndexByName(index)).getIndexContext();
        private Future<?> rebuild;

        private void start()
        {
            endOfBuild = new CountDownLatch(1);
            rebuild = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index)));
            await().atMost(1, TimeUnit.MINUTES).until(() -> context.getView().getIndexes().isEmpty());
        }

        private void finish()
        {
            endOfBuild.countDown();
            if (rebuild != null)
                FBUtilities.waitOnFuture(rebuild, Duration.ofMinutes(1));
        }
    }
}
