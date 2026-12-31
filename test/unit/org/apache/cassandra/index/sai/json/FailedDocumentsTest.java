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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.tries.InMemoryBaseTrie;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.sai.disk.json.MemorySegment;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Documents that the index of a memtable can't take.
 */
public class FailedDocumentsTest extends JsonSAITester
{
    private static final String OLD = "{\"price\": 1, \"old\": true, \"name\": \"formername\", \"title\": \"red common\"}";
    private static final String NEW = "{\"price\": 2, \"new\": true, \"name\": \"latername\", \"title\": \"blue bluebird common\"}";
    private static final long OLD_TIME = 1;
    private static final long NEW_TIME = 2;

    /** For the injections, those of a write until it fails, or a negative number. */
    static volatile int stepsLeft = -1;
    private static volatile boolean isTrieNearlyFull;
    private static volatile boolean isFlushHeld;

    private String index;
    private Injections.Counter flushes;

    public static boolean isLastStep()
    {
        return stepsLeft >= 0 && stepsLeft-- == 0;
    }

    public static boolean isTrieNearlyFull()
    {
        return isTrieNearlyFull;
    }

    public static boolean isFlushHeld()
    {
        return isFlushHeld;
    }

    private static ActionBuilder.ConditionsBuilder when(String method)
    {
        return ActionBuilder.newActionBuilder().conditions().when(Expression.expr(FailedDocumentsTest.class.getName()).method(method).args());
    }

    @Before
    public void countFlushes() throws Throwable
    {
        stepsLeft = -1;
        isFlushHeld = isTrieNearlyFull = false;
        flushes = Injections.newCounter("flushes_of_a_full_index")
                            .add(InvokePointBuilder.newInvokePoint().onClass(ColumnFamilyStore.class).onMethod("signalFlushRequired"))
                            .withLastActionBuilder(action -> action.conditions().when("$2.name().equals(\"INDEX_MEMTABLE_LIMIT\")"))
                            .build();
        Injections.inject(flushes,
                          Injections.newCustom("hold_flush")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(ColumnFamilyStore.class).onMethod("switchMemtableIfCurrent"))
                                    .add(when("isFlushHeld").actions().doReturn("null"))
                                    .build());
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    private void createDocuments(String memtable, String options)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text) WITH memtable = '" + memtable + '\'');
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + options);
        flushes.reset();
    }

    private void write(String id, String document, long time)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP " + time, id, document);
    }

    private interface ViewCheck
    {
        void of(JsonIndexView view) throws IOException;
    }

    private void withView(ViewCheck check) throws IOException
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        try (JsonIndexView view = group.view(DataRange.allData(table.getPartitioner()).keyRange()))
        {
            check.of(view);
        }
    }

    /**
     * @return the write times of the documents in memory that the index finds, before anybody reads them
     */
    private Map<String, Long> found(JsonIndexView view, String filter) throws IOException
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex ofTable = (JsonIndex) table.indexManager.getIndexByName(index);
        JsonExpression expression = ofTable.customExpressionFor(table.metadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
        List<SegmentCondition> conditions = FilterConditions.of(expression.query().filter(), Set.of("name"), steps -> {});
        assertThat(conditions).as(filter).isNotEmpty();
        Map<String, Long> found = new LinkedHashMap<>();
        for (int i = 0; i < view.shards().size(); i++)
        {
            for (int row : view.searchedShard(i).rows(conditions, true, steps -> {}).toArray())
                add(found, view.shards().get(i).documents, row);
        }
        return found;
    }

    private Map<String, Long> sorted(JsonIndexView view, String path, boolean isDescending) throws IOException
    {
        Map<String, Long> found = new LinkedHashMap<>();
        for (SortedSearch.Hit hit : view.memory().page(path, isDescending, List.of(), null, 1000, steps -> {}))
            add(found, view.shards().get(hit.input).documents, hit.row);
        return found;
    }

    private static void add(Map<String, Long> found, MemtableDocuments.Shard documents, int row)
    {
        String id = UTF8Type.instance.compose(documents.key(row).getKey());
        assertThat(found.put(id, documents.timestamp(row))).as(id).isNull();
    }

    private List<String> ids(String expression)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 1000"))
            ids.add(row.getString("id"));
        return ids;
    }

    private void checkFailureAtEachStep(String memtable, Class<?> type, String method, Class<? extends Throwable> failure, String... parameters) throws Throwable
    {
        String message = memtable + ", " + method;
        createDocuments(memtable, "{'text_paths': 'title', 'pattern_paths': 'name'}");
        Injections.inject(Injections.newCustom("fail_" + memtable + '_' + method)
                                    .add(InvokePointBuilder.newInvokePoint().onClass(type).onMethod(method, parameters))
                                    .add(when("isLastStep").actions().doThrow(failure, Expression.quote("no space")))
                                    .build());
        isFlushHeld = true;
        Map<String, Long> written = new LinkedHashMap<>();
        Map<String, Long> complete = new LinkedHashMap<>();
        int steps = 0;
        for (boolean hasFailed = true; hasFailed; steps++)
        {
            String id = "k" + steps;
            // those without an older document in the memtable fail as well
            if (steps % 3 != 2)
            {
                write(id, OLD, OLD_TIME);
                written.put(id, OLD_TIME);
            }
            stepsLeft = steps;
            try
            {
                write(id, NEW, NEW_TIME);
                hasFailed = false;
                written.remove(id);
                complete.put(id, NEW_TIME);
            }
            catch (WriteFailureException e)
            {
                // the next one fails a step later
            }
            stepsLeft = -1;
            write("other" + steps, OLD, OLD_TIME);
            written.put("other" + steps, OLD_TIME);
        }
        assertThat(steps).as(message).isGreaterThan(1);
        assertThat(flushes.get()).as(message).isEqualTo(1);

        Map<String, Long> all = new LinkedHashMap<>(written);
        all.putAll(complete);
        withView(view -> {
            for (String filter : new String[]{ "{\"price\": 2}", "{\"price\": {\"$gt\": 1}}", "{\"new\": {\"$exists\": true}}", "{\"old\": {\"$exists\": false}}", "{\"$not\": {\"price\": 1}}",
                                               "{\"title\": {\"$match\": \"blue\"}}", "{\"title\": {\"$match\": {\"query\": \"blueb\", \"prefix\": true}}}", "{\"name\": {\"$like\": \"%tern%\"}}" })
                assertThat(found(view, filter)).as(message + ", " + filter).isEqualTo(complete);
            for (String filter : new String[]{ "{\"price\": 1}", "{\"price\": {\"$lt\": 2}}", "{\"old\": {\"$exists\": true}}", "{\"new\": {\"$exists\": false}}", "{\"$not\": {\"price\": 2}}",
                                               "{\"title\": {\"$match\": \"red\"}}", "{\"title\": {\"$match\": {\"query\": \"re\", \"prefix\": true}}}", "{\"name\": {\"$like\": \"%merna%\"}}" })
                assertThat(found(view, filter)).as(message + ", " + filter).isEqualTo(written);
            for (String filter : new String[]{ "{\"price\": {\"$gte\": 1}}", "{\"title\": {\"$match\": \"common\"}}", "{\"price\": {\"$exists\": true}}" })
                assertThat(found(view, filter)).as(message + ", " + filter).isEqualTo(all);
            for (String path : new String[]{ "price", "new", "missing" })
            {
                for (boolean isDescending : new boolean[]{ false, true })
                    assertThat(sorted(view, path, isDescending)).as(message + ", sort by " + path).isEqualTo(all);
            }
        });
        assertThat(ids("{\"sort\": {\"title\": \"blue\"}}")).as(message).containsExactlyElementsOf(complete.keySet());

        isFlushHeld = false;
        flush();
        List<String> isNew = IntStream.range(0, steps).mapToObj(i -> "k" + i).collect(Collectors.toList());
        List<String> isOld = IntStream.range(0, steps).mapToObj(i -> "other" + i).collect(Collectors.toList());
        for (String expression : new String[]{ "{\"filter\": {\"price\": 2}}", "{\"sort\": {\"title\": \"blue\"}}", "{\"filter\": {\"name\": {\"$like\": \"%%tern%%\"}}}" })
            assertThat(ids(expression)).as(message + ", " + expression).containsExactlyInAnyOrderElementsOf(isNew);
        for (String expression : new String[]{ "{\"filter\": {\"price\": 1}}", "{\"sort\": {\"title\": \"red\"}}", "{\"filter\": {\"name\": {\"$like\": \"%%merna%%\"}}}" })
            assertThat(ids(expression)).as(message + ", " + expression).containsExactlyInAnyOrderElementsOf(isOld);
        Injections.deleteAll();
        countFlushes();
    }

    @Test
    public void testLastWriteFailed() throws Throwable
    {
        createDocuments("skiplist", "{'text_paths': 'title'}");
        write("a", OLD, OLD_TIME);
        flush();
        isFlushHeld = true;
        Injections.inject(Injections.newCustom("last_write_failed")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(MemorySegment.class).onMethod("add", "byte[]", "int", "int"))
                                    .add(when("isLastStep").actions().doThrow(IllegalStateException.class, Expression.quote("no space")))
                                    .build());
        stepsLeft = 0;
        assertThatThrownBy(() -> write("a", NEW, NEW_TIME)).isInstanceOf(WriteFailureException.class);
        withView(view -> assertThat(view.compare(steps -> {})).isNull());
        // The older document on disk is still the only way to find this key.
        for (int i = 0; i < 2; i++)
            assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"common\"}}}")).containsExactly("a");
        isFlushHeld = false;
        flush();
        withView(view -> assertThat(view.compare(steps -> {})).isNotNull());
    }

    @Test
    public void testFailedDeletionBeforeAddingItsRow() throws Throwable
    {
        createDocuments("skiplist", "{'text_paths': 'title'}");
        write("a", OLD, OLD_TIME);
        flush();
        isFlushHeld = true;
        Injections.inject(Injections.newCustom("deletion_failed")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.Shard.class).onMethod("deletePartition"))
                                    .add(when("isLastStep").actions().doThrow(IllegalStateException.class, Expression.quote("no space")))
                                    .build());
        stepsLeft = 0;
        assertThatThrownBy(() -> execute("DELETE FROM %s WHERE id = 'a'")).isInstanceOf(WriteFailureException.class);
        withView(view -> assertThat(view.compare(steps -> {})).isNull());
        isFlushHeld = false;
    }

    @Test
    public void testFailureAtEachStep() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie" })
        {
            checkFailureAtEachStep(memtable, MemorySegment.class, "add", IllegalStateException.class, "byte[]", "int", "int");
            checkFailureAtEachStep(memtable, MemorySegment.class, "add", ArithmeticException.class, "byte[]", "int", "int");
            checkFailureAtEachStep(memtable, MemoryText.class, "addWord", ArithmeticException.class);
            checkFailureAtEachStep(memtable, MemoryText.class, "addRow", ArithmeticException.class);
        }
    }

    /**
     * The words of the document are in memory, though no search finds them.
     */
    @Test
    public void testMemoryOfAFailedDocument() throws Throwable
    {
        checkMemoryOfAFailedDocument(MemorySegment.class, "add", 0, "byte[]", "int", "int");
        checkMemoryOfAFailedDocument(MemoryText.class, "addWord", 11_999);
    }

    private void checkMemoryOfAFailedDocument(Class<?> type, String method, int steps, String... parameters) throws Throwable
    {
        createDocuments("skiplist", "{'text_paths': 'title'}");
        Injections.inject(Injections.newCustom("fail_memory_" + method)
                                    .add(InvokePointBuilder.newInvokePoint().onClass(type).onMethod(method, parameters))
                                    .add(when("isLastStep").actions().doThrow(IllegalStateException.class, Expression.quote("no space")))
                                    .build());
        isFlushHeld = true;
        Memtable memtable = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        String document = "{\"title\": \"" + IntStream.range(0, 12_000).mapToObj(i -> "word" + i).collect(Collectors.joining(" ")) + "\"}";
        long before = Memtable.getMemoryUsage(memtable).ownsOnHeap;
        stepsLeft = steps;
        assertThatThrownBy(() -> write("a", document, OLD_TIME)).isInstanceOf(WriteFailureException.class);
        assertThat(Memtable.getMemoryUsage(memtable).ownsOnHeap - before).isGreaterThan(3L * document.length());
        Injections.deleteAll();
        countFlushes();
    }

    /**
     * The index has no words that could fill its memory.
     */
    @Test
    public void testFlushBeforeTheKeysHaveNoSpace() throws Throwable
    {
        createDocuments("skiplist", "{}");
        Injections.inject(Injections.newCustom("trie_nearly_full")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(InMemoryBaseTrie.class).onMethod("reachedAllocatedSizeThreshold"))
                                    .add(when("isTrieNearlyFull").actions().doReturn(true))
                                    .build());
        write("a", OLD, OLD_TIME);
        assertThat(flushes.get()).isZero();
        isTrieNearlyFull = true;
        write("b", OLD, OLD_TIME);
        isTrieNearlyFull = false;
        assertThat(flushes.get()).isEqualTo(1);
        waitForAssert(() -> assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1), 60, TimeUnit.SECONDS);
        assertThat(ids("{\"filter\": {\"price\": 1}}")).containsExactlyInAnyOrder("a", "b");

        // a deletion takes a row of the index too
        for (String deletion : new String[]{ "DELETE doc FROM %s WHERE id = 'a'", "DELETE FROM %s WHERE id = 'a'" })
        {
            flushes.reset();
            isTrieNearlyFull = true;
            execute(deletion);
            isTrieNearlyFull = false;
            assertThat(flushes.get()).as(deletion).isEqualTo(1);
            assertThat(ids("{\"filter\": {\"price\": 1}}")).containsExactly("b");
        }
    }
}
