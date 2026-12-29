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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.datastax.driver.core.Row;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.search.SlowRows;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class UnorderedJsonFilterTest extends JsonIndexTester
{
    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'title'}";
    }

    @After
    public void deleteInjections()
    {
        Injections.Hold.releaseAll();
        Injections.deleteAll();
    }

    private List<String> matching(String filter) throws Exception
    {
        ReadCommand command = parseReadCommand("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": " + filter.replace("%", "%%") + "}')");
        List<String> ids = new ArrayList<>();
        for (Partition partition : Util.getAllUnfiltered(command))
        {
            if (partition.hasRows())
                ids.add(ByteBufferUtil.string(partition.partitionKey().getKey()));
        }
        return ids;
    }

    @Test
    public void testDocumentsOfAnExactFilter() throws Throwable
    {
        createTableWithIndex();
        insert("other", "{\"title\":\"blue boots\",\"price\":7}");
        for (int i = 0; i < 40; i++)
        {
            insert("k" + i, "{\"title\":\"red shoes\",\"price\":" + i + "}");
            if (i == 19)
                flush();
        }
        Injections.Counter parsed = Injections.newCounter("parsed_documents")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(DocumentParser.class).onMethod("parsePaths"))
                                              .build();
        Injections.inject(parsed);
        SlowRows.inject();
        parsed.reset();
        assertThat(matching("{\"title\":{\"$match\":\"red\"}}")).hasSize(40);
        assertThat(parsed.get()).isZero();

        assertThat(matching("{\"title\":{\"$like\":\"%shoe%\"}}")).hasSize(40);
        assertThat(matching("{\"title\":{\"$match\":\"red\"},\"price\":7}")).containsExactly("k7");
    }

    /**
     * The index leaves a long list of values to the documents if the partition has few rows.
     */
    @Test
    public void testConditionThatIsLeftToTheDocuments() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTableWithIndex();
            for (int i = 0; i < 200; i++)
                insert("k" + i, "{\"title\":\"red shoes\",\"price\":" + i + "}");
            String values = IntStream.range(0, 100).mapToObj(String::valueOf).collect(Collectors.joining(","));
            String query = "SELECT id FROM %s WHERE id = ? AND expr(" + index + ", '{\"filter\":{\"title\":{\"$match\":\"red\"},\"price\":{\"$in\":[" + values + "]}}}')";
            beforeAndAfterFlush(() -> {
                assertRows(execute(query, "k99"), row("k99"));
                assertEmpty(execute(query, "k100"));
            });
        }
    }

    /**
     * Reads that were made ahead keep what the index said about their own rows. It leaves the last few of a partition to the documents.
     */
    @Test
    public void testRowsOfPartitionsWithClusterings() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTable("CREATE TABLE %s (id text, c int, doc text, PRIMARY KEY (id, c))");
            createJsonIndex();
            for (int i = 0; i < 600; i++)
            {
                execute("INSERT INTO %s (id, c, doc) VALUES (?, ?, ?)", "k" + i % 3, i, "{\"price\":" + i % 2 + ",\"n\":" + i + "}");
                if (i == 299)
                    flush();
            }
            Injections.Counter parsed = Injections.newCounter("parsed_rows")
                                                  .add(InvokePointBuilder.newInvokePoint().onClass(DocumentParser.class).onMethod("parsePaths"))
                                                  .build();
            Injections.inject(parsed);
            SlowRows.inject();
            parsed.reset();
            List<Integer> found = new ArrayList<>();
            for (Row row : executeNetWithPaging("SELECT c FROM %s WHERE id = 'k1' AND expr(" + index + ", '{\"filter\":{\"price\":1}}')", 7))
                found.add(row.getInt(0));
            assertThat(found).isEqualTo(IntStream.range(0, 100).mapToObj(i -> 6 * i + 1).collect(Collectors.toList()));
            assertThat(parsed.get()).isLessThan(10);
        }
    }

    @Test
    public void testDocumentChangedAfterTheSearch() throws Throwable
    {
        createTableWithIndex();
        for (long timestamp : new long[]{ 10, 11 })
        {
            String id = "k" + timestamp;
            execute("INSERT INTO %s (id, doc) VALUES (?, '{\"price\":1}') USING TIMESTAMP 10", id);
            Injections.Hold read = Injections.newHold("read_document_" + timestamp)
                                             .add(InvokePointBuilder.newInvokePoint().onClass(UnorderedRows.class).onMethod("readRow"))
                                             .build();
            Injections.inject(read);
            CompletableFuture<List<String>> result = CompletableFuture.supplyAsync(() -> ids("{\"price\":1}", null));
            try
            {
                read.awaitHeld();
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"price\":2}') USING TIMESTAMP ?", id, timestamp);
            }
            finally
            {
                read.release();
            }
            assertThat(result.get(10, TimeUnit.SECONDS)).isEmpty();
        }
    }
}
