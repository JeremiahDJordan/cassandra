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
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ResultSet;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Searches for the vectors nearest to one among the rows that match a filter, compared with all rows of a model.
 */
public class JsonIndexVectorTest extends JsonCQLTester
{
    private static final int DIMENSION = 16;
    private static final String TEXT_AND_PATTERNS = " WITH OPTIONS = {'text_paths': 'text', 'index_analyzer': 'standard', 'pattern_paths': 'text'}";

    private static final class Chunk
    {
        private int tenant;
        private int kind;
        private boolean isDocument;
        private float[] vector;

        private String document()
        {
            return "{\"tenant\": \"t" + tenant + "\", \"kind\": " + kind + ", \"acl\": [\"g" + kind % 7 + "\", \"g" + (kind % 7 + 7) + "\"], \"text\": \"" + text() + "\"}";
        }

        private String text()
        {
            return "chunk about kind" + kind % 10 + (kind % 4 == 0 ? " and leave" : " or work");
        }
    }

    private static final Pattern EXPRESSION = Pattern.compile("'(\\{.*})'");
    private static final Pattern SORT = Pattern.compile("(, )?\"sort\": \\{\"\\$vector\": (?:\\[([^]]*)]|\\{\"\\$binary\": \"([^\"]*)\"})}(?:, \"candidates\": (\\d+))?");

    private final Random random = new Random(20261225);
    private final Map<String, Chunk> model = new TreeMap<>();
    private String index;
    private String vectorIndex;

    private void createTableWithIndexes(String similarity)
    {
        createTableWithIndexes(similarity, "");
    }

    private void createTableWithIndexes(String similarity, String options)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, " + DIMENSION + ">, note text)");
        disableCompaction();
        createJsonIndex(options);
        vectorIndex = createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': '" + similarity + "'}");
        model.clear();
    }

    private void createJsonIndex(String options)
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'' + options);
    }

    private float[] randomVector()
    {
        float[] vector = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++)
            vector[i] = (float) random.nextGaussian();
        return vector;
    }

    private static float[] near(float[] vector, double distance, Random random)
    {
        float[] near = vector.clone();
        for (int i = 0; i < near.length; i++)
            near[i] += (float) (distance * random.nextGaussian());
        return near;
    }

    private void insert(String id, int tenant, int kind, float[] vector)
    {
        Chunk chunk = new Chunk();
        chunk.isDocument = true;
        chunk.tenant = tenant;
        chunk.kind = kind;
        chunk.vector = vector;
        model.put(id, chunk);
        execute("INSERT INTO %s (id, doc, embedding, note) VALUES (?, ?, ?, 'n')", id, chunk.document(), cqlVector(vector));
    }

    private void updateDocument(String id, int tenant, int kind)
    {
        Chunk chunk = model.computeIfAbsent(id, i -> new Chunk());
        chunk.isDocument = true;
        chunk.tenant = tenant;
        chunk.kind = kind;
        execute("UPDATE %s SET doc = ? WHERE id = ?", chunk.document(), id);
    }

    private void updateVector(String id, float[] vector)
    {
        model.computeIfAbsent(id, i -> new Chunk()).vector = vector;
        execute("UPDATE %s SET embedding = ? WHERE id = ?", cqlVector(vector), id);
    }

    private static Vector<Float> cqlVector(float[] values)
    {
        Float[] boxed = new Float[values.length];
        for (int i = 0; i < values.length; i++)
            boxed[i] = values[i];
        return new Vector<>(boxed);
    }

    private static double cosine(float[] a, float[] b)
    {
        double lengthOfA = 0;
        double lengthOfB = 0;
        for (int i = 0; i < a.length; i++)
        {
            lengthOfA += (double) a[i] * a[i];
            lengthOfB += (double) b[i] * b[i];
        }
        double cosine = 0;
        for (int i = 0; i < a.length; i++)
            cosine += a[i] / Math.sqrt(lengthOfA) * (b[i] / Math.sqrt(lengthOfB));
        return cosine;
    }

    /** @return the nearest chunks that match, by a comparison with all of them */
    private List<String> nearest(Predicate<Chunk> filter, float[] query, int limit)
    {
        return model.entrySet().stream()
                    .filter(e -> e.getValue().isDocument && e.getValue().vector != null && filter.test(e.getValue()))
                    .sorted(Comparator.comparingDouble(e -> -cosine(e.getValue().vector, query)))
                    .limit(limit)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
    }

    private static String binary(float[] vector)
    {
        ByteBuffer bytes = ByteBuffer.allocate(4 * vector.length);
        for (float number : vector)
            bytes.putFloat(number);
        return "{\"$binary\": \"" + Base64.getEncoder().encodeToString(bytes.array()) + "\"}";
    }

    private String query(String columns, String filter, String vector, int limit)
    {
        return "SELECT " + columns + " FROM " + KEYSPACE + '.' + currentTable() + " WHERE expr(" + index + ", '{" + (filter == null ? "" : "\"filter\": " + filter.replace("%", "%%") + ", ") +
               "\"sort\": {\"$vector\": " + vector + "}}')" + (limit == 0 ? "" : " LIMIT " + limit);
    }

    private static String withCandidates(String query, int candidates)
    {
        return query.replace("}')", ", \"candidates\": " + candidates + "}')");
    }

    private List<String> search(String filter, float[] query, int limit)
    {
        return search(query("id", filter, binary(query), limit));
    }

    /**
     * @param statement with the vector in the expression
     * @return what it finds, which has to be the same with the vector in the ORDER BY
     */
    private List<String> search(String statement)
    {
        List<String> found = ids(executeNet(statement));
        assertThat(ids(executeNet(withOrderBy(statement, "embedding")))).as(statement).isEqualTo(found);
        return found;
    }

    /**
     * @return the statement with the vector in its ORDER BY. The vector and the expression are bound values
     */
    private BoundStatement withOrderBy(String statement, String column)
    {
        Matcher expression = EXPRESSION.matcher(statement);
        assertThat(expression.find()).isTrue();
        Matcher sort = SORT.matcher(expression.group(1));
        assertThat(sort.find()).isTrue();
        int end = statement.indexOf(" LIMIT ");
        String cql = expression.replaceFirst("?");
        end += cql.length() - statement.length();
        cql = cql.substring(0, end) + " ORDER BY " + column + " ANN OF ?" + cql.substring(end) + (sort.group(4) == null ? "" : " WITH ann_options = {'rerank_k': " + sort.group(4) + '}');
        ByteBuffer vector = sort.group(3) != null ? ByteBuffer.wrap(Base64.getDecoder().decode(sort.group(3))) : vectorOf(sort.group(2));
        return sessionNet().prepare(formatQuery(cql)).bind().setString(0, sort.replaceFirst("").replace("%%", "%")).setBytesUnsafe(1, vector);
    }

    private static ByteBuffer vectorOf(String array)
    {
        String[] numbers = array.split(",");
        ByteBuffer vector = ByteBuffer.allocate(Float.BYTES * numbers.length);
        for (String number : numbers)
            vector.putFloat(Float.parseFloat(number.trim()));
        vector.flip();
        return vector;
    }

    private static List<String> ids(ResultSet result)
    {
        List<String> ids = new ArrayList<>();
        result.forEach(row -> ids.add(row.getString("id")));
        return ids;
    }

    private void assertSameAsModel(String filter, Predicate<Chunk> matches)
    {
        for (int i = 0; i < 3; i++)
        {
            float[] query = randomVector();
            assertThat(search(filter, query, 10)).as(filter).isEqualTo(nearest(matches, query, 10));
        }
    }

    private double recall(String filter, Predicate<Chunk> matches, List<float[]> queries, int limit)
    {
        int found = 0;
        for (float[] query : queries)
        {
            List<String> ids = search(filter, query, limit);
            assertThat(ids).hasSize(limit).doesNotHaveDuplicates();
            assertThat(ids).allMatch(id -> matches.test(model.get(id)));
            Set<String> nearest = new HashSet<>(nearest(matches, query, limit));
            found += (int) ids.stream().filter(nearest::contains).count();
        }
        return (double) found / (limit * queries.size());
    }

    @Test
    public void testNearestChunksOfATenant()
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 6000; i++)
        {
            insert("c" + i, i % 20, i % 50, randomVector());
            if (i % 2000 == 1500)
                flush();
        }
        for (int i = 0; i < 3; i++)
        {
            assertSameAsModel("{\"tenant\": \"t3\"}", chunk -> chunk.tenant == 3);
            assertSameAsModel("{\"tenant\": \"t3\", \"kind\": {\"$gte\": 20}}", chunk -> chunk.tenant == 3 && chunk.kind >= 20);
            assertSameAsModel("{\"tenant\": \"t4\", \"acl\": {\"$in\": [\"g1\", \"g9\"]}}", chunk -> chunk.tenant == 4 && (chunk.kind % 7 == 1 || chunk.kind % 7 == 2));
            assertSameAsModel("{\"tenant\": \"unknown\"}", chunk -> false);
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    @Test
    public void testFilterByWordsAndPatterns()
    {
        for (String options : new String[]{ "", TEXT_AND_PATTERNS })
        {
            createTableWithIndexes("cosine", options);
            for (int i = 0; i < 6000; i++)
            {
                insert("c" + i, i % 40, i % 100, randomVector());
                if (i % 2500 == 2499)
                    flush();
            }
            for (int i = 0; i < 2; i++)
            {
                assertSameAsModel("{\"tenant\": \"t3\", \"text\": {\"$like\": \"%kind_ or%\"}}", chunk -> chunk.tenant == 3 && chunk.kind % 4 != 0);
                assertSameAsModel("{\"text\": {\"$like\": \"%kind4 and%\"}}", chunk -> chunk.kind % 10 == 4 && chunk.kind % 4 == 0);
                assertSameAsModel("{\"tenant\": {\"$fuzzy\": \"t33x\"}}", chunk -> chunk.tenant == 33);
                if (!options.isEmpty())
                {
                    assertSameAsModel("{\"text\": {\"$match\": \"leave kind4\"}}", chunk -> chunk.kind % 10 == 4 && chunk.kind % 4 == 0);
                    assertSameAsModel("{\"tenant\": \"t7\", \"text\": {\"$match\": \"work\"}}", chunk -> chunk.tenant == 7 && chunk.kind % 4 != 0);
                }
                flush();
                compact();
            }
        }
    }

    /**
     * The ways to search depend on how many rows match.
     */
    @Test
    public void testRecallWithFiltersThatKeepMany()
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 12000; i++)
        {
            insert("c" + i, i % 3, i % 100, randomVector());
            if (i == 5000 || i == 11000)
                flush();
        }
        List<float[]> queries = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            queries.add(randomVector());
        for (int i = 0; i < 2; i++)
        {
            for (int kinds : new int[]{ 2, 12, 60, 100 })
                assertThat(recall("{\"kind\": {\"$lt\": " + kinds + "}}", chunk -> chunk.kind < kinds, queries, 10)).as(kinds + " of 100 kinds").isGreaterThanOrEqualTo(0.95);
            assertThat(recall(null, chunk -> true, queries, 10)).isGreaterThanOrEqualTo(0.95);
            compact();
        }
    }

    /**
     * Most rows match, but none of those that are near to the query. As many of the nearest matching rows are found as with a filter on a column with a storage-attached index.
     */
    @Test
    public void testFilterThatRefusesTheNearest()
    {
        createTableWithIndexes("cosine");
        float[] center = randomVector();
        for (int i = 0; i < 12000; i++)
        {
            boolean isNear = i % 5 < 2;
            insert("c" + i, isNear ? 1 : 0, i % 100, isNear ? near(center, 0.2, random) : randomVector());
            if (i == 6000)
                flush();
        }
        for (Map.Entry<String, Chunk> row : model.entrySet())
            execute("UPDATE %s SET note = ? WHERE id = ?", "t" + row.getValue().tenant, row.getKey());
        flush();
        createIndex("CREATE CUSTOM INDEX ON %s (note) USING 'StorageAttachedIndex'");
        List<float[]> queries = new ArrayList<>();
        for (int i = 0; i < 40; i++)
            queries.add(near(center, 0.1, random));
        for (int tenant = 0; tenant < 2; tenant++)
        {
            int wanted = tenant;
            int found = 0;
            for (float[] query : queries)
            {
                Set<String> nearest = new HashSet<>(nearest(chunk -> chunk.tenant == wanted, query, 10));
                for (UntypedResultSet.Row row : execute("SELECT id FROM %s WHERE note = ? ORDER BY embedding ANN OF ? LIMIT 10", "t" + tenant, cqlVector(query)))
                    found += nearest.contains(row.getString("id")) ? 1 : 0;
            }
            double ofColumn = found / 400.0;
            assertThat(recall("{\"tenant\": \"t" + tenant + "\"}", chunk -> chunk.tenant == wanted, queries, 10)).as("tenant %s, with the column %s", tenant, ofColumn)
                                                                                                          .isGreaterThanOrEqualTo(Math.max(0.9, ofColumn - 0.02));
        }
    }

    /**
     * The document and the vector of a row are in different sstables, or one of them is in a memtable.
     */
    @Test
    public void testDocumentAndVectorWrittenApart()
    {
        for (int flushes = 0; flushes < 4; flushes++)
        {
            createTableWithIndexes("cosine");
            float[] query = randomVector();
            for (int i = 0; i < 50; i++)
                insert("c" + i, 1, i, randomVector());
            insert("granted", 2, 0, near(query, 0.01, random));
            insert("revoked", 1, 0, near(query, 0.02, random));
            insert("comes", 1, 0, randomVector());
            insert("goes", 1, 0, near(query, 0.03, random));
            insert("loses", 1, 0, near(query, 0.04, random));
            insert("deleted", 1, 0, near(query, 0.05, random));
            updateVector("only", near(query, 0.06, random));
            if ((flushes & 1) != 0)
                flush();

            updateDocument("granted", 1, 0);
            updateDocument("revoked", 2, 0);
            updateVector("comes", near(query, 0.07, random));
            updateVector("goes", randomVector());
            execute("DELETE embedding FROM %s WHERE id = 'loses'");
            model.get("loses").vector = null;
            execute("DELETE FROM %s WHERE id = 'deleted'");
            model.remove("deleted");
            // a row before the others that only one of the indexes has
            updateVector("a", near(query, 0.01, random));
            updateDocument("b", 1, 0);
            if ((flushes & 2) != 0)
                flush();

            for (int i = 0; i < 2; i++)
            {
                assertThat(search("{\"tenant\": \"t1\"}", query, 10)).isEqualTo(nearest(chunk -> chunk.tenant == 1, query, 10)).startsWith("granted", "comes");
                assertThat(search("{\"tenant\": \"t2\"}", query, 10)).containsExactly("revoked");
                assertThat(search(null, query, 100)).isEqualTo(nearest(chunk -> true, query, 100));
                flush();
                compact();
            }

            updateDocument("only", 1, 0);
            assertThat(search("{\"tenant\": \"t1\"}", query, 10)).isEqualTo(nearest(chunk -> chunk.tenant == 1, query, 10)).contains("only");
        }
    }

    @Test
    public void testExpiredVector() throws InterruptedException
    {
        createTableWithIndexes("cosine");
        float[] query = randomVector();
        insert("a", 1, 1, near(query, 0.01, random));
        insert("b", 1, 1, near(query, 0.1, random));
        execute("UPDATE %s USING TTL 1 SET embedding = ? WHERE id = 'a'", cqlVector(query));
        flush();
        Thread.sleep(2100);
        assertThat(search("{\"tenant\": \"t1\"}", query, 10)).containsExactly("b");
    }

    /**
     * A page can't promise that the pages before it missed nothing, so there is only one.
     */
    @Test
    public void testOnePageWhateverItsSize()
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 300; i++)
        {
            insert("c" + i, i % 2, i % 100, randomVector());
            if (i == 200)
                flush();
        }
        float[] query = randomVector();
        for (int pageSize : new int[]{ 1, 7, 60 })
        {
            String statement = query("id", "{\"tenant\": \"t1\"}", binary(query), 60);
            for (ResultSet result : List.of(executeNetWithPaging(statement, pageSize), executeNet(withOrderBy(statement, "embedding").setFetchSize(pageSize))))
            {
                assertThat(result.getAvailableWithoutFetching()).isEqualTo(60);
                assertThat(result.getExecutionInfo().getPagingState()).isNull();
                assertThat(ids(result)).isEqualTo(nearest(chunk -> chunk.tenant == 1, query, 60));
            }
        }
    }

    /**
     * A graph gives its candidates in any order, so the keys of a batch can be before those of an earlier one.
     */
    @Test
    public void testBatchesOfKeysInAnyOrder() throws IOException
    {
        createTableWithIndexes("cosine", TEXT_AND_PATTERNS);
        for (int i = 0; i < 4000; i++)
        {
            insert("c" + i, i % 5, i % 100, randomVector());
            if (i % 1300 == 1299)
                flush();
        }
        Map<String, Chunk> replaced = new HashMap<>();
        for (int i = 0; i < 4000; i += 9)
        {
            Chunk before = new Chunk();
            before.tenant = i % 5;
            before.kind = i % 100;
            replaced.put("c" + i, before);
            updateDocument("c" + i, (i + 1) % 5, i % 100);
        }
        flush();
        AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        Map<String, Predicate<Chunk>> filters = new HashMap<>();
        filters.put("{\"tenant\": \"t1\"}", chunk -> chunk.tenant == 1);
        filters.put("{\"tenant\": {\"$ne\": \"t1\"}}", chunk -> chunk.tenant != 1);
        filters.put("{\"kind\": {\"$gte\": 20, \"$lt\": 70}}", chunk -> chunk.kind >= 20 && chunk.kind < 70);
        filters.put("{\"tenant\": \"t2\", \"acl\": {\"$in\": [\"g1\", \"g9\"]}}", chunk -> chunk.tenant == 2 && (chunk.kind % 7 == 1 || chunk.kind % 7 == 2));
        filters.put("{\"$or\": [{\"tenant\": \"t3\"}, {\"kind\": 5}]}", chunk -> chunk.tenant == 3 || chunk.kind == 5);
        filters.put("{\"text\": {\"$match\": \"leave kind4\"}}", chunk -> chunk.kind % 4 == 0 && chunk.kind % 10 == 4);
        filters.put("{\"text\": {\"$like\": \"%kind4 a%\"}}", chunk -> chunk.kind % 4 == 0 && chunk.kind % 10 == 4);
        filters.put("{\"text\": {\"$like\": \"%kind_ or%\"}, \"tenant\": \"t2\"}", chunk -> chunk.tenant == 2 && chunk.kind % 4 != 0);
        AbstractBounds<PartitionPosition> all = DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange();
        for (Map.Entry<String, Predicate<Chunk>> filter : filters.entrySet())
        {
            JsonExpression expression = jsonIndex.customExpressionFor(currentTableMetadata(), UTF8Type.instance.decompose("{\"filter\": " + filter.getKey() + '}'));
            try (FilteredKeys keys = jsonIndex.filteredKeys(expression, List.of(all), steps -> {}))
            {
                Set<String> retained = new HashSet<>();
                List<String> ids = new ArrayList<>(model.keySet());
                Collections.shuffle(ids, random);
                for (int from = 0; from < ids.size(); )
                {
                    int to = Math.min(ids.size(), from + 1 + random.nextInt(40));
                    List<RowKey> batch = ids.subList(from, to).stream().map(this::key).map(RowKey::of).sorted().collect(Collectors.toList());
                    List<RowKey> kept = keys.retain(batch);
                    assertThat(kept).isSorted().isSubsetOf(batch);
                    kept.forEach(key -> retained.add(UTF8Type.instance.compose(key.partitionKey.getKey())));
                    from = to;
                }
                Set<String> expected = model.entrySet().stream().filter(e -> filter.getValue().test(e.getValue())).map(Map.Entry::getKey).collect(Collectors.toSet());
                assertThat(retained).as(filter.getKey()).containsAll(expected);
                // only the row can tell that an sstable has an older document, or what a string is that a pattern may match
                retained.removeAll(expected);
                if (!filter.getKey().contains("$like"))
                    assertThat(retained).as(filter.getKey()).allMatch(id -> replaced.containsKey(id) && filter.getValue().test(replaced.get(id)));

                List<RowKey> listed = new ArrayList<>();
                for (RowKey key = keys.next(); key != null; key = keys.next())
                    listed.add(key);
                assertThat(listed).isSorted().doesNotHaveDuplicates().containsAll(expected.stream().map(this::key).map(RowKey::of).collect(Collectors.toList()));
            }
        }
    }

    /**
     * The search takes its view of the vectors after that of the documents.
     */
    @Test
    public void testFlushAfterTheViewOfTheDocuments() throws IOException
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 100; i++)
            insert("c" + i, i % 5, i, randomVector());
        AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        JsonExpression expression = jsonIndex.customExpressionFor(currentTableMetadata(), UTF8Type.instance.decompose("{\"filter\": {\"tenant\": \"t1\"}}"));
        AbstractBounds<PartitionPosition> all = DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange();
        try (FilteredKeys keys = jsonIndex.filteredKeys(expression, List.of(all), steps -> {}))
        {
            flush();
            List<RowKey> matching = model.entrySet().stream().filter(e -> e.getValue().tenant == 1).map(e -> RowKey.of(key(e.getKey()))).sorted().collect(Collectors.toList());
            assertThat(keys.retain(matching)).isEqualTo(matching);
        }
    }

    /**
     * The view of the documents has the older ones only.
     */
    @Test
    public void testDocumentsReplacedAfterTheView() throws IOException
    {
        for (boolean isOnDisk : new boolean[]{ true, false })
        {
            for (boolean isFlushedAfter : new boolean[]{ true, false })
            {
                model.clear();
                createTableWithIndexes("cosine");
                for (int i = 0; i < 100; i++)
                    insert("c" + i, i % 5, i, randomVector());
                if (isOnDisk)
                    flush();
                // the view knows that these don't match any more
                for (int i = 1; i < 100; i += 10)
                    updateDocument("c" + i, 2, i);
                AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
                JsonExpression expression = jsonIndex.customExpressionFor(currentTableMetadata(), UTF8Type.instance.decompose("{\"filter\": {\"tenant\": \"t1\"}}"));
                AbstractBounds<PartitionPosition> all = DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange();
                try (FilteredKeys keys = jsonIndex.filteredKeys(expression, List.of(all), steps -> {}))
                {
                    updateDocument("c6", 1, 1000);
                    updateDocument("c16", 1, 1001);
                    if (isFlushedAfter)
                        flush();
                    List<RowKey> listed = new ArrayList<>();
                    for (RowKey key = keys.next(); key != null; key = keys.next())
                        listed.add(key);
                    List<RowKey> matching = model.entrySet().stream().filter(e -> e.getValue().tenant == 1).map(e -> RowKey.of(key(e.getKey()))).sorted().collect(Collectors.toList());
                    assertThat(listed).as("on disk: %s, flushed after: %s", isOnDisk, isFlushedAfter).isEqualTo(matching);
                }
            }
        }
    }

    @Test
    public void testViewOfADroppedIndex()
    {
        createTableWithIndexes("cosine");
        insert("c1", 1, 1, randomVector());
        AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        JsonExpression expression = jsonIndex.customExpressionFor(currentTableMetadata(), UTF8Type.instance.decompose("{\"filter\": {\"tenant\": \"t1\"}}"));
        AbstractBounds<PartitionPosition> all = DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange();
        dropIndex("DROP INDEX %s." + index);
        assertThatThrownBy(() -> jsonIndex.filteredKeys(expression, List.of(all), steps -> {}).close()).isInstanceOf(IndexNotAvailableException.class);
    }

    private DecoratedKey key(String id)
    {
        return getCurrentColumnFamilyStore().decorateKey(UTF8Type.instance.decompose(id));
    }

    @Test
    public void testOtherSimilarities()
    {
        for (String similarity : new String[]{ "euclidean", "dot_product" })
        {
            createTableWithIndexes(similarity);
            float[] query = randomVector();
            // the same direction, so only the lengths differ
            for (int i = 1; i <= 9; i++)
            {
                float[] vector = query.clone();
                for (int j = 0; j < vector.length; j++)
                    vector[j] *= i / 5f * (i % 2 == 0 && similarity.equals("dot_product") ? -1 : 1);
                insert("c" + i, 1, i, vector);
            }
            for (int i = 0; i < 2; i++)
            {
                List<String> ids = search("{\"tenant\": \"t1\"}", query, 9);
                if (similarity.equals("euclidean"))
                    assertThat(ids).startsWith("c5").endsWith("c9").containsExactlyInAnyOrderElementsOf(model.keySet());
                else
                    assertThat(ids).containsExactly("c9", "c7", "c5", "c3", "c1", "c2", "c4", "c6", "c8");
                flush();
            }
        }
    }

    @Test
    public void testManyRowsWithTheSameVector()
    {
        createTableWithIndexes("cosine");
        float[] same = randomVector();
        for (int i = 0; i < 3000; i++)
            insert("c" + i, i % 2, i % 100, i % 3 == 0 ? randomVector() : same);
        Set<String> matching = model.entrySet().stream()
                                    .filter(e -> e.getValue().tenant == 1 && e.getValue().kind < 40 && e.getValue().vector == same)
                                    .map(Map.Entry::getKey)
                                    .collect(Collectors.toSet());
        for (int i = 0; i < 2; i++)
        {
            List<String> ids = search("{\"tenant\": \"t1\"}", same, 100);
            assertThat(ids).hasSize(100).doesNotHaveDuplicates();
            assertThat(ids).allMatch(id -> model.get(id).tenant == 1 && model.get(id).vector == same);
            for (int limit : new int[]{ 1, 10, matching.size() })
                assertThat(search("{\"tenant\": \"t1\", \"kind\": {\"$lt\": 40}}", same, limit)).hasSize(limit).doesNotHaveDuplicates().isSubsetOf(matching);
            flush();
        }
    }

    /**
     * The number of matching rows in a range is estimated from a part of them, so that it can be 0 when there is one.
     */
    @Test
    public void testRangesWithOneOfManyRows()
    {
        createTableWithIndexes("cosine");
        // all in the same shard of the memtable, or in two
        List<String> ids = new ArrayList<>();
        for (int i = 0; ids.size() < 2500; i++)
        {
            long token = key("c" + i).getToken().getLongValue();
            if (token > 0 && token < 1L << 57)
                ids.add("c" + i);
        }
        ids.sort(Comparator.comparing(this::key));
        for (String id : ids)
            insert(id, 1, 1, randomVector());
        String query = query("id", "{\"tenant\": \"t1\"}", binary(randomVector()), 0);
        for (int i = 1; i < ids.size(); i += 17)
        {
            String range = " AND token(id) > " + key(ids.get(i - 1)).getToken() + " AND token(id) <= " + key(ids.get(i)).getToken();
            assertThat(search(query + range + " LIMIT 3")).containsExactly(ids.get(i));
        }
    }

    /**
     * Whether such a document matches is only known when its row is read.
     */
    @Test
    public void testDocumentOverTheLimits()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        String numbers = "0, ".repeat(100_000) + '0';
        execute("INSERT INTO %s (id, doc, embedding) VALUES ('over', ?, [1, 1])", "{\"list\": [" + numbers + "], \"kind\": \"x\"}");
        execute("INSERT INTO %s (id, doc, embedding) VALUES ('other', '{\"kind\": \"y\"}', [1, 0])");
        flush();
        createJsonIndex("");
        assertThat(search(query("id", "{\"kind\": \"x\"}", "[1, 0]", 1))).containsExactly("over");
    }

    /**
     * A dot product can lose the smaller terms when the vector index adds floats.
     */
    @Test
    public void testLargeNumbersThatCancelOut()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 3>)");
        disableCompaction();
        createJsonIndex("");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'dot_product'}");
        execute("INSERT INTO %s (id, doc, embedding) VALUES ('a', '{\"kind\": \"x\"}', [0, 0.5, 0])");
        execute("INSERT INTO %s (id, doc, embedding) VALUES ('b', '{\"kind\": \"x\"}', [1, 1, 1])");
        for (int i = 0; i < 2; i++)
        {
            for (int limit : new int[]{ 1, 2 })
            {
                for (String vector : List.of("[100000000, 1, -100000000]", "[100000000, -1, -100000000]"))
                    assertSameAsVectorIndex("x", vector, limit);
            }
            flush();
        }

        // a vector that is much longer than those that seem to be the nearest
        execute("INSERT INTO %s (id, doc, embedding) VALUES ('long', '{\"kind\": \"y\"}', [100000, 200, 100000])");
        execute("INSERT INTO %s (id, doc, embedding) VALUES ('short', '{\"kind\": \"y\"}', [0, 10, 0])");
        for (int i = 0; i < 2; i++)
        {
            assertSameAsVectorIndex("y", "[100000, 1, -100000]", 1);
            flush();
        }
    }

    private void assertSameAsVectorIndex(String kind, String vector, int limit)
    {
        List<String> expected = ids(executeNet("SELECT id FROM %s ORDER BY embedding ANN OF " + vector + " LIMIT 4"));
        expected.retainAll(kind.equals("x") ? List.of("a", "b") : List.of("long", "short"));
        assertThat(expected).hasSize(2);
        assertThat(search(query("id", "{\"kind\": \"" + kind + "\"}", vector, limit))).isEqualTo(expected.subList(0, limit));
    }

    @Test
    public void testFormsOfTheQuery()
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 30; i++)
            insert("c" + i, 1, i, randomVector());
        float[] query = randomVector();
        List<String> nearest = nearest(chunk -> true, query, 5);
        List<String> numbers = new ArrayList<>();
        for (float number : query)
            numbers.add(Float.toString(number));
        String array = '[' + String.join(", ", numbers) + ']';
        for (String columns : new String[]{ "id", "*", "id, note", "id, similarity_cosine(embedding, " + array + ')' })
        {
            assertThat(search(query(columns, null, array, 5))).isEqualTo(nearest);
            assertThat(search(query(columns, null, binary(query), 5))).isEqualTo(nearest);
        }
        assertThat(execute(query("id", null, array, 5)).stream().map(row -> row.getString("id")).collect(Collectors.toList())).isEqualTo(nearest);
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text)");
        createJsonIndex("");
        String array = randomArray(DIMENSION);
        assertInvalidMessage("needs a column of type vector<float, n>", query("id", null, array, 5));

        execute("ALTER TABLE %s ADD embedding vector<float, " + DIMENSION + '>');
        assertInvalidMessage("needs a StorageAttachedIndex", query("id", null, array, 5));
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
        assertInvalidMessage("SAI based ORDER BY clause requires a LIMIT that is not greater than 1000. LIMIT was NO LIMIT", query("id", null, array, 0));
        assertInvalidMessage("SAI based ORDER BY clause requires a LIMIT that is not greater than 1000. LIMIT was 1001", query("id", null, array, 1001));
        assertInvalidMessage("$vector has 3 numbers, but the vectors in column embedding have 16", query("id", null, "[1, 2, 3]", 5));
        assertInvalidMessage("near-zero vectors", query("id", null, '[' + String.join(", ", Collections.nCopies(DIMENSION, "0")) + ']', 5));
        assertInvalidMessage("Not a number", query("id", null, "[1, \"a\"]", 5));
        assertInvalidMessage("Neither an array of numbers", query("id", null, "1", 5));
        assertInvalidMessage("Neither an array of numbers", query("id", null, "[]", 5));
        assertInvalidMessage("Not a vector: 3 bytes", query("id", null, "{\"$binary\": \"AAAA\"}", 5));
        assertThat(search(query("id", null, array, 5))).isEmpty();

        execute("ALTER TABLE %s ADD other vector<float, 2>");
        assertInvalidMessage("$vector could be", query("id", null, array, 5));
    }

    private ReadCommand command(String select, String filter, float[] query)
    {
        return parseReadCommand(String.format(select.replace("?", "%s") + "5 WITH ann_options = {'rerank_k': 7}", "%s", "'" + filter + "'", Arrays.toString(query)));
    }

    /**
     * The statement stays the same for the client.
     */
    @Test
    public void testPreparedStatementAfterChangesOfTheIndexes()
    {
        createTableWithIndexes("cosine");
        execute("ALTER TABLE %s ADD other vector<float, 2>");
        for (int i = 0; i < 20; i++)
            insert("c" + i, 1, i, randomVector());
        float[] query = randomVector();
        BoundStatement statement = withOrderBy(query("id", null, binary(query), 5), "embedding");
        List<String> nearest = nearest(chunk -> true, query, 5);
        assertThat(ids(executeNet(statement))).isEqualTo(nearest);

        dropIndex("DROP INDEX %s." + index);
        assertThatThrownBy(() -> executeNet(statement)).hasMessageContaining("index " + index + " not found");
        String create = "CREATE CUSTOM INDEX " + index + " ON %s (doc) USING '" + JsonIndex.class.getName() + '\'';
        createIndex(create + " WITH OPTIONS = {'vector_column': 'other'}");
        assertThat(ids(executeNet(statement))).isEqualTo(nearest);

        dropIndex("DROP INDEX %s." + vectorIndex);
        assertThatThrownBy(() -> executeNet(statement)).hasMessageContaining("requires the column to be indexed");
        createIndex("CREATE CUSTOM INDEX " + vectorIndex + " ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'dot_product'}");
        List<String> byProduct = ids(executeNet(statement));
        assertThat(byProduct).hasSize(5).isEqualTo(ids(executeNet(withOrderBy(query("id", null, binary(query), 5), "embedding")))).isNotEqualTo(nearest);

        // an index that can't take the order
        dropIndex("DROP INDEX %s." + index);
        createIndex("CREATE CUSTOM INDEX " + index + " ON %s (doc) USING '" + StubIndex.class.getName() + '\'');
        assertThatThrownBy(() -> executeNet(statement)).hasMessageContaining("Error preparing query, got ERROR INVALID");
    }

    private String randomArray(int length)
    {
        List<String> numbers = new ArrayList<>();
        for (int i = 0; i < length; i++)
            numbers.add(Float.toString(random.nextFloat()));
        return '[' + String.join(", ", numbers) + ']';
    }

    @Test
    public void testNamedColumn()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, " + DIMENSION + ">, other vector<float, 2>)");
        createJsonIndex(" WITH OPTIONS = {'vector_column': 'other'}");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s (other) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (id, doc, other) VALUES ('a', '{}', [1, 1])");
        execute("INSERT INTO %s (id, doc, other) VALUES ('b', '{}', [1, 2])");
        String statement = query("id", null, "[1, 3]", 5);
        assertThat(ids(executeNet(statement))).containsExactly("b", "a");
        assertThat(ids(executeNet(withOrderBy(statement, "other")))).containsExactly("b", "a");

        // the statement can name any of them
        execute("UPDATE %s SET embedding = ? WHERE id = 'a'", cqlVector(randomVector()));
        execute("UPDATE %s SET embedding = ? WHERE id = 'c'", cqlVector(randomVector()));
        execute("UPDATE %s SET doc = '{}' WHERE id = 'c'");
        for (int i = 0; i < 2; i++)
        {
            assertThat(ids(executeNet(withOrderBy(query("id", null, randomArray(DIMENSION), 5), "embedding")))).containsExactlyInAnyOrder("a", "c");
            assertThat(ids(executeNet(withOrderBy(statement, "other")))).containsExactly("b", "a");
            flush();
        }
    }

    @Test
    public void testFacetsOfSortedRows() throws Throwable
    {
        createTableWithIndexes("cosine", TEXT_AND_PATTERNS);
        float[] vector = randomVector();
        for (int i = 0; i < 10; i++)
            insert("c" + i, i % 2, i, i == 1 ? vector : randomVector());
        execute("INSERT INTO %s (id, doc, note) VALUES ('missing', '{\"tenant\": \"t1\", \"kind\": 100}', 'n')");
        execute("UPDATE %s SET note = 'blue' WHERE id IN ('c0', 'c1', 'c3')");
        String select = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1 FACET BY note";
        String nearest = "{\"sort\": {\"$vector\": " + binary(vector) + "}, \"candidates\": 3, \"filter\": {\"tenant\": \"t1\"}}";
        String byKind = "{\"filter\": {\"tenant\": \"t1\"}, \"sort\": {\"kind\": 1}}";
        beforeAndAfterFlush(() -> {
            for (String expression : List.of(nearest, byKind))
            {
                ResultSet result = executeNet(select, expression);
                assertThat(ids(result)).containsExactly("c1");
                assertThat(UTF8Type.instance.compose(result.getExecutionInfo().getIncomingPayload().get("facets")))
                .isEqualTo("{\"note\": [{\"value\": \"n\", \"count\": 4}, {\"value\": \"blue\", \"count\": 2}]}");
            }
            ResultSet result = executeNet(query("id", null, binary(vector), 1) + " FACET BY note");
            assertThat(ids(result)).containsExactly("c1");
            assertThat(UTF8Type.instance.compose(result.getExecutionInfo().getIncomingPayload().get("facets")))
            .isEqualTo("{\"note\": [{\"value\": \"n\", \"count\": 8}, {\"value\": \"blue\", \"count\": 3}]}");

            String error = "FACET BY is not supported with a JSON sort by text score";
            assertInvalidMessageNet(error, select, "{\"sort\": {\"text\": \"leave\"}}");
            assertInvalidMessageNet(error, select, "{\"sort\": {\"$search\": {\"query\": \"leave\", \"path\": \"text\"}}}");
        });
    }

    @Test
    public void testOrderByOfTheStatement() throws Throwable
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 100; i++)
            insert("c" + i, i % 2, i, randomVector());
        float[] query = randomVector();
        List<String> nearest = nearest(chunk -> chunk.tenant == 1, query, 10);
        String filter = "{\"filter\": {\"tenant\": \"t1\"}}";
        String select = "SELECT id FROM %s WHERE expr(" + index + ", ?) ORDER BY embedding ANN OF ? LIMIT ";
        for (String columns : new String[]{ "id", "*", "id, embedding", "id AS id, similarity_cosine(embedding, ?) AS score" })
        {
            String statement = select.replace("SELECT id", "SELECT " + columns) + 10;
            UntypedResultSet result = columns.contains("?") ? execute(statement, cqlVector(query), filter, cqlVector(query)) : execute(statement, filter, cqlVector(query));
            assertThat(result.metadata().stream().map(column -> column.name.toString())).as(columns).doesNotContain("+score");
            assertThat(result.stream().map(row -> row.getString("id")).collect(Collectors.toList())).as(columns).isEqualTo(nearest);
        }

        assertInvalidMessage("The query has two orders", select + 5, "{\"sort\": {\"kind\": 1}}", cqlVector(query));
        assertInvalidMessage("The query has two orders", select + 5, "{\"sort\": {\"$vector\": " + binary(query) + "}}", cqlVector(query));
        assertInvalidMessage("Only a sort by $vector has candidates", select + 5, "{\"candidates\": 10}", cqlVector(query));
        assertInvalidMessage("Unsupported null value for column " + index, select + 5, null, cqlVector(query));
        assertInvalidMessage("Unsupported null value for column embedding", select + 5, filter, null);
        assertInvalidMessage("Unsupported unset value for column embedding", select + 5, filter, unset());
        assertInvalidMessage("near-zero vectors", select + 5, filter, cqlVector(new float[DIMENSION]));
        assertInvalidMessage("SAI based ORDER BY clause requires a LIMIT that is not greater than 1000. LIMIT was 1001", select + 1001, filter, cqlVector(query));
        assertInvalidMessage("SAI based ORDER BY clause requires a LIMIT that is not greater than 1000. LIMIT was NO LIMIT", select.replace(" LIMIT ", ""), filter, cqlVector(query));
        assertThat(execute(select + 5, " ".repeat(65_499) + "{}", cqlVector(query))).hasSize(5);
        assertInvalidMessage("The expression has 65502 bytes, more than 65501", select + 5, " ".repeat(65_500) + "{}", cqlVector(query));
        assertInvalidMessage("String didn't validate", "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5", ByteBuffer.wrap(new byte[]{ (byte) 0xff }));

        String options = select + "40 WITH ann_options = ";
        assertThat(execute(options + "{'rerank_k': 40}", filter, cqlVector(query))).hasSize(40);
        assertThat(execute(options + "{'rerank_k': ?}", filter, cqlVector(query), 40)).hasSize(40);
        assertThat(execute(options + "{'rerank_k': ?}", filter, cqlVector(query), unset())).hasSize(40);
        assertInvalidMessage("Invalid rerank_k value 39 greater than 0 and less than limit 40", options + "{'rerank_k': ?}", filter, cqlVector(query), 39);
        assertThat(execute(options + "{'rerank_k': ?}", filter, cqlVector(query), 0)).hasSize(40);
        assertInvalidMessage("Invalid rerank_k value 39 greater than 0 and less than limit 40", options + "{'rerank_k': 39}", filter, cqlVector(query));
        for (int candidates : new int[]{ -1, 0, 1001 })
            assertThat(execute(options + "{'rerank_k': " + candidates + '}', filter, cqlVector(query))).hasSize(40);
        assertThat(execute(options + "{'use_pruning': true}", filter, cqlVector(query))).hasSize(40);

        ReadCommand command = command(select, filter, query);
        assertThat(command.toCQLString(Redaction.NONE)).contains(" WHERE expr(" + index + ", " + UTF8Type.instance + ") ORDER BY embedding ANN OF [")
                                                       .contains("... LIMIT 5 ALLOW FILTERING", "ann_options = {'rerank_k': 7}");
        assertThat(command.toCQLString(Redaction.REDACT)).contains(" WHERE expr(" + index + ", " + UTF8Type.instance + ") ORDER BY embedding ANN OF ? LIMIT 5 ")
                                                         .contains("ann_options = {'rerank_k': 7}");

        createIndex("CREATE CUSTOM INDEX ON %s (note) USING 'StorageAttachedIndex'");
        assertInvalidMessage("can only have ORDER BY with ANN OF a vector", "SELECT id FROM %s WHERE expr(" + index + ", ?) ORDER BY note LIMIT 5", filter);
        assertInvalidMessage("Descending ANN ordering is not supported", select.replace("ANN OF ?", "ANN OF ? DESC") + 5, filter, cqlVector(query));
        for (String clause : new String[]{ "note = 'n'", "embedding = ?" })
        {
            String statement = select.replace(" ORDER BY", " AND " + clause + " ORDER BY") + "5 ALLOW FILTERING";
            Object[] values = clause.contains("?") ? new Object[]{ filter, cqlVector(query), cqlVector(query) } : new Object[]{ filter, cqlVector(query) };
            assertInvalidMessage(clause.contains("?") ? "embedding cannot be restricted by both BOUNDED_ANN" : "another restriction beside the expression", statement, values);
        }
        dropIndex("DROP INDEX %s." + vectorIndex);
        assertInvalidMessage("requires the column to be indexed", select + 5, filter, cqlVector(query));
    }

    /**
     * @return a vector whose similarity to the query differs from that of the next step by more than a float is rounded, and less than NVQ can tell
     */
    private float[] withNearlyTheSameScore(float[] query, int step)
    {
        float[] vector = randomVector();
        double product = 0;
        double ofQuery = 0;
        for (int i = 0; i < DIMENSION; i++)
        {
            product += (double) vector[i] * query[i];
            ofQuery += (double) query[i] * query[i];
        }
        double squares = 0;
        for (int i = 0; i < DIMENSION; i++)
        {
            vector[i] -= (float) (product / ofQuery * query[i]);
            squares += (double) vector[i] * vector[i];
        }
        double part = 1 + 0.00002 * step;
        for (int i = 0; i < DIMENSION; i++)
            vector[i] = (float) (vector[i] / Math.sqrt(squares) + part * query[i] / Math.sqrt(ofQuery));
        return vector;
    }

    /**
     * The scores of compacted rows are approximate then, so rows with nearly the same score can change places.
     */
    @Test
    public void testNarrowFilterWithNVQ()
    {
        SAIUtil.setEnableNVQ(true);
        try
        {
            for (int round = 0; round < 3; round++)
            {
                createTableWithIndexes("cosine");
                float[] query = randomVector();
                List<Integer> steps = IntStream.range(0, 3000).boxed().collect(Collectors.toList());
                Collections.shuffle(steps, random);
                for (int i = 0; i < 1500; i++)
                    insert("c" + i, i % 5, 1, withNearlyTheSameScore(query, steps.get(i)));
                flush();
                compact();
                StorageAttachedIndex vectors = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(vectorIndex);
                SSTableIndex sstable = vectors.getIndexContext().getView().getIndexes().iterator().next();
                assertThat(((V2VectorIndexSearcher) sstable.getSegments().get(0).getIndexSearcher()).graph.usesNVQ()).isTrue();
                for (int i = 0; i < 1500; i++)
                    insert("new" + i, i % 5, 1, withNearlyTheSameScore(query, steps.get(1500 + i)));

                for (int i = 0; i < 5; i++)
                {
                    int tenant = i;
                    for (int limit : new int[]{ 1, 5 })
                    {
                        List<String> found = search("{\"tenant\": \"t" + tenant + "\"}", query, limit);
                        List<String> expected = nearest(chunk -> chunk.tenant == tenant, query, limit);
                        assertThat(found).hasSize(limit).doesNotHaveDuplicates().allMatch(id -> model.get(id).tenant == tenant);
                        for (int j = 0; j < limit; j++)
                            assertThat(cosine(model.get(found.get(j)).vector, query)).isCloseTo(cosine(model.get(expected.get(j)).vector, query), within(0.002));
                    }
                }
            }
        }
        finally
        {
            SAIUtil.setEnableNVQ(false);
        }
    }

    /**
     * The vector index still gives the replaced vectors, before those that are the nearest now.
     */
    @Test
    public void testManyReplacedVectorsNearTheQuery()
    {
        for (int replaced : new int[]{ 20, 80, 400 })
        {
            createTableWithIndexes("cosine");
            float[] query = randomVector();
            float[] opposite = new float[DIMENSION];
            for (int i = 0; i < DIMENSION; i++)
                opposite[i] = -query[i];
            for (int i = 0; i < replaced; i++)
                insert("replaced" + i, 1, 1, near(query, 0.01, random));
            for (int i = 0; i < 30; i++)
                insert("near" + i, 1, 1, near(query, 0.3, random));
            for (int i = 0; i < 1000; i++)
                insert("other" + i, 2, 1, near(opposite, 0.1, random));
            flush();
            for (int i = 0; i < replaced; i++)
                updateVector("replaced" + i, near(opposite, 0.1, random));
            for (int i = 0; i < 2; i++)
            {
                for (String filter : new String[]{ "{\"tenant\": \"t1\"}", null })
                    assertThat(search(filter, query, 10)).as("%s replaced, filter %s", replaced, filter).isEqualTo(nearest(chunk -> true, query, 10));
                flush();
            }
        }
    }

    /**
     * All rows of an ANN query fit on one page even when they take several MiB.
     */
    @Test
    public void testPageOfSeveralAnswers()
    {
        createTableWithIndexes("cosine");
        String note = "n".repeat(60_000);
        float[] same = randomVector();
        for (int i = 0; i < 120; i++)
        {
            insert("c" + i, i % 2, i % 10, i % 6 == 1 ? same : randomVector());
            execute("UPDATE %s SET note = ? WHERE id = ?", note, "c" + i);
            if (i == 70)
                flush();
        }
        for (int i = 0; i < 30; i++)
            updateVector("c" + random.nextInt(120), randomVector());
        for (float[] query : List.of(same, randomVector(), randomVector()))
        {
            List<String> expected = nearest(chunk -> chunk.tenant == 1, query, 60);
            for (int limit : new int[]{ 5, 40, 60 })
            {
                List<String> found = search(query("id, note", "{\"tenant\": \"t1\"}", binary(query), limit));
                assertThat(found).hasSize(limit).doesNotHaveDuplicates().allMatch(id -> model.get(id).tenant == 1);
                for (int i = 0; i < limit; i++)
                    assertThat(cosine(model.get(found.get(i)).vector, query)).isEqualTo(cosine(model.get(expected.get(i)).vector, query));
            }
        }
    }

    private void createTableOfPartitions()
    {
        createTable("CREATE TABLE %s (tenant int, chunk decimal, doc text, embedding vector<float, " + DIMENSION + ">, PRIMARY KEY (tenant, chunk)) WITH CLUSTERING ORDER BY (chunk DESC)");
        disableCompaction();
        createJsonIndex("");
        vectorIndex = createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
        model.clear();
    }

    /**
     * Writes and deletes in three partitions, of which the search looks for one, two or all.
     */
    @Test
    public void testRowsOfPartitions()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTableOfPartitions();
            for (int step = 0; step < 1500; step++)
            {
                int tenant = random.nextInt(3);
                int chunk = random.nextInt(80);
                // the same row in other bytes
                BigDecimal decimal = BigDecimal.valueOf(chunk).setScale(random.nextInt(3));
                String id = tenant + "/" + chunk;
                Chunk ofModel = model.computeIfAbsent(id, i -> new Chunk());
                int kind = random.nextInt(4);
                if (kind < 2)
                {
                    ofModel.isDocument = true;
                    ofModel.kind = random.nextInt(20);
                    execute("UPDATE %s SET doc = ? WHERE tenant = ? AND chunk = ?", ofModel.document(), tenant, decimal);
                }
                if (kind > 0 && kind < 3)
                {
                    ofModel.vector = randomVector();
                    execute("UPDATE %s SET embedding = ? WHERE tenant = ? AND chunk = ?", cqlVector(ofModel.vector), tenant, decimal);
                }
                if (kind == 3 && step % 10 == 0)
                {
                    execute("DELETE FROM %s WHERE tenant = ? AND chunk >= ? AND chunk < ?", tenant, decimal, BigDecimal.valueOf(chunk + 5));
                    for (int i = chunk; i < chunk + 5; i++)
                        model.remove(tenant + "/" + i);
                }
                else if (kind == 3)
                {
                    execute("DELETE FROM %s WHERE tenant = ? AND chunk = ?", tenant, decimal);
                    model.remove(id);
                }
                if (step % 400 == 399)
                    flush();
                if (step == 1000)
                    compact();
                if (step % 50 != 49)
                    continue;

                Set<Integer> tenants = new TreeSet<>(Arrays.asList(random.nextInt(3), random.nextInt(3)));
                float[] query = randomVector();
                int limit = 1 + random.nextInt(30);
                int kinds = random.nextInt(21);
                Predicate<String> isWanted = row -> tenants.contains(Integer.parseInt(row.substring(0, row.indexOf('/'))));
                for (String filter : new String[]{ null, "{\"kind\": {\"$lt\": " + kinds + "}}" })
                {
                    List<String> expected = nearest(row -> filter == null || row.kind < kinds, query, model.size()).stream().filter(isWanted).limit(limit).collect(Collectors.toList());
                    assertThat(searchTenants(filter, query, limit, tenants)).as("step %d, tenants %s, %s", step, tenants, filter).isEqualTo(expected);
                    // without the partitions in the query
                    List<String> ofAll = nearest(row -> filter == null || row.kind < kinds, query, limit);
                    assertThat(searchTenants(filter, query, limit, Set.of())).as("step %d, %s", step, filter).isEqualTo(ofAll);
                }
            }
        }
    }

    /**
     * Each row counts once, even when it has several versions.
     */
    @Test
    public void testNearestOfFewRowsInPartitions()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTableOfPartitions();
            int partitions = 10;
            for (int version = 0; version < 3; version++)
            {
                for (int i = 0; i < 1000; i++)
                {
                    Chunk chunk = new Chunk();
                    chunk.isDocument = true;
                    chunk.kind = i % 4;
                    // many have the same vector, and some have none
                    chunk.vector = i % 7 == 0 ? null : i % 3 == 0 ? new float[]{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, version } : randomVector();
                    model.put(i % partitions + "/" + i / partitions, chunk);
                    execute("INSERT INTO %s (tenant, chunk, doc, embedding) VALUES (?, ?, ?, ?)", i % partitions, BigDecimal.valueOf(i / partitions), chunk.document(),
                            chunk.vector == null ? null : cqlVector(chunk.vector));
                }
                flush();
            }
            float[] query = randomVector();
            for (int limit : new int[]{ 1, 10, 1000 })
            {
                List<String> expected = nearest(chunk -> true, query, limit);
                List<String> found = searchTenants(null, query, limit, IntStream.range(0, partitions + 1).boxed().collect(Collectors.toList()));
                assertThat(found).as("%d", limit).hasSameSizeAs(expected).doesNotHaveDuplicates();
                for (int i = 0; i < found.size(); i++)
                    assertThat(cosine(model.get(found.get(i)).vector, query)).as("%d of %d", i, limit).isCloseTo(cosine(model.get(expected.get(i)).vector, query), within(1e-6));
            }

            execute("INSERT INTO %s (tenant, chunk, doc) VALUES (4, 5000, '{\"kind\": 1}')");
            List<Integer> all = IntStream.rangeClosed(0, partitions).boxed().collect(Collectors.toList());
            for (int limit : new int[]{ 10, 200 })
                assertThat(searchTenants(null, query, limit, all)).hasSize(limit).doesNotContain("4/5000");
            assertThat(searchTenants("{\"kind\": {\"$lt\": 3}}", query, 10, all)).hasSize(10).allMatch(id -> model.get(id).kind < 3);
            assertThat(searchTenants(null, query, 10, List.of(4))).hasSize(10).allMatch(id -> id.startsWith("4/"));
        }
    }

    /**
     * The rows with a document are far apart in their partition, or beside each other.
     */
    @Test
    public void testFewDocumentsAmongManyRows()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTableOfPartitions();
            for (int i = 0; i < 6000; i++)
            {
                Chunk chunk = new Chunk();
                chunk.vector = randomVector();
                int tenant = i % 2;
                execute("INSERT INTO %s (tenant, chunk, embedding) VALUES (?, ?, ?)", tenant, BigDecimal.valueOf(i), cqlVector(chunk.vector));
                if (tenant == 0 ? i % 50 == 0 : i > 2000 && i < 2200)
                {
                    chunk.isDocument = true;
                    execute("UPDATE %s SET doc = ? WHERE tenant = ? AND chunk = ?", chunk.document(), tenant, BigDecimal.valueOf(i));
                }
                model.put(tenant + "/" + i, chunk);
                if (i == 3000)
                    flush();
            }
            for (int state = 0; state < 2; state++)
            {
                for (Set<Integer> tenants : List.of(Set.of(0), Set.of(1), Set.of(0, 1)))
                {
                    float[] query = randomVector();
                    List<String> expected = nearest(chunk -> true, query, model.size()).stream().filter(row -> tenants.contains(row.charAt(0) - '0')).limit(50).collect(Collectors.toList());
                    assertThat(searchTenants(null, query, 50, tenants)).as("%s", tenants).isEqualTo(expected);
                }
                flush();
            }
        }
    }

    /**
     * Each partition has one row. The nearest rows are in partitions that the filter refuses.
     */
    @Test
    public void testNamedRowsWithAFilter()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTableWithIndexes("cosine");
            float[] query = randomVector();
            for (int i = 0; i < 900; i++)
            {
                insert("c" + i, 1, i < 20 ? 1 : 2, i < 20 ? randomVector() : near(query, 0.1, random));
                if (i % 400 == 399)
                    flush();
            }
            List<String> names = IntStream.range(0, 800).mapToObj(i -> "c" + i).collect(Collectors.toList());
            String partitions = " WHERE id IN ('" + String.join("', '", names) + "', 'none') AND ";
            for (String filter : new String[]{ null, "{\"kind\": 1}" })
            {
                List<String> expected = nearest(chunk -> filter == null || chunk.kind == 1, query, 900).stream().filter(names::contains).limit(10).collect(Collectors.toList());
                long before = getCurrentColumnFamilyStore().metric.readLatency.tableOrKeyspaceMetric().latency.getCount();
                assertThat(search(query("id", filter, binary(query), 10).replaceFirst(" WHERE ", partitions))).as("%s", filter).isEqualTo(expected);
                long reads = getCurrentColumnFamilyStore().metric.readLatency.tableOrKeyspaceMetric().latency.getCount() - before;
                assertThat(reads).isEqualTo(2L * (names.size() + 1));
            }
        }
    }

    private List<String> searchTenants(String filter, float[] query, int limit, Collection<Integer> tenants)
    {
        String partitions = tenants.isEmpty() ? " WHERE " : " WHERE tenant IN (" + tenants.stream().map(String::valueOf).collect(Collectors.joining(", ")) + ") AND ";
        String statement = query("tenant, chunk", filter, binary(query), limit).replaceFirst(" WHERE ", partitions);
        List<String> found = rowsOfTenants(executeNet(statement));
        assertThat(rowsOfTenants(executeNet(withOrderBy(statement, "embedding")))).isEqualTo(found);
        return found;
    }

    private static List<String> rowsOfTenants(ResultSet result)
    {
        List<String> rows = new ArrayList<>();
        for (com.datastax.driver.core.Row row : result)
            rows.add(row.getInt(0) + "/" + row.getDecimal(1).toBigIntegerExact());
        return rows;
    }

    /**
     * The query names partitions with many rows, few rows or none.
     */
    @Test
    public void testNearestInManyRowsOfPartitions()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true))
        {
            createTableOfPartitions();
            int[] rows = { 2000, 1500, 1200, 30, 1, 2000 };
            for (int part = 0; part < 3; part++)
            {
                for (int tenant = 0; tenant < rows.length; tenant++)
                {
                    for (int i = part; i < rows[tenant]; i += 3)
                    {
                        Chunk chunk = new Chunk();
                        chunk.isDocument = true;
                        chunk.kind = i % 20;
                        chunk.vector = randomVector();
                        model.put(tenant + "/" + i, chunk);
                        execute("INSERT INTO %s (tenant, chunk, doc, embedding) VALUES (?, ?, ?, ?)", tenant, BigDecimal.valueOf(i), chunk.document(), cqlVector(chunk.vector));
                    }
                }
                if (part < 2)
                    flush();
            }
            // the text and the vector of a row are in other sstables then
            for (int i = 0; i < 1500; i += 10)
            {
                Chunk chunk = model.get("1/" + i);
                chunk.kind = 21;
                execute("UPDATE %s SET doc = ? WHERE tenant = 1 AND chunk = ?", chunk.document(), BigDecimal.valueOf(i));
                chunk = model.get("0/" + i);
                chunk.vector = randomVector();
                execute("UPDATE %s SET embedding = ? WHERE tenant = 0 AND chunk = ?", cqlVector(chunk.vector), BigDecimal.valueOf(i));
            }

            for (int state = 0; state < 2; state++)
            {
                for (Set<Integer> tenants : List.of(Set.of(1), Set.of(0, 1, 2, 3, 4), Set.of(3, 4), Set.of(2, 4, 77)))
                {
                    for (String filter : new String[]{ null, "{\"kind\": {\"$gte\": 5}}" })
                    {
                        Set<String> wanted = model.keySet().stream().filter(row -> tenants.contains(Integer.parseInt(row.substring(0, row.indexOf('/'))))).collect(Collectors.toSet());
                        int found = 0;
                        int expected = 0;
                        for (int i = 0; i < 20; i++)
                        {
                            float[] query = randomVector();
                            List<String> nearest = nearest(chunk -> filter == null || chunk.kind >= 5, query, model.size()).stream().filter(wanted::contains).limit(10).collect(Collectors.toList());
                            List<String> ids = searchTenants(filter, query, 10, tenants);
                            assertThat(ids).as("%s, %s", tenants, filter).hasSameSizeAs(nearest).doesNotHaveDuplicates().isSubsetOf(wanted);
                            assertThat(ids).allMatch(id -> filter == null || model.get(id).kind >= 5);
                            assertThat(ids.stream().map(id -> cosine(model.get(id).vector, query))).isSortedAccordingTo(Comparator.reverseOrder());
                            expected += nearest.size();
                            nearest.retainAll(ids);
                            found += nearest.size();
                        }
                        assertThat((double) found / expected).as("%s, %s", tenants, filter).isGreaterThanOrEqualTo(0.95);
                    }
                }
                flush();
                compact();
            }

            // Each partition uses the full rerank_k.
            float[] query = randomVector();
            long whole = 0;
            for (int tenant : new int[]{ 0, 1, 2 })
                whole += comparedVectors(query, Set.of(tenant));
            assertThat(comparedVectors(query, Set.of(0, 1, 2))).isPositive().isEqualTo(whole);
        }
    }

    /**
     * @return how many vectors the index looked at
     */
    private long comparedVectors(float[] query, Set<Integer> tenants)
    {
        String partitions = " WHERE tenant IN (" + tenants.stream().map(String::valueOf).collect(Collectors.joining(", ")) + ") AND ";
        return comparedVectors(withCandidates(query("tenant, chunk", null, binary(query), 10).replaceFirst(" WHERE ", partitions), 30), 10);
    }

    private long comparedVectors(String statement, int limit)
    {
        ColumnQueryMetrics.VectorIndexMetrics metrics = vectorMetrics();
        long before = comparisons(metrics);
        assertThat(executeNet(statement).all()).hasSize(limit);
        return comparisons(metrics) - before;
    }

    private static long comparisons(ColumnQueryMetrics.VectorIndexMetrics metrics)
    {
        return metrics.annNodesVisited.getCount() + metrics.bruteForceNodesVisited.getCount() + metrics.bruteForceNodesReranked.getCount();
    }

    @Test
    public void testStepsForWords()
    {
        for (int i = 0; i < 2; i++)
        {
            createTableWithIndexes("cosine", TEXT_AND_PATTERNS);
            String words = " word".repeat(i == 0 ? 1 : 2000);
            for (int j = 0; j < 20; j++)
                execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", "c" + j, "{\"text\": \"leave" + words + "\"}", cqlVector(randomVector()));
            // Only the filter in the index spends steps, whatever the length of the matching texts.
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 10_000))
            {
                assertThat(search("{\"text\": {\"$match\": \"leave\"}}", randomVector(), 10)).hasSize(10);
            }
        }
    }

    /** The nearest vectors are all outside the named keys. */
    @Test
    public void testStepsForNamedKeys()
    {
        createTableWithIndexes("cosine");
        float[] query = randomVector();
        float[] opposite = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++)
            opposite[i] = -query[i];
        for (int i = 0; i < 1000; i++)
            insert("c" + i, i % 2, i, near(i % 200 == 7 ? opposite : query, 0.1, random));
        for (int state = 0; state < 2; state++)
        {
            for (String more : new String[]{ "", ", \"tenant\": \"t1\"" })
            {
                try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100 * SearchSteps.ROW_READ))
                {
                    assertThat(search("{\"_id\": {\"$in\": [\"c7\", \"c207\", \"c407\", \"c607\", \"c807\"]}" + more + '}', query, 5))
                        .as(more).containsExactlyInAnyOrder("c7", "c207", "c407", "c607", "c807");
                }
            }
            flush();
        }
    }

    /**
     * The number of candidates controls the work of the vector index.
     */
    @Test
    public void testCandidates()
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 9000; i++)
        {
            insert("c" + i, i % 3, i % 100, randomVector());
            if (i % 2500 == 2499)
                flush();
        }
        List<float[]> queries = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            queries.add(randomVector());
        for (String filter : new String[]{ null, "{\"kind\": {\"$lt\": 60}}" })
        {
            Predicate<Chunk> matches = chunk -> filter == null || chunk.kind < 60;
            long few = 0;
            long usual = 0;
            long many = 0;
            int found = 0;
            for (float[] query : queries)
            {
                String statement = query("id, doc, embedding", filter, binary(query), 10);
                few += comparedVectors(withCandidates(statement, 10), 10);
                usual += comparedVectors(statement, 10);
                many += comparedVectors(withCandidates(statement, 1000), 10);

                List<String> ids = search(withCandidates(statement, 10));
                assertThat(ids).hasSize(10).doesNotHaveDuplicates().allMatch(id -> matches.test(model.get(id)));
                ids = search(withCandidates(statement, 1000));
                assertThat(ids).hasSize(10).doesNotHaveDuplicates().allMatch(id -> matches.test(model.get(id)));
                ids.retainAll(nearest(matches, query, 10));
                found += ids.size();
            }
            assertThat(few).as("%s", filter).isPositive().isLessThan(usual);
            assertThat(usual).as("%s", filter).isLessThan(many);
            assertThat(found).as("%s", filter).isGreaterThanOrEqualTo(198);
        }
        // all rows that match are compared
        for (float[] query : queries)
            assertThat(search(withCandidates(query("id", "{\"kind\": 7}", binary(query), 20), 20))).isEqualTo(nearest(chunk -> chunk.kind == 7, query, 20));
    }

    /**
     * There is one page, so all rows of the LIMIT are wanted at once.
     */
    @Test
    public void testCandidatesForTheLimit() throws Throwable
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 100; i++)
            insert("c" + i, 1, i, randomVector());
        float[] query = randomVector();
        String statement = query("id", null, binary(query), 40);
        assertInvalidMessage("The query has a LIMIT of 40 and needs at least as many candidates, not 39", withCandidates(statement, 39));
        assertThatThrownBy(() -> executeNetWithPaging(withCandidates(statement, 39), 5)).hasMessageContaining("needs at least as many candidates");
        assertInvalidMessage("Not an integer from 1 to 1000", withCandidates(statement, 1001));

        ResultSet result = executeNetWithPaging(withCandidates(statement, 40), 5);
        assertThat(result.getAvailableWithoutFetching()).isEqualTo(40);
        assertThat(ids(result)).isEqualTo(nearest(chunk -> true, query, 40));
    }

    /**
     * The step limit stops a filter and releases its view. It does not stop the vector search.
     */
    @Test
    public void testSearchStepLimit()
    {
        createTableWithIndexes("cosine");
        for (int i = 0; i < 8000; i++)
            insert("c" + i, i % 4, i % 100, randomVector());
        for (int i = 0; i < 2; i++)
        {
            float[] query = randomVector();
            String filter = "{\"tenant\": {\"$ne\": \"t1\"}}";
            List<String> expected = search(filter, query, 100);
            assertThat(expected).hasSize(100);
            int references = references();
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1))
            {
                assertThat(search(null, query, 100)).hasSize(100);
                assertThatThrownBy(() -> search(filter, query, 100)).hasMessageContaining("The search on index " + index + " is too expensive.");
            }
            assertThat(references()).isEqualTo(references);
            assertThat(search(filter, query, 100)).isEqualTo(expected);
            flush();
        }
    }

    private ColumnQueryMetrics.VectorIndexMetrics vectorMetrics()
    {
        StorageAttachedIndex vectors = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(vectorIndex);
        return (ColumnQueryMetrics.VectorIndexMetrics) vectors.getIndexContext().getColumnQueryMetrics();
    }

    private int references()
    {
        int references = 0;
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            references += sstable.selfRef().globalCount();
        return references;
    }

    /**
     * The scores of large distances are close to 0, and close to each other.
     */
    @Test
    public void testComparisonsForLargeDistances()
    {
        long[] comparisons = new long[2];
        for (int i = 0; i < 2; i++)
        {
            Random random = new Random(3);
            createTableWithIndexes("euclidean");
            for (int j = 0; j < 3000; j++)
                insert("c" + j, 1, 1, scaled(near(new float[DIMENSION], 1, random), i == 0 ? 1 : 1000));
            flush();
            float[] query = scaled(near(new float[DIMENSION], 1, random), i == 0 ? 1 : 1000);
            comparisons[i] = comparedVectors(query("id", null, binary(query), 50), 50);
        }
        assertThat((double) comparisons[1] / comparisons[0]).isBetween(0.8, 1.25);
    }

    private static float[] scaled(float[] vector, float factor)
    {
        float[] scaled = vector.clone();
        for (int i = 0; i < scaled.length; i++)
            scaled[i] *= factor;
        return scaled;
    }

    @Test
    public void testRandomWrites()
    {
        for (int round = 0; round < 8; round++)
        {
            createTableWithIndexes("cosine");
            for (int step = 0; step < 600; step++)
            {
                String id = "c" + random.nextInt(120);
                int kind = random.nextInt(20);
                switch (random.nextInt(10))
                {
                    case 0:
                    case 1:
                    case 2:
                        insert(id, random.nextInt(3), kind, randomVector());
                        break;
                    case 3:
                    case 4:
                        updateDocument(id, random.nextInt(3), kind);
                        break;
                    case 5:
                    case 6:
                        updateVector(id, randomVector());
                        break;
                    case 7:
                        execute("DELETE FROM %s WHERE id = ?", id);
                        model.remove(id);
                        break;
                    case 8:
                        execute("DELETE doc FROM %s WHERE id = ?", id);
                        if (model.containsKey(id))
                            model.get(id).isDocument = false;
                        break;
                    default:
                        execute("DELETE embedding FROM %s WHERE id = ?", id);
                        if (model.containsKey(id))
                            model.get(id).vector = null;
                }
                if (random.nextInt(60) == 0)
                    flush();
                if (random.nextInt(200) == 0)
                    compact();
                if (step % 20 != 0)
                    continue;

                int tenant = random.nextInt(3);
                float[] query = randomVector();
                int limit = 1 + random.nextInt(60);
                assertThat(search("{\"tenant\": \"t" + tenant + "\", \"kind\": {\"$lt\": " + kind + "}}", query, limit))
                    .isEqualTo(nearest(chunk -> chunk.tenant == tenant && chunk.kind < kind, query, limit));
                assertThat(search(null, query, limit)).isEqualTo(nearest(chunk -> true, query, limit));
            }
        }
    }
}
