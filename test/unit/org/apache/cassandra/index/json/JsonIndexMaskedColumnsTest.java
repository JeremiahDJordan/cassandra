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

package org.apache.cassandra.index.json;

import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The permissions that a query with the expression of an index needs on a table with masked columns.
 */
public class JsonIndexMaskedColumnsTest extends JsonCQLTester
{
    private static final String USER = "json_masked_user";
    private static final String PASSWORD = "json_masked_password";
    private static final String MASK = "****";
    private static final String DOC = "{\"n\": 1, \"title\": \"red\"}";
    private static final String[] WITHOUT_ID = { "{\"filter\": {\"n\": 1}}", "{\"sort\": {\"n\": 1}}", "{\"query\": {\"match\": {\"title\": \"red\"}}}", "{}",
                                                  "{\"query\": {\"bool\": {\"should\": [{\"term\": {\"n\": 1}}, {\"geo_distance\": {\"distance\": \"3m\", \"a\": [2, 1]}}]}}}" };
    private static final String[] WITH_ID = { "{\"filter\": {\"_id\": \"k\"}}", "{\"filter\": {\"$or\": [{\"n\": 5}, {\"_id\": {\"$gte\": \"a\"}}]}, \"sort\": {\"n\": 1}}",
                                               "{\"query\": {\"ids\": {\"values\": [\"k\"]}}}",
                                               "{\"query\": {\"bool\": {\"must\": {\"match\": {\"title\": \"red\"}}, \"must_not\": {\"ids\": {\"values\": [\"b\"]}}}}}" };

    private String index;

    @BeforeClass
    public static void enableMasking()
    {
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void createRow() throws Throwable
    {
        useSuperUser();
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        executeNet("INSERT INTO %s (id, doc) VALUES ('k', '" + DOC + "')");
        executeNet(format("CREATE USER IF NOT EXISTS %s WITH PASSWORD '%s'", USER, PASSWORD));
        executeNet(format("GRANT SELECT ON ALL KEYSPACES TO %s", USER));
    }

    @After
    public void dropUser() throws Throwable
    {
        useSuperUser();
        executeNet("DROP USER IF EXISTS " + USER);
    }

    private static String quoted(String expression)
    {
        return '\'' + expression + '\'';
    }

    private String select(String value)
    {
        return "SELECT id, doc FROM %s WHERE expr(" + index + ", " + value + ") LIMIT 10";
    }

    private void assertAllowed(String id, String doc, String... expressions) throws Throwable
    {
        useUser(USER, PASSWORD);
        for (String expression : expressions)
        {
            assertRowsNet(executeNet(select(quoted(expression))), row(id, doc));
            assertRowsNet(executeNet(select("?"), expression), row(id, doc));
        }
        useSuperUser();
    }

    private void assertRefused(String column, String... expressions) throws Throwable
    {
        useUser(USER, PASSWORD);
        String message = format("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, cannot query masked columns [%s]", USER, KEYSPACE, currentTable(), column);
        for (String expression : expressions)
        {
            assertInvalidMessageNet(message, select(quoted(expression)));
            assertInvalidMessageNet(message, select("?"), expression);
        }
        assertRowsNet(executeNet("SELECT id FROM %s"), row(column.equals("id") ? MASK : "k"));
        useSuperUser();
    }

    @Test
    public void testMaskedDocument() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER doc MASKED WITH DEFAULT");
        assertRefused("doc", WITHOUT_ID);
        assertRefused("doc", WITH_ID);
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        assertAllowed("k", MASK, WITHOUT_ID);
        assertAllowed("k", MASK, WITH_ID);
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        assertAllowed("k", DOC, WITHOUT_ID);
        assertAllowed("k", DOC, WITH_ID);
    }

    /**
     * A number of rows needs the same permission as the rows.
     */
    @Test
    public void testCounts() throws Throwable
    {
        String count = "SELECT count(*) FROM %s WHERE expr(" + index + ", ?)";
        String rows = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5";
        String search = "{\"query\": {\"match\": {\"title\": \"red\"}}";
        String total = search + ", \"track_total_hits\": true}";
        alterTable("ALTER TABLE %s ALTER doc MASKED WITH DEFAULT");
        assertRefused("doc", total);
        useUser(USER, PASSWORD);
        for (String expression : new String[]{ WITHOUT_ID[0], search + '}', "{}" })
            assertInvalidMessageNet("cannot query masked columns [doc]", count, expression);
        useSuperUser();
        for (String permission : new String[]{ "SELECT_MASKED", "UNMASK" })
        {
            executeNet(format("GRANT %s ON ALL KEYSPACES TO %s", permission, USER));
            useUser(USER, PASSWORD);
            for (String expression : new String[]{ WITHOUT_ID[0], search + '}', "{}" })
                assertRowsNet(executeNet(count, expression), row(1L));
            ResultSet result = executeNet(rows, total);
            assertThat(result.getExecutionInfo().getIncomingPayload().get(SelectStatement.TOTAL_HITS_PAYLOAD_KEY)).isEqualTo(ByteBufferUtil.bytes(1L));
            assertRowsNet(result, row("k"));
            useSuperUser();
        }
    }

    @Test
    public void testMaskedPartitionKey() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER id MASKED WITH DEFAULT");
        assertAllowed(MASK, DOC, WITHOUT_ID);
        assertRefused("id", WITH_ID);
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        assertAllowed(MASK, DOC, WITHOUT_ID);
        assertAllowed(MASK, DOC, WITH_ID);
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        assertAllowed("k", DOC, WITH_ID);
    }

    @Test
    public void testMaskedColumnThatNothingRestricts() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD note text MASKED WITH DEFAULT");
        executeNet("UPDATE %s SET note = 'x' WHERE id = 'k'");
        assertAllowed("k", DOC, WITHOUT_ID);
        assertAllowed("k", DOC, WITH_ID);
        useUser(USER, PASSWORD);
        assertRowsNet(executeNet("SELECT note FROM %s WHERE expr(" + index + ", '{}')"), row(MASK));
        useSuperUser();
    }

    @Test
    public void testMaskedVector() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD embedding vector<float, 2> MASKED WITH DEFAULT");
        String query = "SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"$vector\": [1, 2]}}') LIMIT 5";
        String refused = "cannot query masked columns [embedding]";
        assertRefusedToUser(refused, query);
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        executeNet("UPDATE %s SET embedding = [1, 2] WHERE id = 'k'");
        assertRefusedToUser(refused, query);
        String ofStatement = "SELECT id FROM %s WHERE expr(" + index + ", '{}') ORDER BY embedding ANN OF [1, 2] LIMIT 5";
        assertRefusedToUser(refused, ofStatement);
        assertRefusedToUser(refused, "SELECT id FROM %s WHERE expr(" + index + ", '{\"query\":{\"knn\":{\"embedding\":{\"vector\":[1,2],\"k\":5}}}}') LIMIT 5");
        assertAllowed("k", DOC, WITHOUT_ID);
        assertAllowed("k", DOC, WITH_ID);

        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        useUser(USER, PASSWORD);
        assertRowsNet(executeNet(query), row("k"));
        assertRowsNet(executeNet(ofStatement), row("k"));
        useSuperUser();
    }

    /**
     * The scores of some chosen words or vectors give the values, so SELECT_MASKED isn't enough.
     */
    @Test
    public void testScoreOfMaskedColumns() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD embedding vector<float, 2>");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        executeNet("UPDATE %s SET embedding = [1, 2] WHERE id = 'k'");
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        String from = " FROM %s WHERE expr(" + index + ", ?)";
        String query = "SELECT score()" + from + " LIMIT 5";
        String ofStatement = "SELECT score()" + from + " ORDER BY embedding ANN OF [1, 2] LIMIT 5";
        String byWords = "{\"query\": {\"match\": {\"title\": \"red\"}}}";
        String byVector = "{\"sort\": {\"$vector\": [1, 2]}}";
        String ofDocument = "cannot select the score of masked column doc";
        String ofEmbedding = "cannot select the score of masked column embedding";

        alterTable("ALTER TABLE %s ALTER embedding MASKED WITH DEFAULT");
        useUser(USER, PASSWORD);
        assertInvalidMessageNet(ofEmbedding, query, byVector);
        assertInvalidMessageNet(ofEmbedding, query.replace("?", quoted(byVector)));
        assertInvalidMessageNet(ofEmbedding, ofStatement, "{}");
        assertThat(executeNet(query, byWords).one().getFloat(0)).isPositive();

        useSuperUser();
        alterTable("ALTER TABLE %s ALTER doc MASKED WITH DEFAULT");
        useUser(USER, PASSWORD);
        assertInvalidMessageNet(ofDocument, query, byWords);
        assertInvalidMessageNet(ofDocument, query.replace("?", quoted(byWords)));
        assertRowsNet(executeNet("SELECT id" + from + " LIMIT 5", byWords), row("k"));

        useSuperUser();
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        useUser(USER, PASSWORD);
        assertThat(executeNet(query, byWords).one().getFloat(0)).isPositive();
        assertRowsNet(executeNet(query, byVector), row(1f));
        assertRowsNet(executeNet(ofStatement, "{}"), row(1f));
        useSuperUser();
    }

    /**
     * The index can name one of several columns.
     */
    @Test
    public void testMaskedVectorOfTheOption() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD embedding vector<float, 2> MASKED WITH DEFAULT");
        alterTable("ALTER TABLE %s ADD other vector<float, 2>");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s (other) USING 'StorageAttachedIndex'");
        executeNet("UPDATE %s SET embedding = [1, 2], other = [1, 2] WHERE id = 'k'");
        for (String column : new String[]{ "embedding", "other" })
        {
            dropIndex("DROP INDEX %s." + index);
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title', 'vector_column': '" + column + "'}");
            String query = "SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"$vector\": [1, 2]}}') LIMIT 5";
            String ofStatement = "SELECT id FROM %s WHERE expr(" + index + ", '{}') ORDER BY embedding ANN OF [1, 2] LIMIT 5";
            assertRefusedToUser("cannot query masked columns [embedding]", ofStatement);
            if (column.equals("embedding"))
            {
                assertRefusedToUser("cannot query masked columns [embedding]", query);
                continue;
            }
            useUser(USER, PASSWORD);
            assertRowsNet(executeNet(query), row("k"));
            assertRowsNet(executeNet(ofStatement.replace("embedding", "other")), row("k"));
            useSuperUser();
        }
    }

    @Test
    public void testFunctionInTheOrder() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD embedding vector<float, 2>");
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        String function = createFunction(KEYSPACE, "", "CREATE FUNCTION %s () CALLED ON NULL INPUT RETURNS vector<float, 2> LANGUAGE java AS 'return null;'");
        assertRefusedToUser("has no EXECUTE permission", "SELECT id FROM %s WHERE expr(" + index + ", '{}') ORDER BY embedding ANN OF " + function + "() LIMIT 5");
    }

    private void assertRefusedToUser(String message, String query) throws Throwable
    {
        useUser(USER, PASSWORD);
        assertInvalidMessageNet(message, query);
        useSuperUser();
    }

    /**
     * The index of the first expression is used for the query, and the second one is only checked on the rows.
     */
    @Test
    public void testMaskedPartitionKeyInADisjunction() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD note text");
        alterTable("ALTER TABLE %s ALTER id MASKED WITH DEFAULT");
        String other = createIndex("CREATE CUSTOM INDEX ON %s (note) USING '" + StubIndex.class.getName() + '\'');
        useUser(USER, PASSWORD);
        for (String expression : WITH_ID)
            assertInvalidMessageNet("cannot query masked columns [id]",
                                    "SELECT id FROM %s WHERE (expr(" + other + ", 'x') AND note = 'a') OR (expr(" + index + ", " + quoted(expression) + ") AND note = 'b') ALLOW FILTERING");
        useSuperUser();
    }

    /**
     * The paging state of a sorted query has the values that the rows are sorted by, and the key.
     */
    @Test
    public void testPagesOfSortedQueries() throws Throwable
    {
        alterTable("ALTER TABLE %s ADD note text");
        for (int i = 0; i < 29; i++)
            executeNet("INSERT INTO %s (id, doc, note) VALUES (?, ?, 'x')", "k" + i, "{\"n\": " + i + ", \"title\": \"red\"}");
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        String[] sorts = { "{\"sort\": {\"n\": 1}}", "{\"filter\": {\"title\": \"red\"}, \"sort\": {\"n\": -1, \"title\": 1}}", "{\"query\": {\"match\": {\"title\": \"red\"}}}" };
        assertPages("note", null, sorts);
        assertPages("doc", "Sorted paging on a masked column requires UNMASK", sorts);
        assertPages("id", "Sorted paging with a masked primary key requires UNMASK", sorts);
        assertPages("id", "Sorted paging on a masked column requires UNMASK", "ORDER BY doc.n, id");
    }

    /**
     * @param refusal for a user without UNMASK, {@code null} if there is none
     */
    private void assertPages(String masked, String refusal, String... expressions) throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER " + masked + " MASKED WITH DEFAULT");
        for (String expression : expressions)
        {
            String query = "SELECT id FROM %s " + (expression.startsWith("ORDER BY") ? expression : "WHERE expr(" + index + ", '" + expression + "')") + " LIMIT ";
            ResultSet pages = executeNetWithPaging(query + 30, 7);
            assertThat(pages.getAvailableWithoutFetching()).isEqualTo(7);
            PagingState state = pages.getExecutionInfo().getPagingState();
            byte[] place = pages.getExecutionInfo().getPagingStateUnsafe();
            assertThat(pages.all()).hasSize(30);

            useUser(USER, PASSWORD);
            ResultSet page = executeNetWithPaging(query + 20, 7);
            assertThat(page.getAvailableWithoutFetching()).isEqualTo(refusal == null ? 7 : 20);
            assertThat(page.getExecutionInfo().getPagingState() == null).isEqualTo(refusal != null);
            assertThat(page.all()).hasSize(20);
            assertThat(executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", '{}')", 7).getAvailableWithoutFetching()).isEqualTo(7);
            // the rows after an offset are in one page for everybody
            assertThat(executeNetWithPaging(query + "10 OFFSET 15", 7).getAvailableWithoutFetching()).isEqualTo(10);
            if (refusal != null)
            {
                assertThatThrownBy(() -> sessionNet().execute(new SimpleStatement(formatQuery(query + 30)).setFetchSize(7).setPagingState(state))).hasMessageContaining(refusal);
                String before = query.contains("ORDER BY") ? "ORDER BY" : "LIMIT";
                String grouped = query.replace("id FROM", "DISTINCT id FROM").replace(before, "GROUP BY id " + before) + 30;
                assertThatThrownBy(() -> sessionNet().execute(new SimpleStatement(formatQuery(grouped)).setFetchSize(7).setPagingStateUnsafe(place))).hasMessageContaining(refusal);
                if (!expression.contains("\"match\""))
                {
                    assertThatThrownBy(() -> executeNetWithPaging(query + 1001, 7)).hasMessageContaining(refusal);
                    assertThat(executeNetWithPaging(query + "10 OFFSET 1000", 7).all()).isEmpty();
                }
            }
            useSuperUser();
        }
        alterTable("ALTER TABLE %s ALTER " + masked + " DROP MASKED");
    }

    /**
     * A search in rows restricts the columns that it names.
     */
    @Test
    public void testColumnsOfRows() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true))
        {
            createTable("CREATE TABLE %s (tenant text, id int, votes int, title text, notes text, PRIMARY KEY ((tenant, id)))");
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, notes'}");
            executeNet("INSERT INTO %s (tenant, id, votes, title, notes) VALUES ('a', 1, 5, 'red', 'fox')");
            assertRestricted("{\"filter\": {\"votes\": 5}}", "votes");
            assertRestricted("{\"filter\": {\"$not\": {\"votes\": {\"$gt\": 7}}}}", "votes");
            assertRestricted("{\"sort\": {\"title\": 1, \"votes\": 1}}", "title", "votes");
            assertRestricted("{\"query\": {\"prefix\": {\"title.keyword\": \"r\"}}}", "title");
            assertRestricted("{\"query\": {\"bool\": {\"filter\": {\"multi_match\": {\"query\": \"red\", \"fields\": [\"notes\", \"title\"]}}}}}", "title", "notes");
            assertRestricted("{\"query\": {\"bool\": {\"filter\": {\"match_phrase\": {\"title\": \"red\"}}}}}", "title");
            assertRestricted("{\"query\": {\"multi_match\": {\"query\": \"red\", \"fields\": [\"notes\", \"title\"]}}}", "title", "notes");
            assertRestricted("{\"filter\": {\"votes\": 5, \"tenant\": {\"$ne\": \"b\"}}}", "tenant", "votes");
            assertRestricted("{\"sort\": {\"tenant\": 1, \"votes\": 1}}", "tenant", "votes");
            assertRestricted("{\"filter\": {\"id\": {\"$gte\": 1}}}", "id");
            assertRestricted("{\"sort\": {\"votes\": 1, \"id\": 1}}", "id", "votes");

            // the only column of the key, whose conditions can name rows
            createTable("CREATE TABLE %s (id int PRIMARY KEY, votes int, title text, notes text)");
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, notes'}");
            executeNet("INSERT INTO %s (id, votes, title, notes) VALUES (1, 5, 'red', 'fox')");
            for (String expression : new String[]{ "{\"filter\": {\"id\": 1}}", "{\"filter\": {\"id\": {\"$ne\": 2}}}", "{\"filter\": {\"id\": {\"$lt\": 2}}}", "{\"sort\": {\"id\": 1}}" })
                assertRestricted(expression, "id");
        }
    }

    /**
     * @param expression that finds the only row
     * @param named the columns that need a permission if they are masked
     */
    private void assertRestricted(String expression, String... named) throws Throwable
    {
        String select = "SELECT votes FROM %s WHERE expr(" + index + ", ?) LIMIT 5";
        for (ColumnMetadata column : currentTableMetadata().columns())
        {
            String masked = column.name.toString();
            alterTable("ALTER TABLE %s ALTER " + masked + " MASKED WITH DEFAULT");
            useUser(USER, PASSWORD);
            if (List.of(named).contains(masked))
                assertInvalidMessageNet("cannot query masked columns [" + masked + ']', select, expression);
            else
                assertThat(executeNet(select, expression).all()).as(expression + " with a mask on " + masked).hasSize(1);
            useSuperUser();
            alterTable("ALTER TABLE %s ALTER " + masked + " DROP MASKED");
        }
    }

    /**
     * Each column of a ranked search has a part in the score.
     */
    @Test
    public void testScoreOfRows() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true))
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, notes text)");
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, notes'}");
            executeNet("INSERT INTO %s (id, title, notes) VALUES (1, 'red', 'fox')");
            executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
            alterTable("ALTER TABLE %s ALTER notes MASKED WITH DEFAULT");
            String select = "SELECT score() FROM %s WHERE expr(" + index + ", ?) LIMIT 5";
            useUser(USER, PASSWORD);
            for (String paths : new String[]{ "\"title\", \"notes\"", "\"notes\", \"title\"" })
                assertInvalidMessageNet("cannot select the score of masked column notes", select, "{\"query\": {\"multi_match\": {\"query\": \"red\", \"fields\": [" + paths + "]}}}");
            assertThat(executeNet(select, "{\"query\": {\"match\": {\"title\": \"red\"}}}").one().getFloat(0)).isPositive();
            useSuperUser();
        }
    }

    @Test
    public void testPathsOfMaskedDocument() throws Throwable
    {
        String[] clauses = { "WHERE doc.n = 1", "WHERE NOT (doc.n = 2 OR doc.title : 'blue')", "ORDER BY doc.n LIMIT 5", "ORDER BY doc.title BM25 OF 'red' LIMIT 5" };
        alterTable("ALTER TABLE %s ALTER doc MASKED WITH DEFAULT");
        useUser(USER, PASSWORD);
        for (String clause : clauses)
        {
            assertInvalidMessageNet("cannot query masked columns [doc]", "SELECT id FROM %s " + clause);
            assertInvalidMessageNet("cannot query masked columns [doc]", "SELECT count(*) FROM %s " + clause);
        }
        useSuperUser();
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        useUser(USER, PASSWORD);
        for (String clause : clauses)
            assertRowsNet(executeNet("SELECT id, doc FROM %s " + clause), row("k", MASK));
        assertInvalidMessageNet("cannot select the score of masked column doc", "SELECT score() FROM %s ORDER BY doc.title BM25 OF 'red' LIMIT 5");
        useSuperUser();
    }

    @Test
    public void testNoMaskedColumn() throws Throwable
    {
        assertAllowed("k", DOC, WITHOUT_ID);
        assertAllowed("k", DOC, WITH_ID);
    }
}
