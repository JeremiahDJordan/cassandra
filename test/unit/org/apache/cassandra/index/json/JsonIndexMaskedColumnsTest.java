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

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.json.JsonIndex;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The permissions that a query with the expression of an index needs on a table with masked columns.
 */
public class JsonIndexMaskedColumnsTest extends JsonCQLTester
{
    private static final String USER = "json_masked_user";
    private static final String PASSWORD = "json_masked_password";
    private static final String MASK = "****";
    private static final String DOC = "{\"n\": 1, \"title\": \"red\"}";
    private static final String[] WITHOUT_ID = { "{\"filter\": {\"n\": 1}}", "{\"sort\": {\"n\": 1}}", "{\"sort\": {\"title\": \"red\"}}", "{}",
                                                  "{\"filter\": {\"$or\": [{\"n\": 1}, {\"a\": {\"$geoWithin\": {\"circle\": {\"center\": {\"lat\": 1, \"lon\": 2}, \"radius\": 3}}}}]}}" };
    private static final String[] WITH_ID = { "{\"filter\": {\"_id\": \"k\"}}", "{\"filter\": {\"$or\": [{\"n\": 5}, {\"_id\": {\"$gte\": \"a\"}}]}, \"sort\": {\"n\": 1}}",
                                               "{\"filter\": {\"$not\": {\"_id\": \"b\"}}, \"sort\": {\"title\": \"red\"}}" };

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
        String byWords = "{\"sort\": {\"title\": \"red\"}}";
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

    @Test
    public void testNoMaskedColumn() throws Throwable
    {
        assertAllowed("k", DOC, WITHOUT_ID);
        assertAllowed("k", DOC, WITH_ID);
    }
}
