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

package org.apache.cassandra.cql3;

import java.util.Locale;

import org.junit.Test;

import org.junit.Assert;
import org.apache.cassandra.exceptions.SyntaxException;

public class ReservedKeywordsTest extends CQLTester
{
    @Test
    public void testRangeAndPatternKeywordsAsIdentifiers() throws Exception
    {
        for (String word : new String[]{ "between", "regex", "rlike", "fuzzy", "token_regex", "token_rlike", "token_fuzzy" })
        {
            QueryProcessor.parseStatement("CREATE USER " + word + " WITH PASSWORD 'pwd'");
            QueryProcessor.parseStatement("ALTER USER " + word + " WITH PASSWORD 'newpwd'");
            QueryProcessor.parseStatement("DROP USER " + word);
            QueryProcessor.parseStatement("ADD IDENTITY " + word + " TO ROLE " + word);
            QueryProcessor.parseStatement("DROP IDENTITY " + word);
            String qualified = "ks." + word.toUpperCase(Locale.ROOT);
            QueryProcessor.parseStatement("SELECT " + qualified + "(v) FROM ks.t WHERE " + word + " = 0");
            Assert.assertEquals(word, CQLFragmentParser.parseAnyUnhandled(CqlParser::functionName, qualified).name);
        }
    }

    @Test
    public void testReservedWordsForColumns()
    {
        for (String reservedWord : ReservedKeywords.reservedKeywords)
        {
            try
            {
                QueryProcessor.parseStatement(String.format("ALTER TABLE ks.t ADD %s TEXT", reservedWord));
                Assert.fail(String.format("Reserved keyword %s should not have parsed", reservedWord));
            }
            catch (SyntaxException ignore)
            {
            }
        }
    }

    @Test
    public void testNullPlacementWordsAreNotReserved()
    {
        for (String word : new String[]{ "nulls", "first", "last" })
        {
            for (String query : new String[]{ "CREATE TABLE ks.%1$s (%1$s int PRIMARY KEY)",
                                              "ALTER TABLE ks.t ADD %1$s text",
                                              "SELECT %1$s FROM ks.t WHERE %1$s = 1 ORDER BY %1$s NULLS LAST",
                                              "CREATE ROLE %1$s",
                                              "CREATE USER %1$s",
                                              "ALTER USER %1$s SUPERUSER",
                                              "DROP USER %1$s",
                                              "ADD IDENTITY %1$s TO ROLE %1$s",
                                              "DROP IDENTITY %1$s" })
                QueryProcessor.parseStatement(String.format(query, word));
        }
    }

    @Test
    public void testNullPlacementWordsAsFunctionNames() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        for (String word : new String[]{ "nulls", "first", "last" })
        {
            String function = KEYSPACE + '.' + word;
            schemaChange("CREATE FUNCTION " + function + " (v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'");
            for (String name : new String[]{ word, word.toUpperCase() })
            {
                assertRows(execute("SELECT " + KEYSPACE + '.' + name + "(v) FROM %s"), row(2));
                assertRows(execute("SELECT v FROM %s WHERE k = " + KEYSPACE + '.' + name + "(1)"), row(2));
            }
            schemaChange("DROP FUNCTION " + KEYSPACE + '.' + word.toUpperCase());
        }
    }
}
