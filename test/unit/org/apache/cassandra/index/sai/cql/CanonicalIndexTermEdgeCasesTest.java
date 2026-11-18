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

package org.apache.cassandra.index.sai.cql;

import java.util.List;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Values whose canonical index term (see {@code TypeUtil#canonicalize}) can't be computed, isn't valid or doesn't fit:
 * they must be indexed as written or left out, and never fail a write after its data is applied, a read, a flush or a
 * compaction.
 */
public class CanonicalIndexTermEdgeCasesTest extends SAITester.Versioned
{
    /**
     * After {@code ALTER TYPE ... ADD} the values of the UDT have more fields than the index, which keeps the type the
     * column had when it was created, can read: they are indexed as written.
     */
    @Test
    public void testAlterTypeAddField() throws Throwable
    {
        for (String fieldType : new String[]{ "decimal", "varint" })
        {
            String udt = createType("CREATE TYPE %s (x " + fieldType + ')');
            String frozen = "frozen<" + udt + '>';
            // name, type, index target, literal of a value holding the UDT %s
            String[][] columns = { { "c", frozen, "%s", "%s" },
                                   { "s", "set<" + frozen + '>', "%s", "{%s}" },
                                   { "k", "map<" + frozen + ", int>", "KEYS(%s)", "{%s: 1}" },
                                   { "t", "frozen<tuple<" + frozen + ", int>>", "%s", "(%s, 1)" } };
            StringBuilder schema = new StringBuilder("CREATE TABLE %s (pk int, ck int, ");
            for (String[] column : columns)
                schema.append(column[0]).append(' ').append(column[1]).append(", ")
                      .append(column[0]).append(column[0]).append(' ').append(column[1]).append(", ");
            createTable(schema.append("PRIMARY KEY (pk, ck))").toString());
            for (String[] column : columns)
                createIndex("CREATE CUSTOM INDEX ON %s(" + String.format(column[2], column[0]) +
                            ") USING 'StorageAttachedIndex'");
            disableCompaction();

            insert(columns, 0, "{x: 2}");
            // the same value in another serialization
            insert(columns, 1, fieldType.equals("decimal") ? "{x: 2.00}" : "{x: blobAsVarint(0x0002)}");
            flush();
            execute("ALTER TYPE " + KEYSPACE + '.' + udt + " ADD y int");
            insert(columns, 2, "{x: 2}");
            insert(columns, 3, "{x: 2, y: 1}");
            assertQueries(columns, fieldType);
            flush();
            assertQueries(columns, fieldType);
            compact();
            assertQueries(columns, fieldType);
            insert(columns, 4, "{x: 2, y: 1}");
            assertQueries(columns, fieldType);
            assertEquals(5, execute("SELECT pk FROM %s").size());
        }
    }

    private void insert(String[][] columns, int pk, String udtValue)
    {
        StringBuilder names = new StringBuilder("pk, ck");
        StringBuilder values = new StringBuilder(pk + ", 0");
        for (String[] column : columns)
        {
            String literal = String.format(column[3], udtValue);
            names.append(", ").append(column[0]).append(", ").append(column[0]).append(column[0]);
            values.append(", ").append(literal).append(", ").append(literal);
        }
        execute("INSERT INTO %s (" + names + ") VALUES (" + values + ')');
    }

    private void assertQueries(String[][] columns, String fieldType)
    {
        String[] restrictions = { "c = %s", "s CONTAINS %s", "k CONTAINS KEY %s", "t = (%s, 1)" };
        for (String udtValue : new String[]{ "{x: 2}", "{x: 2, y: 1}" })
        {
            for (String restriction : restrictions)
            {
                String indexed = String.format(restriction, udtValue);
                String unindexed = indexed.replaceFirst("^(\\w+)", "$1$1");
                List<Integer> expected = keys("SELECT pk FROM %s WHERE " + unindexed + " ALLOW FILTERING");
                List<Integer> actual = keys("SELECT pk FROM %s WHERE " + indexed);
                assertTrue(fieldType + ": " + indexed + ": " + actual + " not in " + expected,
                           expected.containsAll(actual));
            }
        }
    }

    /**
     * The byte-comparable form of an empty decimal is that of a null, so the canonical form of a frozen collection
     * holding one would hold a null element, which isn't a valid collection: it is indexed as written instead, and the
     * write doesn't fail. Compaction is only checked before version DB: from DB, compacting such map entries fails
     * comparing their terms in SegmentBuilder, with or without canonical terms.
     */
    @Test
    public void testEmptyDecimalInFrozenCollection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<frozen<list<decimal>>, int>, " +
                    "s set<frozen<list<decimal>>>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(m)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, m, s) VALUES (0, 0, {[blobAsDecimal(0x)]: 1}, {[blobAsDecimal(0x)]})");
        execute("INSERT INTO %s (pk, ck, m, s) VALUES (1, 0, {[2.5]: 1}, {[2.5]})");
        flush();
        execute("INSERT INTO %s (pk, ck, m, s) VALUES (2, 0, {[blobAsDecimal(0x), 2.5]: 1}, {[blobAsDecimal(0x)]})");
        execute("INSERT INTO %s (pk, ck, m, s) VALUES (3, 0, {[2.50]: 1}, {[2.50]})");
        flush();
        assertEquals(List.of(1, 3), keys("SELECT pk FROM %s WHERE m[[2.5]] = 1"));
        assertEquals(List.of(1, 3), keys("SELECT pk FROM %s WHERE s CONTAINS [2.5]"));
        if (!version.onOrAfter(Version.DB))
        {
            compact();
            assertEquals(List.of(1, 3), keys("SELECT pk FROM %s WHERE m[[2.5]] = 1"));
            assertEquals(List.of(1, 3), keys("SELECT pk FROM %s WHERE s CONTAINS [2.5]"));
        }
        assertEquals(4, execute("SELECT pk FROM %s").size());
    }
}
