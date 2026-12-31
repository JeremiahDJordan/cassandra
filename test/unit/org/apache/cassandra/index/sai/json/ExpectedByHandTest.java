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
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.index.json.JsonSAITester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The results are written by hand from the definition of the query language, since the model of the other tests shares code with the index.
 */
public class ExpectedByHandTest extends JsonSAITester
{
    /** Its document is over a limit, so the index doesn't have all of it. */
    private static final String NOT_WHOLE = ", \"" + "p".repeat(1100) + "\": 1}";

    private enum Place
    {
        MEMTABLE, ONE_SSTABLE, TWO_SSTABLES, BEFORE_THE_INDEX
    }

    private String index;

    /**
     * @param documents the document of the key a, of b, and so on; one that starts with ! gets over a limit
     */
    private void write(Place place, String... documents)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        if (place != Place.BEFORE_THE_INDEX)
            createJsonIndex();
        for (int i = 0; i < documents.length; i++)
        {
            boolean isWhole = !documents[i].startsWith("!");
            String document = isWhole ? documents[i] : documents[i].substring(1, documents[i].length() - 1) + NOT_WHOLE;
            new RowUpdateBuilder(currentTableMetadata(), 1000 + i, Character.toString((char) ('a' + i))).add("doc", document).build().applyUnsafe();
            if (place == Place.TWO_SSTABLES && i == documents.length / 2)
                flush();
        }
        if (place != Place.MEMTABLE)
            flush();
        if (place == Place.BEFORE_THE_INDEX)
            createJsonIndex();
    }

    private void createJsonIndex()
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
    }

    private List<String> ids(String expression, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "')", pageSize))
            ids.add(row.getString("id"));
        return ids;
    }

    private void assertSorted(String message, String path, String... ascending)
    {
        List<String> expected = List.of(ascending);
        List<String> reversed = new ArrayList<>(expected);
        Collections.reverse(reversed);
        for (int pageSize : new int[]{ 1, 100 })
        {
            assertThat(ids("{\"sort\": {\"" + path + "\": 1}}", pageSize)).as(message + ", " + path + " ascending").isEqualTo(expected);
            assertThat(ids("{\"sort\": {\"" + path + "\": -1}}", pageSize)).as(message + ", " + path + " descending").isEqualTo(reversed);
        }
    }

    private void assertFound(String message, String filter, String... expected)
    {
        assertThat(ids("{\"filter\": " + filter + '}', 100)).as(message + ", " + filter).containsExactlyInAnyOrder(expected);
        assertThat(ids("{\"filter\": " + filter + ", \"sort\": {\"n\": 1}}", 1)).as(message + ", sorted, " + filter).isEqualTo(List.of(expected));
    }

    /**
     * A segment 0 of a path is the first element of an array, and not a member of that name as it can be in a filter.
     */
    @Test
    public void testSortThroughArrays() throws Exception
    {
        for (Place place : Place.values())
        {
            String message = place.toString();
            write(place,
                  "{\"a\": [7], \"x\": [{\"y\": [1, 5]}]}",
                  "{\"a\": {\"0\": 8}, \"x\": {\"0\": {\"y\": [2, 4]}}}",
                  "!{\"a\": [9], \"x\": [{\"y\": [3, 3]}]}",
                  "{\"a\": [10, 1], \"x\": [{\"y\": {\"1\": 2, \"01\": 7}}]}",
                  "!{\"a\": {\"0\": 11}, \"x\": [{\"y\": [4, 1]}, 6]}");
            assertFirst(message);
            compact();
            assertFirst(message + " compacted");
        }
    }

    private void assertFirst(String message)
    {
        assertThat(ids("{\"sort\": {\"a.0\": -1}}", 100)).as(message).startsWith("d", "c", "a").hasSize(5);
        assertThat(ids("{\"sort\": {\"x.0.y.0\": -1}}", 100)).as(message).startsWith("e", "c", "a").hasSize(5);
        for (String path : new String[]{ "x.0.y.1", "a.1" })
            assertThatThrownBy(() -> ids("{\"sort\": {\"" + path + "\": 1}}", 100)).as(message).hasMessageContaining("only possible for the first one, at position 0");
    }

    @Test
    public void testContainersInArraysOfArrays() throws Exception
    {
        for (Place place : Place.values())
        {
            write(place,
                  "{\"n\": 1, \"v\": [[{\"x\": 1}]]}",
                  "!{\"n\": 2, \"v\": [[[1, {\"x\": 2}]]]}",
                  "{\"n\": 3, \"v\": {\"w\": [[{\"x\": 1}], 3]}}",
                  "{\"n\": 4, \"v\": [2, [{\"x\": 1}, {\"x\": [2, {\"y\": 3}]}]]}",
                  "{\"n\": 5, \"v\": [[[1, {\"x\": 2}]]]}");
            for (String message : List.of(place.toString(), place + " compacted"))
            {
                assertFound(message, "{\"v.&0\": {\"$elemMatch\": {\"$eq\": {\"x\": 1}}}}", "a");
                assertFound(message, "{\"v.0\": {\"$all\": [{\"x\": 1}]}}", "a");
                assertFound(message, "{\"v.&0\": [{\"x\": 1}]}", "a");
                assertFound(message, "{\"v\": [[{\"x\": 1}]]}", "a");
                assertFound(message, "{\"v.&0.&0\": [1, {\"x\": 2}]}", "b", "e");
                assertFound(message, "{\"v.&0\": {\"$elemMatch\": {\"$eq\": [1, {\"x\": 2}]}}}", "b", "e");
                assertFound(message, "{\"v.w.&0\": {\"$elemMatch\": {\"$eq\": {\"x\": 1}}}}", "c");
                assertFound(message, "{\"v.&1\": {\"$elemMatch\": {\"$eq\": {\"x\": [2, {\"y\": 3}]}}}}", "d");
                assertFound(message, "{\"v.&1.&1.x\": {\"$elemMatch\": {\"$eq\": {\"y\": 3}}}}", "d");
                compact();
            }
        }
    }

    /**
     * An empty value in one element says nothing of the others.
     */
    @Test
    public void testValuesBesideEmptyOnes() throws Exception
    {
        for (Place place : Place.values())
        {
            write(place,
                  "{\"n\": 1, \"v\": [null, 5]}",
                  "!{\"n\": 2, \"v\": [5, null]}",
                  "{\"n\": 3, \"v\": [{\"x\": []}, {\"x\": [1]}]}",
                  "{\"n\": 4, \"v\": [{\"x\": 1}, {\"x\": {}}]}",
                  "{\"n\": 5, \"v\": [{\"x\": null}, {\"x\": null}, {\"x\": 2}]}");
            for (String message : List.of(place.toString(), place + " compacted"))
            {
                assertFound(message, "{\"v.&1\": {\"$hasValue\": true}}", "a", "c");
                assertFound(message, "{\"v.&1\": {\"$hasValue\": false}}", "b", "d", "e");
                assertFound(message, "{\"v.&1\": {\"$exists\": true, \"$null\": false}}", "a", "c", "d", "e");
                assertFound(message, "{\"v.1.x\": {\"$hasValue\": true}}", "c");
                assertFound(message, "{\"v.&2.x\": {\"$hasValue\": true}}", "e");
                assertFound(message, "{\"v.0.x\": {\"$hasValue\": true}}", "d");
                assertFound(message, "{\"v.&1.x\": {\"$exists\": true, \"$null\": false}}", "c", "d");
                compact();
            }
        }
    }

    /**
     * Points below a name with a dot, with a negative zero and exponents, and in documents that the index doesn't have all of.
     */
    @Test
    public void testPointsInAreas() throws Exception
    {
        for (Place place : Place.values())
        {
            write(place,
                  "{\"n\": 1, \"a.b\": {\"lat\": -0.0, \"lon\": 1.5e1}}",
                  "!{\"n\": 2, \"a.b\": {\"type\": \"Point\", \"coordinates\": [150e-1, 5]}}",
                  "!{\"n\": 3, \"a.b\": {\"lat\": 50, \"lon\": 15}}",
                  "{\"n\": 4, \"a\": {\"b\": {\"lat\": 5, \"lon\": 15}}}",
                  "!{\"n\": 5, \"a.b\": [{\"lat\": 50, \"lon\": 15}, {\"lat\": 0, \"lon\": -0.0}]}",
                  "{\"n\": 6, \"a.b\": {\"lat\": -1e-300, \"lon\": 15}}");
            for (String message : List.of(place.toString(), place + " compacted"))
            {
                String box = "{\"$geoWithin\": {\"box\": {\"southwest\": {\"lat\": 0, \"lon\": 0}, \"northeast\": {\"lat\": 1e1, \"lon\": 20}}}}}";
                assertFound(message, "{\"a&.b\": " + box, "a", "b", "e");
                assertFound(message, "{\"a&.b\": " + box.replace("\"lat\": 0,", "\"lat\": -0.0,"), "a", "b", "e");
                assertFound(message, "{\"a.b\": " + box, "d");
                compact();
            }
        }
    }

    /**
     * Missing, null, numbers, strings, objects, arrays, UUIDs, object ids, booleans, dates.
     */
    @Test
    public void testOrderOfTypes()
    {
        for (Place place : Place.values())
        {
            write(place, "{\"b\": 1}", "{\"a\": null}", "!{\"a\": -1e3}", "{\"a\": 9007199254740992}", "{\"a\": 9007199254740993}", "{\"a\": 1e19}", "{\"a\": \"\"}", "{\"a\": \"B\"}",
                  "!{\"a\": \"a\"}", "{\"a\": \"\\u00e9\"}", "{\"a\": \"\\uffee\"}", "{\"a\": \"\\ud83d\\ude00\"}", "{\"a\": {\"z\": 1}}", "{\"a\": [0]}",
                  "{\"a\": {\"$uuid\": \"81234567-89ab-cdef-0123-456789abcdef\"}}",
                  "{\"a\": {\"$uuid\": \"01234567-89ab-cdef-8123-456789abcdef\"}}",
                  "!{\"a\": {\"$uuid\": \"01234567-89AB-CDEF-0123-456789ABCDEF\"}}",
                  "{\"a\": \"01234567-89ab-cdef-0123-456789abcdef\"}", "{\"a\": {\"$objectId\": \"0123456789abcdef01234567\"}}",
                  "!{\"a\": false}", "{\"a\": true}", "{\"a\": {\"$date\": -5}}", "{\"a\": {\"$date\": 4}}",
                  "!{\"a\": {\"$objectId\": \"8123456789ABCDEF01234567\"}}", "{\"a\": \"8123456789abcdef01234567\"}");
            String[] order = { "a", "b", "c", "d", "e", "f", "g", "r", "y", "h", "i", "j", "k", "l", "m", "n", "q", "p", "o", "s", "x", "t", "u", "v", "w" };
            assertSorted(place.toString(), "a", order);
            if (place == Place.TWO_SSTABLES)
            {
                compact();
                assertSorted(place + " compacted", "a", order);
            }
        }
    }

    @Test
    public void testUuidsAndObjectIds()
    {
        String text = "\"81234567-89ab-cdef-0123-456789abcdef\"";
        String uuid = "{\"$uuid\": " + text + "}";
        String upper = "{\"$uuid\": \"81234567-89AB-CDEF-0123-456789ABCDEF\"}";
        String first = "{\"$uuid\": \"01234567-89ab-cdef-0123-456789abcdef\"}";
        String middle = "{\"$uuid\": \"01234567-89ab-cdef-8123-456789abcdef\"}";
        String objectIdText = "\"8123456789abcdef01234567\"";
        String objectId = "{\"$objectId\": " + objectIdText + "}";
        String upperObjectId = "{\"$objectId\": \"8123456789ABCDEF01234567\"}";
        List<String> many = new ArrayList<>();
        for (int i = 0; i < 400; i++)
            many.add("{\"$uuid\": \"" + new UUID(i, i) + "\"}");
        many.add(uuid);
        many.add(objectId);

        write(Place.MEMTABLE,
              "{\"n\": 1, \"x\": " + upper + "}",
              "{\"n\": 2, \"x\": " + text + "}",
              "{\"n\": 3, \"x\": " + first + "}",
              "{\"n\": 4, \"x\": " + middle + "}",
              "{\"n\": 5, \"x\": true}",
              "{\"n\": 6, \"x\": {\"$date\": 1}}",
              "{\"n\": 7, \"x\": [" + upper + "]}",
              "{\"n\": 8, \"x\": [" + text + "]}",
              "{\"n\": 9, \"x\": [" + uuid + ", " + text + "]}",
              "{\"n\": 10, \"x\": {\"y\": " + upper + "}}",
              "{\"n\": 11, \"x\": {\"y\": " + text + "}}",
              "{\"n\": 12}",
              "{\"n\": 13, \"x\": [" + middle + ", " + upper + "]}",
              "{\"n\": 14, \"x\": " + upperObjectId + "}",
              "{\"n\": 15, \"x\": " + objectIdText + "}",
              "{\"n\": 16, \"x\": [" + uuid + ", " + upperObjectId + "]}",
              "{\"n\": 17, \"x\": [" + objectId + ", " + objectIdText + "]}",
              "{\"n\": 18, \"x\": {\"$objectId\": \"0123456789abcdef01234567\"}}");
        String in = "{\"x\": {\"$in\": [" + String.join(", ", many) + "]}}";
        for (int i = 0; i < 3; i++)
        {
            String message = i == 0 ? "memtable" : i == 1 ? "flushed" : "compacted";
            assertFound(message, "{\"x\": " + uuid + "}", "a", "g", "i", "m", "p");
            assertFound(message, "{\"x\": " + objectId + "}", "n", "p", "q");
            assertFound(message, "{\"x\": " + objectIdText + "}", "o", "q");
            assertFound(message, "{\"x\": " + text + "}", "b", "h", "i");
            assertFound(message, "{\"x\": {\"$in\": [" + upper + ", " + middle + "]}}", "a", "d", "g", "i", "m", "p");
            assertFound(message, in, "a", "g", "i", "m", "n", "p", "q");
            assertFound(message, "{\"x\": {\"$nin\": [" + uuid + ", " + middle + ", " + objectId + "]}}", "b", "c", "e", "f", "h", "j", "k", "l", "o", "r");
            assertFound(message, "{\"x\": {\"$exists\": true}}", "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "m", "n", "o", "p", "q", "r");
            assertFound(message, "{\"x\": {\"$lt\": " + uuid + "}}", "c", "d");
            assertFound(message, "{\"x\": {\"$gt\": " + first + ", \"$lte\": " + upper + "}}", "a", "d");
            assertFound(message, "{\"x\": {\"$gte\": " + text + "}}", "b", "o");
            assertFound(message, "{\"x\": {\"$lt\": " + objectId + "}}", "r");
            assertFound(message, "{\"x\": {\"$elemMatch\": {\"$gte\": {\"$objectId\": \"0123456789abcdef01234567\"}}}}", "p", "q");
            assertFound(message, "{\"x\": {\"$lte\": true}}", "e");
            assertFound(message, "{\"x\": {\"$lte\": {\"$date\": 1}}}", "f");
            assertFound(message, "{\"x\": {\"$all\": [" + text + ", " + upper + "]}}", "i");
            assertFound(message, "{\"x\": {\"$all\": [" + uuid + ", " + middle + "]}}", "m");
            assertFound(message, "{\"x\": {\"$all\": [" + objectIdText + ", " + upperObjectId + "]}}", "q");
            assertFound(message, "{\"x\": {\"$size\": 1}}", "g", "h");
            assertFound(message, "{\"x\": {\"$size\": 2}}", "i", "m", "p", "q");
            assertFound(message, "{\"x\": [" + uuid + ", " + objectId + "]}", "p");
            assertFound(message, "{\"x\": [" + middle + ", " + uuid + "]}", "m");
            assertFound(message, "{\"x\": [" + uuid + "]}", "g");
            assertFound(message, "{\"x\": [" + text + "]}", "h");
            assertFound(message, "{\"x\": {\"y\": " + uuid + "}}", "j");
            assertFound(message, "{\"x\": {\"y\": " + text + "}}", "k");
            if (i == 0)
                flush();
            else if (i == 1)
            {
                execute("UPDATE %s SET doc = ? WHERE id = 'a'", "{\"n\": 1, \"x\": " + uuid + "}");
                flush();
                compact();
            }
        }
    }

    @Test
    public void testNullsInArrays()
    {
        for (Place place : Place.values())
        {
            write(place,
                  "{\"n\": 1, \"x\": null}",
                  "{\"n\": 2, \"x\": [null]}",
                  "!{\"n\": 3, \"x\": [null, 1]}",
                  "{\"n\": 4, \"x\": [1, null]}",
                  "{\"n\": 5, \"x\": [[null]]}",
                  "{\"n\": 6, \"x\": []}",
                  "{\"n\": 7}",
                  "!{\"n\": 8, \"x\": null}",
                  "{\"n\": 9, \"x\": 1}",
                  "{\"n\": 10, \"x\": [null, \"ink\"]}",
                  "{\"n\": 11, \"x\": \"ink\"}",
                  "{\"n\": 12, \"x\": {}}");
            for (String message : new String[]{ place.toString(), place + " compacted" })
            {
                assertFound(message, "{\"x\": {\"$eq\": null}}", "a", "b", "c", "d", "h", "j");
                assertFound(message, "{\"x\": null}", "a", "b", "c", "d", "h", "j");
                assertFound(message, "{\"x\": {\"$ne\": null}}", "e", "f", "g", "i", "k", "l");
                assertFound(message, "{\"x\": {\"$in\": [null]}}", "a", "b", "c", "d", "h", "j");
                assertFound(message, "{\"x\": {\"$nin\": [null]}}", "e", "f", "g", "i", "k", "l");
                assertFound(message, "{\"$not\": {\"x\": null}}", "e", "f", "g", "i", "k", "l");
                assertFound(message, "{\"x\": {\"$in\": [null, 1]}}", "a", "b", "c", "d", "h", "i", "j");
                assertFound(message, "{\"x\": {\"$nin\": [1, null]}}", "e", "f", "g", "k", "l");
                assertFound(message, "{\"x\": {\"$all\": [null]}}", "a", "b", "c", "d", "h", "j");
                assertFound(message, "{\"x\": {\"$all\": [null, 1]}}", "c", "d");
                assertFound(message, "{\"$not\": {\"x\": {\"$all\": [null, 1]}}}", "a", "b", "e", "f", "g", "h", "i", "j", "k", "l");
                assertFound(message, "{\"x.0\": null}", "b", "c", "e", "j");
                compact();
            }
        }
    }

    @Test
    public void testSortsThatAreRefused()
    {
        write(Place.ONE_SSTABLE, "{\"a\": 1, \"$vector\": {\"x\": 1}}");
        for (String path : new String[]{ "", "$vector", "$vector.x", "$lexical", "a.$b", "$b", "_id", "_id.a" })
            assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"sort\": {\"" + path + "\": 1}}")).as(path).isInstanceOf(InvalidQueryException.class);
        // an empty name is one
        assertSorted("empty names", "a.", "a");
        assertSorted("empty names", ".a", "a");
    }
}
