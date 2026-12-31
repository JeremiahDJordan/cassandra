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

package org.apache.cassandra.index.sai.geo;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Places in a text column, which an index declares with an option.
 */
public class GeoTextIndexTest extends SAITester
{
    private static final String AMSTERDAM = "52.3731,4.8932";
    private static final String UTRECHT = "52.0907,5.1214";
    private static final String PARIS = "48.8584,2.2945";
    private static final String OPTIONS = " WITH OPTIONS = {'geo_format': 'lat_lon'}";
    private static final String NEAR_AMSTERDAM = "GEO_DISTANCE(loc, 'POINT(4.8932 52.3731)') < 50000";
    private static final String BY_DISTANCE = "ORDER BY GEO_DISTANCE(loc, 'POINT(4.8932 52.3731)') LIMIT 10";

    private StorageCompatibilityMode mode;

    @Before
    public void setUp()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        requireNetwork();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private String createPlaceIndex()
    {
        return createIndex("CREATE CUSTOM INDEX ON %s(loc) USING 'StorageAttachedIndex'" + OPTIONS);
    }

    private void insert(int k, String loc) throws Throwable
    {
        execute("INSERT INTO %s (k, loc) VALUES (?, ?)", k, loc);
    }

    private void assertRowsOf(String condition, Integer... keys) throws Throwable
    {
        List<Integer> found = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT k FROM %s WHERE " + condition))
            found.add(row.getInt("k"));
        assertThat(found).as(condition).containsExactlyInAnyOrder(keys);
    }

    @Test
    public void testTexts()
    {
        for (String text : new String[]{ "52.5,13.4", " 52.5 ,  13.4 ", "+52.5,+13.4", "5.25e1,1.34E+1", "525e-1,0013.40" })
            assertPlace(text, 52.5, 13.4);
        assertPlace("52,13", 52, 13);
        assertPlace("52.,13.", 52, 13);
        assertPlace(".5,-.5", 0.5, -0.5);
        assertPlace("90,180", 90, 180);
        assertPlace("-90,-180", -90, -180);
        assertPlace("1e-400,0", 0, 0);
        assertPlace("90.000000000000001,0", 90, 0);
        assertPlace("52.5" + "0".repeat(91) + ",13.4", 52.5, 13.4);
        for (String text : new String[]{ "", ",", "52.5", "52.5,", ",13.4", "52.5 13.4", "52.5;13.4", "52.5,13.4,0", "52,5,13,4", "POINT(13.4 52.5)", "(52.5,13.4)", "n/a",
                                         "NaN,0", "0,Infinity", "1e999,0", "0x1p3,0", "52.5d,13.4", "52.5f,13.4", "+ 52.5,13.4", "5 2.5,13.4", ".,0", "e1,0", "1e,0",
                                         "\t52.5,13.4", "52.5,13.4\n", "\u00a052.5,13.4", "\u0665\u0662,13", "\u221252.5,13.4", "90.1,0", "-90.1,0", "0,180.1", "0,-180.1",
                                         "52.5" + "0".repeat(92) + ",13.4" })
            assertThat(GeoText.toPoint(ByteBufferUtil.bytes(text))).as(text).isNull();
    }

    private static void assertPlace(String text, double latitude, double longitude)
    {
        ByteBuffer point = GeoText.toPoint(ByteBufferUtil.bytes(text));
        assertThat(point).as(text).isEqualTo(GeoUtils.toPoint(longitude, latitude));
    }

    @Test
    public void testPlacesAndOtherTexts() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc text, v int)");
        // the rows that are there before the index
        insert(1, AMSTERDAM);
        insert(2, "n/a");
        flush();
        String index = createPlaceIndex();
        insert(3, UTRECHT);
        insert(4, PARIS);
        insert(5, "");
        insert(6, "95,4.8932");
        execute("INSERT INTO %s (k, v) VALUES (7, 1)");
        beforeAndAfterFlush(() -> {
            assertRowsOf(NEAR_AMSTERDAM, 1, 3);
            assertRowsOf("GEO_DISTANCE(loc, 'POINT(4.8932 52.3731)') <= 0", 1);
            assertRowsOf("GEO_WITHIN_BOX(loc, 'POINT(2 48)', 'POINT(5 53)')", 1, 4);
            assertRowsOf("NOT (" + NEAR_AMSTERDAM + ')', 2, 4, 5, 6, 7);
            assertRowsOf("NOT (GEO_WITHIN_BOX(loc, 'POINT(-180 -90)', 'POINT(180 90)'))", 2, 5, 6, 7);
            assertRows(execute("SELECT k, loc FROM %s " + BY_DISTANCE), row(1, AMSTERDAM), row(3, UTRECHT), row(4, PARIS));
            // without the index
            assertRowsOf("NOT (" + NEAR_AMSTERDAM + ") ALLOW FILTERING WITH excluded_indexes = {" + index + '}', 2, 4, 5, 6, 7);
        });
        assertRows(execute("SELECT loc FROM %s WHERE k = 2"), row("n/a"));
    }

    @Test
    public void testUpdates() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc text)");
        disableCompaction();
        createPlaceIndex();
        // a compaction writes to a system table, which was created in this mode
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            String[][] updates = { { AMSTERDAM, "n/a" }, { "n/a", AMSTERDAM }, { AMSTERDAM, PARIS }, { AMSTERDAM, " " + AMSTERDAM }, { "n/a", "?" } };
            for (int i = 0; i < updates.length; i++)
                insert(i, updates[i][0]);
            assertRowsOf(NEAR_AMSTERDAM, 0, 2, 3);
            if (isFlushed)
                flush();
            for (int i = 0; i < updates.length; i++)
                insert(i, updates[i][1]);
            for (int i = 0; i < 3; i++)
            {
                assertRowsOf(NEAR_AMSTERDAM, 1, 3);
                assertRowsOf("NOT (" + NEAR_AMSTERDAM + ')', 0, 2, 4);
                assertRows(execute("SELECT k FROM %s " + BY_DISTANCE), row(1), row(3), row(2));
                if (i == 0)
                    flush();
                else
                    compact();
            }
        }
    }

    @Test
    public void testDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc text, v int)");
        disableCompaction();
        createPlaceIndex();
        // no place is in the first index
        insert(1, "n/a");
        flush();
        assertRowsOf(NEAR_AMSTERDAM);
        assertRowsOf("NOT (" + NEAR_AMSTERDAM + ')', 1);

        for (int k = 2; k <= 5; k++)
            execute("INSERT INTO %s (k, loc, v) VALUES (?, ?, 1)", k, AMSTERDAM);
        flush();
        execute("DELETE loc FROM %s WHERE k = 2");
        execute("DELETE FROM %s WHERE k = 3");
        execute("UPDATE %s USING TTL 1 SET loc = '" + UTRECHT + "' WHERE k = 4");
        Thread.sleep(2100);
        beforeAndAfterFlush(() -> {
            assertRowsOf(NEAR_AMSTERDAM, 5);
            assertRowsOf("NOT (" + NEAR_AMSTERDAM + ')', 1, 2, 4);
            assertRows(execute("SELECT k FROM %s " + BY_DISTANCE), row(5));
            assertRowsNet(executeNetWithPaging("SELECT k FROM %s WHERE NOT (GEO_WITHIN_BOX(loc, 'POINT(0 0)', 'POINT(1 1)'))", 1),
                          getRows(execute("SELECT k FROM %s")));
        });
    }

    /**
     * A text with a place and the point of the same place are in the same results.
     */
    @Test
    public void testSameRowsAsPoints() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc text, point 'PointType', v int)");
        disableCompaction();
        createPlaceIndex();
        createIndex("CREATE CUSTOM INDEX ON %s(point) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        Random random = new Random(3);
        for (int i = 0; i < 3000; i++)
        {
            double latitude = i % 10 == 0 ? 180 * random.nextDouble() - 90 : 52 + 0.1 * random.nextGaussian();
            double longitude = i % 10 == 0 ? 360 * random.nextDouble() - 180 : 5 + 0.1 * random.nextGaussian();
            boolean isPlace = random.nextInt(20) > 0;
            execute("INSERT INTO %s (k, loc, point, v) VALUES (?, ?, ?, ?)", random.nextInt(2000), isPlace ? latitude + "," + longitude : "none " + i,
                    isPlace ? GeoUtils.toPoint(longitude, latitude) : null, i % 10);
            if (i == 999 || i == 1999)
                flush();
        }
        beforeAndAfterFlush(() -> {
            for (int i = 0; i < 40; i++)
            {
                String center = "POINT(" + (5 + 0.1 * random.nextGaussian()) + ' ' + (52 + 0.1 * random.nextGaussian()) + ')';
                String circle = "GEO_DISTANCE(%1$s, '" + center + "') < " + Math.pow(10, 2 + 5 * random.nextDouble());
                String box = "GEO_WITHIN_BOX(%1$s, 'POINT(4.9 51.9)', '" + "POINT(" + (5 + random.nextDouble()) + ' ' + (52 + random.nextDouble()) + ")')";
                for (String query : List.of("WHERE " + circle, "WHERE " + box, "WHERE NOT (" + circle + ") AND v < 3", "WHERE " + circle + " AND NOT (" + box + ')',
                                            "WHERE " + circle + " OR " + box, "ORDER BY GEO_DISTANCE(%1$s, '" + center + "') LIMIT 20",
                                            "WHERE v = 3 ORDER BY GEO_DISTANCE(%1$s, '" + center + "') LIMIT 20",
                                            "WHERE " + circle + " ORDER BY GEO_DISTANCE(%1$s, '" + center + "') LIMIT 20"))
                    assertThat(getRows(execute("SELECT k FROM %s " + String.format(query, "loc")))).as(query)
                                                                                                    .isEqualTo(getRows(execute("SELECT k FROM %s " + String.format(query, "point"))));
            }
        });
    }

    /**
     * The type of the index isn't that of the column.
     */
    @Test
    public void testSchemaChangesAndRestart() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc text)");
        insert(1, AMSTERDAM);
        insert(2, "n/a");
        flush();
        String index = createPlaceIndex();
        assertRowsNet(executeNet("DESCRIBE INDEX " + KEYSPACE + '.' + index),
                      row(KEYSPACE, "index", index, "CREATE CUSTOM INDEX " + index + " ON " + KEYSPACE + '.' + currentTable() + " (loc) USING 'StorageAttachedIndex'" + OPTIONS + ';'));

        execute("ALTER TABLE %s ADD v int");
        insert(3, UTRECHT);
        assertRowsOf(NEAR_AMSTERDAM, 1, 3);
        flush();
        simulateNodeRestart();
        assertRowsOf(NEAR_AMSTERDAM, 1, 3);
        assertRowsOf("NOT (" + NEAR_AMSTERDAM + ')', 2);
        assertRows(execute("SELECT k FROM %s " + BY_DISTANCE), row(1), row(3));
        rebuildIndexes(index);
        assertRowsOf(NEAR_AMSTERDAM, 1, 3);

        dropIndex("DROP INDEX %s." + index);
        assertInvalidMessage("requires a storage-attached index with the option 'geo_format'", "SELECT k FROM %s WHERE " + NEAR_AMSTERDAM + " ALLOW FILTERING");
        createPlaceIndex();
        assertRowsOf(NEAR_AMSTERDAM, 1, 3);
    }

    @Test
    public void testBesideAnotherIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(loc) USING 'StorageAttachedIndex'");
        createPlaceIndex();
        insert(1, AMSTERDAM);
        flush();
        insert(2, UTRECHT);
        insert(3, "n/a");
        beforeAndAfterFlush(() -> {
            assertRowsOf("loc = 'n/a'", 3);
            assertRowsOf("loc LIKE '52%%'", 1, 2);
            assertRowsOf(NEAR_AMSTERDAM, 1, 2);
            assertRowsOf(NEAR_AMSTERDAM + " OR loc = 'n/a'", 1, 2, 3);
        });
        for (String condition : new String[]{ "loc = '" + AMSTERDAM + '\'', "loc LIKE '52%%'" })
            assertInvalid("loc cannot be restricted by", "SELECT k FROM %s WHERE " + NEAR_AMSTERDAM + " AND " + condition);
        assertRowsOf("loc IS NOT NULL AND " + NEAR_AMSTERDAM + " AND NOT (loc LIKE '52.0%%')", 1);
        assertInvalid("ORDER BY loc cannot be combined with a geo function of the same column", "SELECT k FROM %s WHERE " + NEAR_AMSTERDAM + " ORDER BY loc LIMIT 5");
        assertInvalid("Cannot create duplicate storage-attached index on column: loc",
                      "CREATE CUSTOM INDEX ON %s(loc) USING 'StorageAttachedIndex' WITH OPTIONS = {'geo_format': 'lat_lon', 'compression': '{\"class\": \"LZ4Compressor\"}'}");
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc ascii static, PRIMARY KEY (k, c))");
        createPlaceIndex();
        execute("INSERT INTO %s (k, c, loc) VALUES (1, 1, ?)", AMSTERDAM);
        execute("INSERT INTO %s (k, c, loc) VALUES (2, 1, 'n/a')");
        execute("INSERT INTO %s (k, c) VALUES (3, 1)");
        beforeAndAfterFlush(() -> {
            assertRowsOf(NEAR_AMSTERDAM, 1);
            assertRowsOf("NOT (" + NEAR_AMSTERDAM + ')', 2, 3);
        });
        assertInvalid("ORDER BY GEO_DISTANCE is only supported on regular columns", "SELECT k FROM %s " + BY_DISTANCE);
    }

    @Test
    public void testInvalidStatements() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c text, loc text, n int, point 'PointType', texts set<text>, PRIMARY KEY (k, c))");
        String requiresIndex = "GEO_DISTANCE on the text column loc requires a storage-attached index with the option 'geo_format'";
        assertInvalid(requiresIndex, "SELECT k FROM %s WHERE " + NEAR_AMSTERDAM + " ALLOW FILTERING");
        assertInvalid(requiresIndex, "SELECT k FROM %s " + BY_DISTANCE);

        assertInvalid("GEO_DISTANCE is not supported on the PRIMARY KEY column c", "SELECT k FROM %s WHERE GEO_DISTANCE(c, 'POINT(0 0)') < 1 ALLOW FILTERING");
        // the option of another kind of index means nothing
        createIndex("CREATE CUSTOM INDEX ON %s(loc) USING 'org.apache.cassandra.index.StubIndex'" + OPTIONS);
        assertInvalid(requiresIndex, "SELECT k FROM %s WHERE " + NEAR_AMSTERDAM + " ALLOW FILTERING");

        String create = "CREATE CUSTOM INDEX ON %s(";
        assertInvalid("The option 'geo_format' has to be 'lat_lon', not 'lon_lat'", create + "loc) USING 'StorageAttachedIndex' WITH OPTIONS = {'geo_format': 'lon_lat'}");
        for (String column : new String[]{ "c", "n", "point", "texts" })
            assertInvalid("The option 'geo_format' needs a regular or static column of type text, varchar or ascii, and " + column + " is not one",
                          create + column + ") USING 'StorageAttachedIndex'" + OPTIONS);
        assertInvalid("doesn't support the option index_analyzer", create + "loc) USING 'StorageAttachedIndex' WITH OPTIONS = {'geo_format': 'lat_lon', 'index_analyzer': 'standard'}");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        assertInvalid("while storage_compatibility_mode is CASSANDRA_5", create + "loc) USING 'StorageAttachedIndex'" + OPTIONS);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);

        createPlaceIndex();
        assertInvalid("GEO_WITHIN is only supported on", "SELECT k FROM %s WHERE GEO_WITHIN(loc, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))')");
        assertInvalid("cannot contain geo functions of places or shapes",
                      "CREATE MATERIALIZED VIEW " + KEYSPACE + ".geo_text_view AS SELECT * FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND " + NEAR_AMSTERDAM + " PRIMARY KEY (c, k)");
    }

    private void assertInvalid(String message, String query) throws Throwable
    {
        assertInvalidMessage(message, query);
    }
}
