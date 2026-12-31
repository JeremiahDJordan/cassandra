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
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class GeoIndexTest extends SAITester
{
    private static final String AMSTERDAM = "POINT(4.8932 52.3731)";
    private static final String UTRECHT = "POINT(5.1214 52.0907)";
    private static final String PARIS = "POINT(2.2945 48.8584)";
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX ON %s(loc) USING 'StorageAttachedIndex'";
    private static final String EVERYWHERE = "GEO_WITHIN_BOX(loc, 'POINT(-180 -90)', 'POINT(180 90)')";

    private int savedSegmentWriteBufferSpace;

    @Before
    public void setUp()
    {
        savedSegmentWriteBufferSpace = DatabaseDescriptor.getSAISegmentWriteBufferSpace();
        requireNetwork();
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(savedSegmentWriteBufferSpace);
    }

    /**
     * Creates an index in a compatibility mode that allows it, whatever that of the test configuration.
     */
    protected String createGeoIndex(String options)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            return createIndex(CREATE_INDEX + options);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private void assertInvalidIndex(StorageCompatibilityMode createdIn, String message)
    {
        assertInvalidIndex(createdIn, message, "");
    }

    private void assertInvalidIndex(StorageCompatibilityMode createdIn, String message, String options)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(createdIn);
        try
        {
            assertInvalidMessage(message, CREATE_INDEX + options);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testSameRowsAsWithoutIndex() throws Throwable
    {
        testSameRowsAsWithoutIndex("");
    }

    @Test
    public void testSameRowsAsWithoutIndexCompressed() throws Throwable
    {
        testSameRowsAsWithoutIndex(" WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\"}'}");
    }

    @Test
    public void testSameRowsAsWithoutIndexInManySegments() throws Throwable
    {
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(0);
        testSameRowsAsWithoutIndex("");
    }

    private void testSameRowsAsWithoutIndex(String indexOptions) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', v int, PRIMARY KEY (k, c))");
        disableCompaction();
        String index = createGeoIndex(indexOptions);

        Random random = new Random(20);
        List<double[]> places = new ArrayList<>();
        int rows = 6000;
        for (int i = 0; i < rows; i++)
        {
            double[] place = randomPlace(random, places);
            places.add(place);
            execute("INSERT INTO %s (k, c, loc, v) VALUES (?, ?, ?, ?)", i / 10, i % 10, GeoUtils.toPoint(place[0], place[1]), i % 100);
            if (i % 2000 == 1999 && i < rows - 1)
                flush();
        }
        for (int i = 0; i < 300; i++)
        {
            double[] place = randomPlace(random, places);
            int row = random.nextInt(rows);
            if (i % 3 == 0)
                execute("DELETE loc FROM %s WHERE k = ? AND c = ?", row / 10, row % 10);
            else if (i % 3 == 1)
                execute("DELETE FROM %s WHERE k = ? AND c = ?", row / 10, row % 10);
            else
                execute("INSERT INTO %s (k, c, loc) VALUES (?, ?, ?)", row / 10, row % 10, GeoUtils.toPoint(place[0], place[1]));
        }

        List<String> conditions = new ArrayList<>();
        for (int i = 0; i < 60; i++)
            conditions.add(randomCondition(random, places));
        // a place of many rows, everything, and nothing
        conditions.add("GEO_DISTANCE(loc, 'POINT(0 0)') <= 0");
        conditions.add(EVERYWHERE);
        conditions.add("GEO_DISTANCE(loc, 'POINT(0 -60)') < 0");
        conditions.add("GEO_WITHIN(loc, 'POLYGON((-180 -90, 180 -90, 180 90, -180 90, -180 -90))')");
        conditions.add("GEO_WITHIN(loc, 'POLYGON((-180 60, 180 60, 180 90, -180 90, -180 60))')");
        for (int i = 0; i < 10; i++)
        {
            conditions.add(randomCondition(random, places) + " AND " + randomCondition(random, places));
            conditions.add(randomCondition(random, places) + " AND v < 30");
            conditions.add('(' + randomCondition(random, places) + " OR " + randomCondition(random, places) + ')');
            conditions.add("NOT (" + randomCondition(random, places) + ')');
            conditions.add("NOT (" + randomCondition(random, places) + ") AND " + randomCondition(random, places));
            conditions.add("NOT (" + randomCondition(random, places) + ") AND v < 30");
            conditions.add("(NOT (" + randomCondition(random, places) + ") OR v < 30)");
        }

        assertSameRowsAsWithoutIndex(index, conditions);
        flush();
        assertSameRowsAsWithoutIndex(index, conditions);
        compact();
        waitForCompactionsFinished();
        assertSameRowsAsWithoutIndex(index, conditions);
    }

    private void assertSameRowsAsWithoutIndex(String index, List<String> conditions) throws Throwable
    {
        int found = 0;
        for (String condition : conditions)
        {
            String query = "SELECT k, c FROM %s WHERE " + condition + " ALLOW FILTERING";
            List<String> expected = rows(query + " WITH excluded_indexes = {" + index + '}');
            assertThat(rows(query)).as(condition).containsExactlyInAnyOrderElementsOf(expected);
            found += expected.size();
        }
        assertThat(found).isGreaterThan(1000);
    }

    private List<String> rows(String query) throws Throwable
    {
        List<String> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query))
            rows.add(row.getInt("k") + ":" + row.getInt("c"));
        return rows;
    }

    // around some cities, at places used before, at the date line, at a pole or anywhere
    private static double[] randomPlace(Random random, List<double[]> places)
    {
        switch (random.nextInt(12))
        {
            case 0:
                return new double[]{ 0, 0 };
            case 1:
                return places.isEmpty() ? new double[]{ 1, 1 } : places.get(random.nextInt(places.size()));
            case 2:
                return new double[]{ random.nextBoolean() ? 180 : -180, 20 * random.nextGaussian() };
            case 3:
                return new double[]{ 360 * random.nextDouble() - 180, random.nextBoolean() ? 90 : -90 };
            case 4:
            case 5:
                return new double[]{ 360 * random.nextDouble() - 180, 180 * random.nextDouble() - 90 };
            case 6:
                return new double[]{ (random.nextBoolean() ? 179.9 : -179.9) + 0.09 * random.nextDouble(), 10 + random.nextDouble() };
            default:
                int city = random.nextInt(5);
                return new double[]{ 4 + city + 0.05 * random.nextGaussian(), 50 + city + 0.05 * random.nextGaussian() };
        }
    }

    private static String randomCondition(Random random, List<double[]> places)
    {
        double[] place = places.get(random.nextInt(places.size()));
        double[] other = places.get(random.nextInt(places.size()));
        double size = 0.001 * Math.pow(10, 5 * random.nextDouble());
        switch (random.nextInt(4))
        {
            case 0:
                return String.format("GEO_DISTANCE(loc, 'POINT(%s %s)') < %s", place[0], place[1], 111_000 * size);
            case 1:
                // the other place is on the edge
                return String.format("GEO_DISTANCE(loc, 'POINT(%s %s)') <= %s", place[0], place[1],
                                     GeoUtils.distance(place[0], place[1], other[0], other[1]));
            case 2:
                // the box is on the date line if west is greater than east
                double west = place[0];
                double east = random.nextInt(4) == 0 ? other[0] : Math.min(180, west + size);
                return String.format("GEO_WITHIN_BOX(loc, 'POINT(%s %s)', 'POINT(%s %s)')",
                                     west, Math.min(place[1], other[1]), east, Math.max(place[1], other[1]));
            default:
                // a polygon with a hole, the place on the edge of one of them unless the date line or a pole is there
                double s = Math.min(10, Math.max(size, 0.001));
                double x = Math.min(180 - s, place[0]);
                double y = Math.min(90 - s, place[1]);
                return String.format("GEO_WITHIN(loc, 'POLYGON((%1$s %2$s, %3$s %2$s, %4$s %5$s, %1$s %2$s), (%6$s %7$s, %8$s %7$s, %6$s %9$s, %6$s %7$s))')",
                                     x, y, x + s, x + s / 2, y + s, x + 0.4 * s, y + 0.2 * s, x + 0.6 * s, y + 0.4 * s);
        }
    }

    @Test
    public void testServedByTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', kind text)");
        createGeoIndex("");
        createIndex("CREATE CUSTOM INDEX ON %s(kind) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, loc, kind) VALUES (1, '" + AMSTERDAM + "', 'city')");
        execute("INSERT INTO %s (k, loc, kind) VALUES (2, '" + UTRECHT + "', 'city')");
        execute("INSERT INTO %s (k, loc, kind) VALUES (3, '" + PARIS + "', 'tower')");
        execute("INSERT INTO %s (k, kind) VALUES (4, 'city')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 50000"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_WITHIN(loc, 'POLYGON((2 48, 3 48, 3 49, 2 49, 2 48))')"), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + EVERYWHERE), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + EVERYWHERE + " AND kind = 'city'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, '" + UTRECHT + "') < 1 OR kind = 'tower'"), row(2), row(3));
        });
        assertInvalidMessage("does not support",
                             "SELECT k FROM %s WHERE loc = '" + AMSTERDAM + "'");
    }

    @Test
    public void testUpdatesInMemtableAndSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        createGeoIndex("");
        execute("INSERT INTO %s (k, loc) VALUES (1, '" + AMSTERDAM + "')");
        execute("INSERT INTO %s (k, loc) VALUES (2, '" + AMSTERDAM + "')");
        execute("INSERT INTO %s (k, loc) VALUES (3, '" + AMSTERDAM + "') USING TTL 1");
        execute("UPDATE %s SET loc = '" + PARIS + "' WHERE k = 1");
        flush();
        execute("UPDATE %s SET loc = '" + UTRECHT + "' WHERE k = 2");
        Thread.sleep(1500);

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 1000"));
            assertRows(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, '" + PARIS + "') < 1000"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, '" + UTRECHT + "') < 1000"), row(2));
        });
    }

    /**
     * The index has the same key for places that are less than about a centimeter apart.
     */
    @Test
    public void testNegationWithPlacesOfOneKey() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', kind text)");
        createGeoIndex("");
        createIndex("CREATE CUSTOM INDEX ON %s(kind) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, loc, kind) VALUES (1, 'POINT(1 1)', 'city')");
        execute("INSERT INTO %s (k, loc, kind) VALUES (2, 'POINT(1 1.000000001)', 'city')");
        execute("INSERT INTO %s (k, loc, kind) VALUES (3, 'POINT(1 1.01)', 'tower')");
        execute("INSERT INTO %s (k, kind) VALUES (4, 'city')");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (GEO_DISTANCE(loc, 'POINT(1 1)') <= 0)"), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (GEO_DISTANCE(loc, 'POINT(1 1)') <= 0) AND kind = 'city'"), row(2), row(4));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (GEO_WITHIN_BOX(loc, 'POINT(1 1)', 'POINT(1 1)')) AND GEO_DISTANCE(loc, 'POINT(1 1)') < 100"), row(2));
        });
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType' static, PRIMARY KEY (k, c))");
        createGeoIndex("");
        execute("INSERT INTO %s (k, c, loc) VALUES (1, 1, '" + AMSTERDAM + "')");
        execute("INSERT INTO %s (k, c) VALUES (1, 2)");
        execute("INSERT INTO %s (k, c, loc) VALUES (2, 1, '" + PARIS + "')");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT k, c FROM %s WHERE GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 1000"), row(1, 1), row(1, 2)));
        execute("INSERT INTO %s (k, c) VALUES (3, 1)");
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE NOT (GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 1000)"), row(2, 1), row(3, 1)));
        assertInvalidMessage("got longitude 200.0 and latitude 10.0", "UPDATE %s SET loc = 'POINT(200 10)' WHERE k = 1");
    }

    @Test
    public void testUnsupportedOptions()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        createGeoIndex("");
        assertInvalidIndex(StorageCompatibilityMode.NONE, "is a duplicate of existing index");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        for (String option : new String[]{ "index_analyzer", "query_analyzer", "case_sensitive", "bkd_postings_skip", "similarity_function" })
            assertInvalidIndex(StorageCompatibilityMode.NONE, "doesn't support the option " + option, " WITH OPTIONS = {'" + option + "': 'true'}");
    }

    @Test
    public void testPlannedWithAnotherIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', v int)");
        disableCompaction();
        String geo = createGeoIndex("");
        String other = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        int rows = 3000;
        Random random = new Random(8);
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (k, loc, v) VALUES (?, ?, ?)", i, GeoUtils.toPoint(4 + random.nextDouble(), 52 + random.nextDouble()), i);

        String small = "SELECT k FROM %s WHERE GEO_DISTANCE(loc, 'POINT(4.5 52.5)') < 3000";
        int found = execute(small).size();
        assertThat(found).isBetween(1, 30);
        beforeAndAfterFlush(() -> {
            assertThatPlanFor(small, found).hasEstimatedRowsCountBetween(found / 2.0, 3 * found);
            assertThatPlanFor("SELECT k FROM %s WHERE " + EVERYWHERE, rows).hasEstimatedRowsCountBetween(0.9 * rows, 1.1 * rows);
            assertThatPlanFor(small + " AND v < " + rows, found).uses(geo);
            assertThatPlanFor("SELECT k FROM %s WHERE " + EVERYWHERE + " AND v < 10", 10).uses(other);
        });
        assertThat(estimateFailures(getCurrentColumnFamilyStore())).isZero();
    }

    /**
     * A narrow box over many index pages, near a place with very many rows.
     */
    @Test
    public void testPlannedWithFrequentPlace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        disableCompaction();
        createGeoIndex("");
        Random random = new Random(144);
        int frequent = 10_000;
        for (int i = 0; i < 42_000 + frequent; i++)
        {
            ByteBuffer place = i < frequent
                               ? GeoUtils.toPoint(83, 25.1)
                               : GeoUtils.toPoint(1 + 83 * random.nextDouble(), 20 + 10 * random.nextDouble());
            execute("INSERT INTO %s (k, loc) VALUES (?, ?)", i, place);
        }
        flush();
        String narrow = "SELECT k FROM %s WHERE GEO_WITHIN_BOX(loc, 'POINT(0 25.09)', 'POINT(85 25.11)')";
        int found = execute(narrow).size();
        assertThat(found).isBetween(frequent, frequent + 200);
        assertThatPlanFor(narrow, found).hasEstimatedRowsCountBetween(0.5 * found, 1.5 * found);
    }

    @Test
    public void testPlacesThatAreNotOnTheEarth() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        execute("INSERT INTO %s (k, loc) VALUES (1, 'POINT(52.3731 95)')");
        execute("INSERT INTO %s (k, loc) VALUES (5, 'POINT M (4 52 7)')");
        flush();
        execute("INSERT INTO %s (k, loc) VALUES (2, 'POINT(200 10)')");
        execute("INSERT INTO %s (k, loc) VALUES (3, '" + AMSTERDAM + "')");
        createGeoIndex("");
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + EVERYWHERE), row(3), row(5)));

        assertInvalidMessage("with a longitude that isn't between -180 and 180 degrees or a latitude that isn't between -90 and 90: " +
                             "got longitude 52.3731 and latitude 104.8932",
                             "INSERT INTO %s (k, loc) VALUES (4, 'POINT(52.3731 104.8932)')");
        execute("UPDATE %s SET loc = '" + PARIS + "' WHERE k = 1");
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + EVERYWHERE), row(1), row(3), row(5)));
    }

    @Test
    public void testNullPredicates() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', v int)");
        // no place on the earth, so the index doesn't have it
        execute("INSERT INTO %s (k, loc) VALUES (0, 'POINT(0 95)')");
        flush();
        createGeoIndex("");
        execute("INSERT INTO %s (k, loc) VALUES (1, 'POINT(1 1)')");
        execute("INSERT INTO %s (k, v) VALUES (2, 2)");

        beforeAndAfterFlush(() -> {
            assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE loc IS NULL");
            assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE loc IS NOT NULL");
            assertRows(execute("SELECT k FROM %s WHERE loc IS NULL ALLOW FILTERING"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE loc IS NOT NULL ALLOW FILTERING"), row(0), row(1));
            assertRows(execute("SELECT k FROM %s WHERE " + EVERYWHERE + " AND v IS NULL ALLOW FILTERING"), row(1));
        });
    }

    @Test
    public void testUnsupportedColumns()
    {
        createTable("CREATE TABLE %s (k int, loc 'PointType', PRIMARY KEY (k, loc))");
        assertInvalidIndex(StorageCompatibilityMode.NONE, "needs a regular or static column of type 'PointType', 'LineStringType' or 'PolygonType', and loc is not one");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc set<'PointType'>)");
        assertInvalidIndex(StorageCompatibilityMode.NONE, "needs a regular or static column of type 'PointType', 'LineStringType' or 'PolygonType', and loc is not one");
    }

    @Test
    public void testCompatibilityMode()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        assertInvalidIndex(StorageCompatibilityMode.HCD_1,
                           "Cannot create a storage-attached index on the places or shapes of column loc while storage_compatibility_mode is HCD_1");
    }

    @Test
    public void testVersions() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, loc, v) VALUES (1, '" + AMSTERDAM + "', 1)");
        flush();
        assertInvalidIndex(StorageCompatibilityMode.NONE, StorageAttachedIndex.unsupportedByExistingVersionError(Version.GA, PointType.instance));

        // without older components, the table writes the version that the geo index needs, whatever the one selected
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', v int)");
        execute("INSERT INTO %s (k, loc, v) VALUES (1, '" + AMSTERDAM + "', 1)");
        createGeoIndex("");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT k FROM %s WHERE v = 1 AND " + EVERYWHERE), row(1)));
    }

    @Test
    public void testClientCreatingIndexUnderOlderVersion() throws Throwable
    {
        requireNetwork();
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            SAIUtil.setCurrentVersion(Version.GA);
            for (String type : new String[]{ "PointType", "LineStringType", "PolygonType" })
            {
                createTable("CREATE TABLE %s (k int PRIMARY KEY, loc '" + type + "')");
                executeNet(CREATE_INDEX);
                waitForTableIndexesQueryable();
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testPreparedAndPaged() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        createGeoIndex("");
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (k, loc) VALUES (?, geo_point(?, ?))", i, 4 + i / 1000.0, 52.0);

        ByteBuffer center = GeoUtils.toPoint(4, 52);
        beforeAndAfterFlush(() -> {
            assertThat(executeNetWithPaging("SELECT k FROM %s WHERE GEO_DISTANCE(loc, 'POINT(4 52)') < 3430", 7).all()).hasSize(51);
            assertThat(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, ?) < ?", center, 3430.0).size()).isEqualTo(51);
        });
    }
}
