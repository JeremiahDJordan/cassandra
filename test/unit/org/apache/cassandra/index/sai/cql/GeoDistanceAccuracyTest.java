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

package org.apache.cassandra.index.sai.cql;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.vector.CompactionGraph;
import org.apache.cassandra.utils.Pair;
import org.apache.lucene.geo.GeoUtils;
import org.apache.lucene.util.SloppyMath;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertTrue;

public class GeoDistanceAccuracyTest extends VectorTester
{
    private static final Logger logger = LoggerFactory.getLogger(GeoDistanceAccuracyTest.class.getName());

    // Number represents the number of results that are within the search radius divided by the number of expected results
    // Note that this recall number is just for random vectors in a box around NYC. These vectors might not
    // be representative of real data, so this test mostly serves to verify the status quo.
    private final static float MIN_EXPECTED_RECALL = 0.85f;

    // Number represents the percent of actual results that are incorrect (i.e. outside the search radius)
    private final static float MAX_EXPECTED_FALSE_POSITIVE_RATE = 0.0001f;

    @Test
    public void testRandomVectorsAgainstHaversineDistance()
    {
        createTable("CREATE TABLE %s (pk int, val vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        int numVectors = 20000;
        var vectors = IntStream.range(0, numVectors).mapToObj(s -> Pair.create(s, createRandomNYCVector())).collect(Collectors.toList());

        // Insert the vectors
        for (var vector : vectors)
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", vector.left, vector(vector.right));

        double recallRate = 0;
        double falsePositiveRate = 0;
        int queryCount = 100;
        for (int i = 0; i < queryCount; i++)
        {
            var searchVector = createRandomNYCVector();
            // Pick a random distance between 1km and 10km
            var distanceInMeters = getRandom().nextIntBetween(1000, 10000);
            // Get the "correct" results using the great circle distance or the haversine formula
            var closeVectors = vectors.stream()
                                      .filter(v -> isWithinDistance(v.right, searchVector, distanceInMeters))
                                      .collect(Collectors.toList());

            var results = execute("SELECT pk FROM %s WHERE GEO_DISTANCE(val, ?) < " + distanceInMeters, vector(searchVector));

            // Get the collection of expected rows. This uses a more expensive and more correct haversine distance
            // formula, which is why we calculate the false-positive ratio as well.
            var expected = closeVectors.stream().map(v -> v.left).collect(Collectors.toSet());
            var actual = results.stream().map(r -> r.getInt("pk")).collect(Collectors.toSet());
            var incorrectMatches = actual.stream().filter(pk -> !expected.contains(pk)).count();
            var correctMatches = actual.size() - incorrectMatches;

            if (!expected.isEmpty())
                recallRate += correctMatches / (double) expected.size();
            else if (actual.isEmpty())
                // We expected none (recall was empty) and we got none, so that is 100% recall. If we got some,
                // recall is 0%, which is a no-op here.
                recallRate += 1;

            // If actual is empty, then we have no false positives, so this is a no-op.
            if (!actual.isEmpty())
                falsePositiveRate += incorrectMatches / (double) actual.size();
        }
        double observedRecall = recallRate / queryCount;
        double observedFalsePositiveAccuracy = falsePositiveRate / queryCount;
        logger.info("Observed recall rate: {}", observedRecall);
        logger.info("Observed false positive rate: {}", observedFalsePositiveAccuracy);
        assertTrue("Recall should be greater than " + MIN_EXPECTED_RECALL + " but found " + observedRecall,
                   observedRecall > MIN_EXPECTED_RECALL);
        assertTrue("False positive rate should be less than " + MAX_EXPECTED_FALSE_POSITIVE_RATE + " but found " + observedFalsePositiveAccuracy,
                   observedFalsePositiveAccuracy < MAX_EXPECTED_FALSE_POSITIVE_RATE);
    }

    @Test
    public void testSmallDistancesAfterFlush()
    {
        createTable("CREATE TABLE %s (pk int, val vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        setMaxBruteForceRows(0);

        List<float[]> vectors = IntStream.range(0, 5000).mapToObj(i -> createRandomNYCVector()).collect(Collectors.toList());
        insertVectors(vectors);
        flush();

        assertThat(recallAroundVectors(vectors, 150, 200)).isGreaterThan(0.95);
    }

    @Test
    public void testDenseAreasAfterCompaction()
    {
        createTable("CREATE TABLE %s (pk int, val vector<float, 2>, PRIMARY KEY(pk))");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        setMaxBruteForceRows(0);

        // Most points are in three cities, the others anywhere
        List<float[]> vectors = IntStream.range(0, 40000).mapToObj(i -> {
            if (i % 10 == 0)
                return new float[]{ getRandom().nextFloatBetween(-60, 60), getRandom().nextFloatBetween(-150, 150) };
            return new float[]{ 40 * (i % 3) + getRandom().nextFloatBetween(-1, 1) / 10, getRandom().nextFloatBetween(-1, 1) / 10 };
        }).collect(Collectors.toList());
        insertVectors(vectors);
        flush();

        int savedTrainingSize = CompactionGraph.PQ_TRAINING_SIZE;
        CompactionGraph.PQ_TRAINING_SIZE = vectors.size() / 2;
        try
        {
            compact();
        }
        finally
        {
            CompactionGraph.PQ_TRAINING_SIZE = savedTrainingSize;
        }

        assertThat(recallAroundVectors(vectors, 1000, 50)).isGreaterThan(0.95);
    }

    private void insertVectors(List<float[]> vectors)
    {
        for (int pk = 0; pk < vectors.size(); pk++)
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", pk, vector(vectors.get(pk)));
    }

    // The searches are around stored vectors, so that each has a result
    private double recallAroundVectors(List<float[]> vectors, int distanceInMeters, int searches)
    {
        long expected = 0;
        long actual = 0;
        for (int i = 0; i < searches; i++)
        {
            float[] searchVector = vectors.get(getRandom().nextIntBetween(0, vectors.size() - 1));
            expected += vectors.stream().filter(v -> isWithinDistance(v, searchVector, distanceInMeters)).count();
            actual += execute("SELECT pk FROM %s WHERE GEO_DISTANCE(val, ?) < " + distanceInMeters, vector(searchVector)).size();
        }
        return actual / (double) expected;
    }

    @Test
    public void haversineBenchmark()
    {
        // Run 1 million iterations of each, timed in batches, and compare the fastest batch of each algorithm, so that
        // a preemption on a busy host doesn't decide the result.
        int batches = 100;
        int batchSize = 10000;
        float[] coordinates = new float[batchSize * 4];
        long bestStrictNanos = Long.MAX_VALUE;
        long bestSloppyNanos = Long.MAX_VALUE;
        double sink = 0; // consume the results so the JIT cannot drop the calls
        for (int batch = 0; batch < batches; batch++)
        {
            // search latitude and longitude, then point latitude and longitude
            for (int i = 0; i < coordinates.length; i += 4)
            {
                coordinates[i] = SAITester.getRandom().nextFloatBetween(-90, 90);
                coordinates[i + 1] = SAITester.getRandom().nextFloatBetween(-180, 180);
                coordinates[i + 2] = SAITester.getRandom().nextFloatBetween(-90, 90);
                coordinates[i + 3] = SAITester.getRandom().nextFloatBetween(-180, 180);
            }

            // Get the haversine distance using a strict algorithm
            long nowStrict = System.nanoTime();
            for (int i = 0; i < coordinates.length; i += 4)
                sink += GeoDistanceAccuracyTest.strictHaversineDistance(coordinates[i], coordinates[i + 1], coordinates[i + 2], coordinates[i + 3]);
            bestStrictNanos = Math.min(bestStrictNanos, System.nanoTime() - nowStrict);

            // Calculate the sloppy distance (the one used in the code)
            long nowSloppy = System.nanoTime();
            for (int i = 0; i < coordinates.length; i += 4)
                sink += SloppyMath.haversinMeters(coordinates[i], coordinates[i + 1], coordinates[i + 2], coordinates[i + 3]);
            bestSloppyNanos = Math.min(bestSloppyNanos, System.nanoTime() - nowSloppy);
        }

        double strictHaversineAverage = (double) bestStrictNanos / batchSize;
        double sloppyHaversineAverage = (double) bestSloppyNanos / batchSize;
        logger.info("Average duration for strict haversine (fastest batch): " + strictHaversineAverage);
        logger.info("Average duration for sloppy haversine (fastest batch): " + sloppyHaversineAverage);
        logger.debug("Sum of distances: {}", sink);
        assertTrue("Sloppy haversine distance should be at least as fast as strict haversine distance.",
                   sloppyHaversineAverage <= strictHaversineAverage);
    }

    public static boolean isWithinDistance(float[] vector, float[] searchVector, float distanceInMeters)
    {
        return strictHaversineDistance(vector[0], vector[1], searchVector[0], searchVector[1]) < distanceInMeters;
    }

    private float[] createRandomNYCVector()
    {
        // Approximate bounding box for contiguous NYC locations
        var lat = getRandom().nextFloatBetween(39, 41);
        var lon = getRandom().nextFloatBetween(-74, -72);
        return new float[] {lat, lon};
    }

    // In the production code, we use a haversine distance formula from lucene, which prioritizes speed over some
    // accuracy. This is the strict formula.
    private static double strictHaversineDistance(float lat1, float lon1, float lat2, float lon2)
    {
        // This implementation is based on information from https://www.movable-type.co.uk/scripts/latlong.html
        double phi1 = lat1 * Math.PI/180; // phi, lambda in radians
        double phi2 = lat2 * Math.PI/180;
        double deltaPhi = (lat2 - lat1) * Math.PI/180;
        double deltaLambda = (lon2 - lon1) * Math.PI/180;

        double a = Math.sin(deltaPhi / 2.0) * Math.sin(deltaPhi / 2.0) +
                   Math.cos(phi1) * Math.cos(phi2) *
                   Math.sin(deltaLambda / 2.0) * Math.sin(deltaLambda / 2.0);
        double c = 2.0 * Math.atan2(Math.sqrt(a), Math.sqrt(1.0 - a));

        return GeoUtils.EARTH_MEAN_RADIUS_METERS * c; // in meters
    }
}
