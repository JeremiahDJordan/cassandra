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

package org.apache.cassandra.index.sai;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;

import org.junit.Test;

public class LongVectorWritesTest extends LongVectorTester
{
    // like LongVectorTest#testConcurrentReadsWritesDeletes, but generates multiple rows w/ the same vector, and
    // the sub-op weights are biased more towards doing additional inserts
    @Test
    public void testMultiplePostings() throws ExecutionException, InterruptedException
    {
        testConcurrentOps(i -> {
            var R = ThreadLocalRandom.current();
            var v = sequentiallyDuplicateVector(i, dimension);
            if (R.nextDouble() < 0.8 || keysInserted.isEmpty())
            {
                execute("INSERT INTO %s (key, value) VALUES (?, ?)", i, v);
                keysInserted.add(i);
            } else if (R.nextDouble() < 0.1) {
                var key = keysInserted.getRandom();
                execute("DELETE FROM %s WHERE key = ?", key);
            } else if (R.nextDouble() < 0.5) {
                var key = keysInserted.getRandom();
                execute("SELECT * FROM %s WHERE key = ? ORDER BY value ANN OF ? LIMIT ?", key, v, R.nextInt(1, 100));
            } else {
                execute("SELECT * FROM %s ORDER BY value ANN OF ? LIMIT ?", v, R.nextInt(1, 100));
            }
        });
    }

    @Test
    public void testConcurrentWrites() throws ExecutionException, InterruptedException
    {
        testConcurrentOps(i -> {
            var v = randomVectorBoxed(dimension);
            execute("INSERT INTO %s (key, value) VALUES (?, ?)", i, v);
        });
    }

    /**
     * @return a normalized vector with the given dimension, where each vector from 0 .. N-1 is the same,
     * N .. 2N-1 is the same, etc., where N is the number of cores.
     */
    private Vector<Float> sequentiallyDuplicateVector(int i, int dimension)
    {
        int j = 1 + i / Runtime.getRuntime().availableProcessors();
        var vector = new float[dimension];
        outer:
        while (true)
        {
            for (int k = 0; k < dimension; k++)
            {
                vector[k] += 1.0f;
                if (j-- <= 0)
                    break outer;
            }
        }
        normalize(vector);
        return vector(vector);
    }
}
