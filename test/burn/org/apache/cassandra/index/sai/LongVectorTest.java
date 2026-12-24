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

import static org.assertj.core.api.Assertions.assertThat;

public class LongVectorTest extends LongVectorTester
{
    @Test
    public void testConcurrentReadsWritesDeletes() throws ExecutionException, InterruptedException
    {
        testConcurrentOps(i -> {
            var R = ThreadLocalRandom.current();
            var v = randomVectorBoxed(dimension);
            if (R.nextDouble() < 0.2 || keysInserted.isEmpty())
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
    public void testConcurrentReadsWrites() throws ExecutionException, InterruptedException
    {
        testConcurrentOps(i -> {
            var R = ThreadLocalRandom.current();
            var v = randomVectorBoxed(dimension);
            if (R.nextDouble() < 0.1 || keysInserted.isEmpty())
            {
                execute("INSERT INTO %s (key, value) VALUES (?, ?)", i, v);
                keysInserted.add(i);
            } else if (R.nextDouble() < 0.5) {
                var key = keysInserted.getRandom();
                var results = execute("SELECT * FROM %s WHERE key = ? ORDER BY value ANN OF ? LIMIT ?", key, v, R.nextInt(1, 100));
                assertThat(results).hasSize(1);
            } else {
                var results = execute("SELECT * FROM %s ORDER BY value ANN OF ? LIMIT ?", v, R.nextInt(1, 100));
                assertThat(results).hasSizeGreaterThan(0); // VSTODO can we make a stronger assertion?
            }
        });
    }
}
