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

package org.apache.cassandra.test.microbench;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.db.Digest;
import org.apache.cassandra.security.DefaultCryptoProvider;

/**
 * Feeds a read response digest the way a row of {@code cells} cells does, with the default crypto provider installed
 * as on a node.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = "-Xmx512M")
@State(Scope.Benchmark)
public class ReadDigestBench
{
    @Param({ "1", "10" })
    private int cells;

    private ByteBuffer key;
    private ByteBuffer value;

    @Setup
    public void setup() throws Exception
    {
        new DefaultCryptoProvider(Map.of()).install();
        Random random = new Random(42);
        byte[] bytes = new byte[16];
        random.nextBytes(bytes);
        key = ByteBuffer.wrap(bytes);
        bytes = new byte[100];
        random.nextBytes(bytes);
        value = ByteBuffer.allocateDirect(bytes.length);
        value.put(bytes).flip();
    }

    @Benchmark
    public byte[] readResponseDigest()
    {
        Digest digest = Digest.forReadResponse();
        digest.update(key).updateWithInt(1).updateWithLong(1L).updateWithBoolean(false);
        for (int i = 0; i < cells; i++)
        {
            digest.updateWithByte(i)
                  .updateWithLong(1_700_000_000_000_000L + i)
                  .updateWithLong(Long.MAX_VALUE)
                  .updateWithInt(0)
                  .update(value);
        }
        return digest.digest();
    }
}
