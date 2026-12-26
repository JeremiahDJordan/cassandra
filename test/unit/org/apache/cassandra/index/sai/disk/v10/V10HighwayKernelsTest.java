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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.index.sai.disk.v10.simd.V10BlockKernels;
import org.apache.cassandra.index.sai.disk.v10.simd.V10KernelProvider;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.service.StorageService;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies automatic fallback to {@link ScalarV10BlockKernels} when native Google Highway SIMD is disabled
 * or unavailable across all provider modes ({@code auto}, {@code ffm}, {@code jni}, {@code scalar}), asserts
 * bit-exact parity across every {@link V10BlockKernels} operation for both JNI and JDK 22+ Panama FFM, and
 * exercises end-to-end constant-delta ({@code bitWidth == 0}) posting decoding through {@link V10PostingList}.
 */
public class V10HighwayKernelsTest extends SaiRandomizedTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Test
    public void testFallbackWhenDisabledOrMissingPath()
    {
        for (String provider : new String[]{ V10KernelProvider.PROVIDER_AUTO,
                                             V10KernelProvider.PROVIDER_FFM,
                                             V10KernelProvider.PROVIDER_JNI,
                                             V10KernelProvider.PROVIDER_SCALAR })
        {
            V10BlockKernels disabled = V10KernelProvider.tryLoadNative(false, "/nonexistent/libcassandra_sai_ja_hwy.so", provider);
            assertSame(ScalarV10BlockKernels.INSTANCE, disabled);
            assertFalse(disabled.isNative());

            V10BlockKernels missing = V10KernelProvider.tryLoadNative(true, "/nonexistent/path/libcassandra_sai_ja_hwy.so", provider);
            assertSame(ScalarV10BlockKernels.INSTANCE, missing);
            assertFalse(missing.isNative());
        }

        V10BlockKernels forcedScalar = V10KernelProvider.tryLoadNative(true, CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PATH.getString(), V10KernelProvider.PROVIDER_SCALAR);
        assertSame(ScalarV10BlockKernels.INSTANCE, forcedScalar);

        V10BlockKernels unknown = V10KernelProvider.tryLoadNative(true, "", "unknown-provider");
        assertSame(ScalarV10BlockKernels.INSTANCE, unknown);

        V10BlockKernels active = V10KernelProvider.kernels();
        assertNotNull(active);
        assertNotNull(active.name());
    }

    @Test
    public void testNativeHighwayJniParityAllKernels() throws IOException
    {
        V10BlockKernels jni = V10KernelProvider.tryLoadNative(true,
                                                              CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PATH.getString(),
                                                              V10KernelProvider.PROVIDER_JNI);
        Assume.assumeTrue("Native Highway JNI shared library not available in this test environment", jni.isNative());
        assertTrue(jni.name().startsWith("highway-jni-"));
        assertKernelParityAgainstScalar(jni);
        assertEndToEndConstantDeltaPostings(jni);
    }

    @Test
    public void testNativeHighwayFfmParityAllKernels() throws IOException
    {
        V10BlockKernels ffm = V10KernelProvider.tryLoadNative(true,
                                                              CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PATH.getString(),
                                                              V10KernelProvider.PROVIDER_FFM);
        Assume.assumeTrue("Native Highway FFM provider not available in this test environment", ffm.isNative());
        assertTrue(ffm.name().startsWith("highway-ffm-"));
        assertKernelParityAgainstScalar(ffm);
        assertEndToEndConstantDeltaPostings(ffm);

        // On JDK 22+ with native access granted, auto mode prefers FFM over JNI.
        V10BlockKernels auto = V10KernelProvider.tryLoadNative(true,
                                                               CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PATH.getString(),
                                                               V10KernelProvider.PROVIDER_AUTO);
        assertTrue("Expected auto mode on JDK 22+ to select FFM, got " + auto.name(), auto.name().startsWith("highway-ffm-"));
    }

    private void assertEndToEndConstantDeltaPostings(V10BlockKernels hwy) throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("hwy_bw0_" + hwy.name().replace('-', '_'), UTF8Type.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        // 300 consecutive rows (two full bw==0 BP128 blocks + tail) and 256 stride-2 rows (two bw==0 BP128 blocks).
        int[] consec = new int[300];
        int[] consecFreqs = new int[300];
        for (int i = 0; i < consec.length; i++)
        {
            consec[i] = 50 + i;
            consecFreqs[i] = 1 + (i % 7);
        }

        int[] stride2 = new int[256];
        int[] stride2Freqs = new int[256];
        Arrays.fill(stride2Freqs, 1);
        for (int i = 0; i < stride2.length; i++)
            stride2[i] = 10_000 + i * 2;

        long offConsec;
        long offStride2;
        try (V10PostingsWriter writer = new V10PostingsWriter(writeComponents, true))
        {
            offConsec = writer.write(consec, consecFreqs, consec.length);
            offStride2 = writer.write(stride2, stride2Freqs, stride2.length);
            writer.complete();
        }
        writeComponents.markComplete();

        IndexComponents.ForRead readComponents = descriptor.perIndexComponents(context);
        V10BlockKernels prev = V10KernelProvider.setOverride(hwy);
        try (FileHandle handle = readComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle())
        {
            try (V10PostingList list = V10PostingList.openExternal(handle, offConsec, true, null))
            {
                assertEquals(consec.length, list.size());
                for (int i = 0; i < consec.length; i++)
                {
                    assertEquals(hwy.name() + " consec row " + i, consec[i], list.nextPosting());
                    assertEquals(hwy.name() + " consec freq " + i, consecFreqs[i], list.frequency());
                }
                assertEquals(PostingList.END_OF_STREAM, list.nextPosting());
            }

            try (V10PostingList list = V10PostingList.openExternal(handle, offStride2, false, null))
            {
                assertEquals(stride2.length, list.size());
                for (int i = 0; i < stride2.length; i++)
                    assertEquals(hwy.name() + " stride2 row " + i, stride2[i], list.nextPosting());
                assertEquals(PostingList.END_OF_STREAM, list.nextPosting());
            }
        }
        finally
        {
            V10KernelProvider.setOverride(prev);
        }
    }

    private static void assertKernelParityAgainstScalar(V10BlockKernels hwy)
    {
        V10BlockKernels scalar = V10KernelProvider.scalar();
        Random rng = new Random(0x5A1A10L);

        // 1. BP128 unpack and delta unpack across all bit widths 0..32 (heap, direct LE/BE, read-only, sliced, positioned, unaligned)
        int[] raw = new int[128];
        int[] outS = new int[128];
        int[] outH = new int[128];
        byte[] packed = new byte[512 + 32];
        ByteBuffer directLe = ByteBuffer.allocateDirect(512 + 32).order(ByteOrder.LITTLE_ENDIAN);
        ByteBuffer directBe = ByteBuffer.allocateDirect(512 + 32).order(ByteOrder.BIG_ENDIAN);
        ByteBuffer directOuter = ByteBuffer.allocateDirect(512 + 64).order(ByteOrder.LITTLE_ENDIAN);
        directOuter.position(16);
        ByteBuffer directSlice = directOuter.slice().order(ByteOrder.LITTLE_ENDIAN);

        // Null src with bitWidth == 0 must succeed identically to scalar without NPE.
        scalar.unpackBp128(null, 0, 0, 17, outS);
        hwy.unpackBp128(null, 0, 0, 17, outH);
        assertArrayEquals(hwy.name() + " unpackBp128 null bw=0", outS, outH);

        scalar.unpackBp128Delta(null, 0, 0, 1000, 3, outS);
        hwy.unpackBp128Delta(null, 0, 0, 1000, 3, outH);
        assertArrayEquals(hwy.name() + " unpackBp128Delta null bw=0", outS, outH);

        scalar.unpackBp128Direct(null, 0, 0, 29, outS);
        hwy.unpackBp128Direct(null, 0, 0, 29, outH);
        assertArrayEquals(hwy.name() + " unpackBp128Direct null bw=0", outS, outH);

        scalar.unpackBp128DeltaDirect(null, 0, 0, 2000, 5, outS);
        hwy.unpackBp128DeltaDirect(null, 0, 0, 2000, 5, outH);
        assertArrayEquals(hwy.name() + " unpackBp128DeltaDirect null bw=0", outS, outH);

        for (int bw = 0; bw <= 32; bw++)
        {
            long mask = bw == 32 ? 0xFFFFFFFFL : (1L << bw) - 1L;
            for (int i = 0; i < 128; i++)
                raw[i] = bw == 0 ? 0 : (int) (rng.nextLong() & mask);

            int off = bw % 17;
            ScalarV10BlockKernels.packBp128(raw, bw, packed, off);
            directLe.clear();
            directLe.put(packed);
            directLe.position(5); // Verify absolute srcOff ignores buffer position
            ByteBuffer directReadOnly = directLe.asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN);
            directBe.clear();
            directBe.put(packed);
            directSlice.clear();
            directSlice.put(packed);

            int baseVal = rng.nextInt();
            int firstRow = rng.nextInt(1_000_000);
            int baseDelta = 1 + rng.nextInt(7);

            scalar.unpackBp128(packed, off, bw, baseVal, outS);
            hwy.unpackBp128(packed, off, bw, baseVal, outH);
            assertArrayEquals(hwy.name() + " unpackBp128 bw=" + bw, outS, outH);

            scalar.unpackBp128Direct(directLe, off, bw, baseVal, outS);
            hwy.unpackBp128Direct(directLe, off, bw, baseVal, outH);
            assertArrayEquals(hwy.name() + " unpackBp128Direct LE bw=" + bw, outS, outH);

            scalar.unpackBp128Direct(directReadOnly, off, bw, baseVal, outS);
            hwy.unpackBp128Direct(directReadOnly, off, bw, baseVal, outH);
            assertArrayEquals(hwy.name() + " unpackBp128Direct RO bw=" + bw, outS, outH);

            scalar.unpackBp128Direct(directBe, off, bw, baseVal, outS);
            hwy.unpackBp128Direct(directBe, off, bw, baseVal, outH);
            assertArrayEquals(hwy.name() + " unpackBp128Direct BE bw=" + bw, outS, outH);

            scalar.unpackBp128Direct(directSlice, off, bw, baseVal, outS);
            hwy.unpackBp128Direct(directSlice, off, bw, baseVal, outH);
            assertArrayEquals(hwy.name() + " unpackBp128Direct slice bw=" + bw, outS, outH);

            scalar.unpackBp128Delta(packed, off, bw, firstRow, baseDelta, outS);
            hwy.unpackBp128Delta(packed, off, bw, firstRow, baseDelta, outH);
            assertArrayEquals(hwy.name() + " unpackBp128Delta bw=" + bw, outS, outH);

            scalar.unpackBp128DeltaDirect(directLe, off, bw, firstRow, baseDelta, outS);
            hwy.unpackBp128DeltaDirect(directLe, off, bw, firstRow, baseDelta, outH);
            assertArrayEquals(hwy.name() + " unpackBp128DeltaDirect bw=" + bw, outS, outH);

            scalar.unpackBp128DeltaDirect(directReadOnly, off, bw, firstRow, baseDelta, outS);
            hwy.unpackBp128DeltaDirect(directReadOnly, off, bw, firstRow, baseDelta, outH);
            assertArrayEquals(hwy.name() + " unpackBp128DeltaDirect RO bw=" + bw, outS, outH);

            scalar.unpackBp128DeltaDirect(directSlice, off, bw, firstRow, baseDelta, outS);
            hwy.unpackBp128DeltaDirect(directSlice, off, bw, firstRow, baseDelta, outH);
            assertArrayEquals(hwy.name() + " unpackBp128DeltaDirect slice bw=" + bw, outS, outH);
        }

        // Direct ByteBuffer bounds checks must honor limit() < capacity(), not capacity().
        ByteBuffer partial = ByteBuffer.allocateDirect(256).order(ByteOrder.LITTLE_ENDIAN);
        ScalarV10BlockKernels.packBp128(raw, 4, packed, 0);
        partial.put(packed, 0, 64);
        partial.flip(); // limit == 64, capacity == 256
        scalar.unpackBp128Direct(partial, 0, 4, 3, outS);
        hwy.unpackBp128Direct(partial, 0, 4, 3, outH);
        assertArrayEquals(hwy.name() + " partial limit exact", outS, outH);
        try
        {
            hwy.unpackBp128Direct(partial, 1, 4, 3, outH);
            fail("Expected ArrayIndexOutOfBoundsException reading past direct ByteBuffer limit()");
        }
        catch (ArrayIndexOutOfBoundsException expected)
        {
            // expected
        }
        try
        {
            hwy.unpackBp128DeltaDirect(partial, 1, 4, 10, 1, outH);
            fail("Expected ArrayIndexOutOfBoundsException reading past direct ByteBuffer limit()");
        }
        catch (ArrayIndexOutOfBoundsException expected)
        {
            // expected
        }
    }
}
