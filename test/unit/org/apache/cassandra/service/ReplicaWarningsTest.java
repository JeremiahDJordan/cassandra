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

package org.apache.cassandra.service;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.service.ReplicaWarnings.MAX_ENCODED_BYTES;
import static org.apache.cassandra.service.ReplicaWarnings.MAX_WARNINGS;
import static org.apache.cassandra.service.ReplicaWarnings.MAX_WARNING_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class ReplicaWarningsTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
    }

    @Test
    public void testCaptureLimit()
    {
        Object previous = ReplicaWarnings.capture();
        try
        {
            for (int i = 0; i < MAX_WARNINGS + 5; i++)
            {
                ReplicaWarnings.add("w" + i);
                ReplicaWarnings.add("w" + i);
            }
            List<String> warnings = ReplicaWarnings.drain();
            assertThat(warnings).hasSize(MAX_WARNINGS);
            assertEquals("w0", warnings.get(0));
            assertEquals("w" + (MAX_WARNINGS - 1), warnings.get(MAX_WARNINGS - 1));
        }
        finally
        {
            ReplicaWarnings.restore(previous);
        }
    }

    @Test
    public void testTruncation()
    {
        String ascii = "a".repeat(MAX_WARNING_BYTES);
        assertEquals(ascii, ReplicaWarnings.truncate(ascii));
        assertEquals(ascii, ReplicaWarnings.truncate(ascii + "b"));

        // 2-byte characters: the last one would end past the limit
        String twoBytes = "a" + "é".repeat(MAX_WARNING_BYTES / 2);
        assertEquals("a" + "é".repeat(MAX_WARNING_BYTES / 2 - 1), ReplicaWarnings.truncate(twoBytes));

        // a surrogate pair (4 bytes) is never split
        String pairs = "ab" + "😀".repeat(MAX_WARNING_BYTES / 4);
        String truncated = ReplicaWarnings.truncate(pairs);
        assertEquals("ab" + "😀".repeat(MAX_WARNING_BYTES / 4 - 1), truncated);
        assertThat(truncated.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(MAX_WARNING_BYTES);

        // the truncated text is what's captured, so its duplicates are dropped
        Object previous = ReplicaWarnings.capture();
        try
        {
            ReplicaWarnings.add(pairs);
            ReplicaWarnings.add(pairs + "x");
            assertEquals(Collections.singletonList(truncated), ReplicaWarnings.drain());
        }
        finally
        {
            ReplicaWarnings.restore(previous);
        }
    }

    @Test
    public void testEncodeDecode()
    {
        List<String> warnings = Arrays.asList("a", "", "é😀", "b".repeat(MAX_WARNING_BYTES));
        assertEquals(warnings, ReplicaWarnings.decode(ReplicaWarnings.encode(warnings)));

        List<String> max = new ArrayList<>();
        for (int i = 0; i < MAX_WARNINGS; i++)
            max.add("w" + i);
        assertEquals(max, ReplicaWarnings.decode(ReplicaWarnings.encode(max)));
    }

    @Test
    public void testEncodedSizeLimit()
    {
        List<String> warnings = new ArrayList<>();
        for (int i = 0; i < MAX_WARNINGS; i++)
            warnings.add(String.format("%02d", i) + "x".repeat(MAX_WARNING_BYTES - 2));

        // 3 warnings of the max size fit, with their lengths and count
        byte[] encoded = ReplicaWarnings.encode(warnings);
        assertThat(encoded.length).isLessThanOrEqualTo(MAX_ENCODED_BYTES);
        assertEquals(warnings.subList(0, 3), ReplicaWarnings.decode(encoded));

        // the warnings after one that doesn't fit aren't sent either
        List<String> tooLarge = Arrays.asList("x".repeat(MAX_ENCODED_BYTES), "a");
        assertNull(ReplicaWarnings.encode(tooLarge));
    }

    @Test
    public void testDecodeMalformed()
    {
        // count 0
        assertNull(ReplicaWarnings.decode(new byte[]{ 0 }));
        // empty, and truncated vint
        assertNull(ReplicaWarnings.decode(new byte[0]));
        assertNull(ReplicaWarnings.decode(new byte[]{ (byte) 0x80 }));
        // count out of the range of an int
        assertNull(ReplicaWarnings.decode(vint(Integer.MAX_VALUE + 1L)));
        assertNull(ReplicaWarnings.decode(vint(-1L)));
        // a length over the max, or over the remaining bytes
        assertNull(ReplicaWarnings.decode(concat(vint(1), vint(MAX_WARNING_BYTES + 1), new byte[MAX_WARNING_BYTES + 1])));
        assertNull(ReplicaWarnings.decode(concat(vint(1), vint(-1L))));
        assertNull(ReplicaWarnings.decode(concat(vint(1), vint(3), new byte[]{ 'a', 'b' })));
        // invalid UTF-8
        assertNull(ReplicaWarnings.decode(concat(vint(1), vint(2), new byte[]{ (byte) 0xc3, 'a' })));
        // trailing bytes
        assertNull(ReplicaWarnings.decode(concat(ReplicaWarnings.encode(Collections.singletonList("a")), new byte[]{ 0 })));
        // fewer entries than counted
        assertNull(ReplicaWarnings.decode(withCount(2, ReplicaWarnings.encode(Collections.singletonList("a")))));
    }

    private static byte[] vint(long value)
    {
        ByteBuffer buffer = ByteBuffer.allocate(VIntCoding.computeUnsignedVIntSize(value));
        VIntCoding.writeUnsignedVInt(value, buffer);
        return buffer.array();
    }

    private static byte[] concat(byte[]... arrays)
    {
        ByteBuffer buffer = ByteBuffer.allocate(Arrays.stream(arrays).mapToInt(a -> a.length).sum());
        for (byte[] array : arrays)
            buffer.put(array);
        return buffer.array();
    }

    // the encoded warnings with the given count instead of their own
    private static byte[] withCount(int count, byte[] encoded)
    {
        ByteBuffer buffer = ByteBuffer.wrap(encoded);
        int countSize = VIntCoding.computeUnsignedVIntSize(buffer, 0);
        return concat(vint(count), Arrays.copyOfRange(encoded, countSize, encoded.length));
    }
}
