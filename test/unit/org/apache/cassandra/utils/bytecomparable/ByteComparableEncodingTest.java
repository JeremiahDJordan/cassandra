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

package org.apache.cassandra.utils.bytecomparable;

import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;

import static org.junit.Assert.assertEquals;

/// The bytes of the [ByteComparable.Version#OSS50] encoding, which clients decode from trie responses.
public class ByteComparableEncodingTest
{
    @Test
    public void testOss50Encoding()
    {
        assertEncoding("80000000", Int32Type.instance, 0);
        assertEncoding("7fffffff", Int32Type.instance, -1);
        assertEncoding("80000001", Int32Type.instance, 1);
        assertEncoding("80", LongType.instance, 0L);
        assertEncoding("7f", LongType.instance, -1L);
        assertEncoding("ff060a24181e4000", LongType.instance, 1_700_000_000_000_000L);
        assertEncoding("ff01000000000000", LongType.instance, 1L << 48);
        assertEncoding("ff8100000000000000", LongType.instance, 1L << 56);
        assertEncoding("00", UTF8Type.instance, "");
        assertEncoding("6100", UTF8Type.instance, "a");
        assertEncoding("6100ff6200", UTF8Type.instance, "a\0b");
        assertEncoding("00", BooleanType.instance, false);
        assertEncoding("01", BooleanType.instance, true);

        ClusteringComparator comparator = new ClusteringComparator(Int32Type.instance, ReversedType.getInstance(UTF8Type.instance));
        Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(1), UTF8Type.instance.decompose("z"));
        assertEquals("40800000014085ff38", comparator.asByteComparable(clustering).byteComparableAsString(ByteComparable.Version.OSS50));
    }

    private static <T> void assertEncoding(String expected, AbstractType<T> type, T value)
    {
        ByteComparable encoded = version -> type.asComparableBytes(type.decompose(value), version);
        assertEquals(expected, encoded.byteComparableAsString(ByteComparable.Version.OSS50));
    }
}
