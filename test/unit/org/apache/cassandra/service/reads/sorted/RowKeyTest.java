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
package org.apache.cassandra.service.reads.sorted;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class RowKeyTest
{
    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static DecoratedKey partition(String key)
    {
        return Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes(key));
    }

    private static void assertSameRow(ClusteringComparator comparator, ByteBuffer one, ByteBuffer other)
    {
        assertThat(one).isNotEqualTo(other);
        RowKey left = RowKey.of(partition("a"), Clustering.make(one), comparator);
        RowKey right = RowKey.of(partition("a"), Clustering.make(other), comparator);
        assertThat(left).isEqualTo(right).hasSameHashCodeAs(right).isEqualByComparingTo(right);
        assertThat(comparator.compare(left.clustering(comparator), Clustering.make(other))).isZero();
    }

    @Test
    public void testEqualClusteringsInDifferentForms()
    {
        assertSameRow(new ClusteringComparator(DecimalType.instance), DecimalType.instance.decompose(new BigDecimal("1.1")), DecimalType.instance.decompose(new BigDecimal("1.10")));
        assertSameRow(new ClusteringComparator(IntegerType.instance), IntegerType.instance.decompose(BigInteger.ONE), ByteBuffer.wrap(new byte[]{ 0, 0, 1 }));
        // these are two partitions
        assertThat(RowKey.of(Murmur3Partitioner.instance.decorateKey(DecimalType.instance.decompose(new BigDecimal("1.1")))))
                  .isNotEqualTo(RowKey.of(Murmur3Partitioner.instance.decorateKey(DecimalType.instance.decompose(new BigDecimal("1.10")))));
    }

    @Test
    public void testOrder()
    {
        ClusteringComparator comparator = new ClusteringComparator(UTF8Type.instance, ReversedType.getInstance(Int32Type.instance));
        Random random = new Random(1);
        List<Clustering<?>> clusterings = new ArrayList<>();
        for (int i = 0; i < 200; i++)
            clusterings.add(Clustering.make(UTF8Type.instance.decompose("d" + random.nextInt(9) + (random.nextBoolean() ? "\u0000" : "")), Int32Type.instance.decompose(random.nextInt(7) - 3)));
        for (Clustering<?> left : clusterings)
        {
            RowKey key = RowKey.of(partition("a"), left, comparator);
            assertThat(key.clustering(comparator)).isEqualTo(left);
            for (Clustering<?> right : clusterings)
            {
                RowKey other = RowKey.of(partition("a"), right, comparator);
                assertThat(Integer.signum(key.compareTo(other))).isEqualTo(Integer.signum(comparator.compare(left, right)));
                assertThat(key.equals(other)).isEqualTo(left.equals(right));
            }
        }
    }

    @Test
    public void testPartitions()
    {
        ClusteringComparator comparator = new ClusteringComparator(Int32Type.instance);
        Set<RowKey> keys = new TreeSet<>();
        List<DecoratedKey> partitions = new ArrayList<>(List.of(partition("a"), partition("b"), partition("c")));
        for (DecoratedKey partition : partitions)
        {
            for (int i = 2; i >= 0; i--)
                keys.add(RowKey.of(partition, Clustering.make(Int32Type.instance.decompose(i)), comparator));
        }
        Collections.sort(partitions);
        List<RowKey> expected = new ArrayList<>();
        for (DecoratedKey partition : partitions)
        {
            for (int i = 0; i < 3; i++)
                expected.add(RowKey.of(partition, Clustering.make(Int32Type.instance.decompose(i)), comparator));
        }
        assertThat(keys).containsExactlyElementsOf(expected);

        RowKey withoutClustering = RowKey.of(partition("a"), Clustering.EMPTY, new ClusteringComparator());
        assertThat(withoutClustering).isEqualTo(RowKey.of(partition("a"))).isNotEqualTo(RowKey.of(partition("b")));
        assertThat(withoutClustering.clustering(new ClusteringComparator())).isSameAs(Clustering.EMPTY);
    }

    @Test
    public void testBytesOfClusterings()
    {
        ClusteringComparator comparator = new ClusteringComparator(DecimalType.instance, UTF8Type.instance);
        Clustering<?> clustering = Clustering.make(DecimalType.instance.decompose(new BigDecimal("-12.5")), UTF8Type.instance.decompose("a\u0000b"));
        byte[] bytes = ByteBufferUtil.getArray(RowKey.of(partition("a"), clustering, comparator).clusteringBytes());
        assertThat(RowKey.ofBytes(partition("a"), bytes)).isEqualTo(RowKey.of(partition("a"), clustering, comparator));
    }
}
