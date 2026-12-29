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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SearchBatchTest
{
    private static final int VERSION = MessagingService.current_version;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static SortedPlace place()
    {
        return new SortedPlace(SortedPlace.scoreKey(1.5f), RowKey.of(DatabaseDescriptor.getPartitioner().decorateKey(ByteBufferUtil.bytes("key"))));
    }

    @Test
    public void testHitWithoutRow() throws IOException
    {
        SearchBatch batch = new SearchBatch(Collections.singletonList(new SearchBatch.Hit(place(), ByteBufferUtil.bytes("digest"), null)), true, 300);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SearchBatch.serializer.serialize(batch, out, VERSION);
            assertThat(SearchBatch.serializer.serializedSize(batch, VERSION)).isEqualTo(out.getLength());
            SearchBatch read = SearchBatch.serializer.deserialize(new DataInputBuffer(out.toByteArray()), VERSION);
            assertThat(read.hits).hasSize(1);
            assertThat(read.hits.get(0).place).isEqualTo(place());
            assertThat(read.hits.get(0).digest).isEqualTo(ByteBufferUtil.bytes("digest"));
            assertThat(read.hits.get(0).row).isNull();
            assertThat(read.isLast).isTrue();
            assertThat(read.usedSteps).isEqualTo(300);
        }
    }

    @Test
    public void testPlaceWithClustering() throws IOException
    {
        ClusteringComparator comparator = new ClusteringComparator(UTF8Type.instance, Int32Type.instance);
        Clustering<?> clustering = Clustering.make(ByteBufferUtil.bytes("doc"), ByteBufferUtil.bytes(7));
        SortedPlace place = new SortedPlace(SortedPlace.scoreKey(1.5f), RowKey.of(place().key.partitionKey, clustering, comparator));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SearchBatch.writePlace(place, out);
            assertThat(SearchBatch.sizeOfPlace(place)).isEqualTo(out.getLength());
            SortedPlace read = SearchBatch.readPlace(new DataInputBuffer(out.toByteArray()));
            assertThat(read).isEqualTo(place).isNotEqualTo(place());
            assertThat(read.key.clustering(comparator)).isEqualTo(clustering);
        }
    }

    /**
     * A node that doesn't know the message closes the connection.
     */
    @Test
    public void testStopIsNotSentToOlderNodes() throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30 })
                assertThatThrownBy(() -> SearchStop.serializer.serialize(new SearchStop(1), out, version)).isInstanceOf(IncompatibleMessagingVersionException.class);
            assertThat(out.getLength()).isZero();
            SearchStop.serializer.serialize(new SearchStop(1), out, MessagingService.VERSION_DS_24);
            assertThat(out.getLength()).isEqualTo((int) SearchStop.serializer.serializedSize(new SearchStop(1), MessagingService.VERSION_DS_24));
        }
    }
}
