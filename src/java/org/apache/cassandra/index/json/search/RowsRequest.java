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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.UUIDSerializer;

/**
 * Asks a node for the rows of some keys of a sorted query, as its hits have them.
 */
public final class RowsRequest
{
    public static final IVersionedSerializer<RowsRequest> serializer = new Serializer();
    public static final IVerbHandler<RowsRequest> handler = message ->
    {
        ReadCommandVerbHandler.checkReadiness(message.payload.table);
        ReplicaRead read = ReplicaRead.start(message, message.payload.table);
        message.payload.isTrackingWarnings = message.trackWarnings();
        ReplicaAnswer<RowsBatch> batch = ReplicaSearch.rows(message.payload, message.from(), message.createdAtNanos(), message.expiresAtNanos());
        read.respond(batch.answer, batch.params, batch.elapsedNanos);
    };

    final TableMetadata table;
    /** Of the search that needs the rows. */
    private final UUID index;
    private final ColumnFilter columns;
    private final long nowInSec;
    final long page;
    final List<RowKey> keys;
    /** What the node has used for this page before. */
    final long usedSteps;
    /** As in {@link ReadCommand#isTrackingWarnings}, which a flag of the message has. */
    private boolean isTrackingWarnings;

    RowsRequest(PartitionRangeReadCommand command, List<RowKey> keys, long page, long usedSteps)
    {
        this(command.metadata(), AbstractJsonIndex.expression(command).getTargetIndex().id, command.columnFilter(), command.nowInSec(), keys, page, usedSteps);
        isTrackingWarnings = command.isTrackingWarnings();
    }

    private RowsRequest(TableMetadata table, UUID index, ColumnFilter columns, long nowInSec, List<RowKey> keys, long page, long usedSteps)
    {
        this.table = table;
        this.index = index;
        this.columns = columns;
        this.nowInSec = nowInSec;
        this.page = page;
        this.keys = keys;
        this.usedSteps = usedSteps;
    }

    SinglePartitionReadCommand read(RowKey key)
    {
        SinglePartitionReadCommand read = SinglePartitionReadCommand.create(table, nowInSec, key.partitionKey, columns, key.filter(table.comparator));
        if (isTrackingWarnings)
            read.trackWarnings();
        return read;
    }

    /**
     * Counts the rows for the index as well, if it hasn't been dropped since the search.
     */
    void onRowsFetched(long rows)
    {
        SecondaryIndexManager indexes = Keyspace.openAndGetStore(table).indexManager;
        IndexMetadata definition = table.indexes.get(index).orElse(null);
        Index found = definition == null ? null : indexes.getIndex(definition);
        if (found instanceof AbstractJsonIndex)
            ((AbstractJsonIndex) found).onRowsFetched(rows);
    }

    boolean isTrackingWarnings()
    {
        return isTrackingWarnings;
    }

    private static final class Serializer implements IVersionedSerializer<RowsRequest>
    {
        @Override
        public void serialize(RowsRequest request, DataOutputPlus out, int version) throws IOException
        {
            if (!MessagingService.supportsDataStax23Features(version))
                throw new IncompatibleMessagingVersionException("A node on messaging version " + version + " has no searches of a JSON index");
            request.table.id.serialize(out);
            UUIDSerializer.serializer.serialize(request.index, out, version);
            ColumnFilter.serializer.serialize(request.columns, out, version);
            out.writeUnsignedVInt(request.nowInSec);
            out.writeUnsignedVInt(request.page);
            out.writeUnsignedVInt32(request.keys.size());
            for (RowKey key : request.keys)
                SearchBatch.writeKey(key, out);
            out.writeUnsignedVInt(request.usedSteps);
        }

        @Override
        public RowsRequest deserialize(DataInputPlus in, int version) throws IOException
        {
            TableMetadata table = Schema.instance.getExistingTableMetadata(TableId.deserialize(in));
            UUID index = UUIDSerializer.serializer.deserialize(in, version);
            ColumnFilter columns = ColumnFilter.serializer.deserialize(in, version, table);
            long nowInSec = in.readUnsignedVInt();
            long page = in.readUnsignedVInt();
            int count = CheckedInput.readCount(in, Integer.MAX_VALUE);
            List<RowKey> keys = new ArrayList<>();
            for (int i = 0; i < count; i++)
                keys.add(SearchBatch.readKey(in));
            return new RowsRequest(table, index, columns, nowInSec, keys, page, in.readUnsignedVInt());
        }

        @Override
        public long serializedSize(RowsRequest request, int version)
        {
            long size = request.table.id.serializedSize()
                        + UUIDSerializer.serializer.serializedSize(request.index, version)
                        + ColumnFilter.serializer.serializedSize(request.columns, version)
                        + TypeSizes.sizeofUnsignedVInt(request.nowInSec)
                        + TypeSizes.sizeofUnsignedVInt(request.page)
                        + TypeSizes.sizeofUnsignedVInt(request.keys.size())
                        + TypeSizes.sizeofUnsignedVInt(request.usedSteps);
            for (RowKey key : request.keys)
                size += SearchBatch.sizeOfKey(key);
            return size;
        }
    }
}
