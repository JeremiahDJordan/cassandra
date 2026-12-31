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
package org.apache.cassandra.index.sai.virtual;

import java.util.List;

import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.virtual.AbstractVirtualTable;
import org.apache.cassandra.db.virtual.SimpleDataSet;
import org.apache.cassandra.db.virtual.VirtualTable;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.AttachedIndex;
import org.apache.cassandra.schema.TableMetadata;

/**
 * A {@link VirtualTable} providing a system view of per-column storage-attached index metadata.
 */
public class IndexesSystemView extends AbstractVirtualTable
{
    static final String NAME = "indexes";

    static final String KEYSPACE_NAME = "keyspace_name";
    static final String INDEX_NAME = "index_name";
    static final String TABLE_NAME = "table_name";
    static final String COLUMN_NAME = "column_name";
    static final String IS_QUERYABLE = "is_queryable";
    static final String IS_BUILDING = "is_building";
    static final String IS_STRING = "is_string";
    static final String ANALYZER = "analyzer";
    static final String INDEXED_SSTABLE_COUNT = "indexed_sstable_count";
    static final String SSTABLE_COUNT = "sstable_count";
    static final String CELL_COUNT = "cell_count";
    static final String PER_TABLE_DISK_SIZE = "per_table_disk_size";
    static final String PER_COLUMN_DISK_SIZE = "per_column_disk_size";

    public IndexesSystemView(String keyspace)
    {
        super(TableMetadata.builder(keyspace, NAME)
                           .partitioner(new LocalPartitioner(UTF8Type.instance))
                           .comment("Storage-attached column index metadata")
                           .kind(TableMetadata.Kind.VIRTUAL)
                           .addPartitionKeyColumn(KEYSPACE_NAME, UTF8Type.instance)
                           .addClusteringColumn(INDEX_NAME, UTF8Type.instance)
                           .addRegularColumn(TABLE_NAME, UTF8Type.instance)
                           .addRegularColumn(COLUMN_NAME, UTF8Type.instance)
                           .addRegularColumn(IS_QUERYABLE, BooleanType.instance)
                           .addRegularColumn(IS_BUILDING, BooleanType.instance)
                           .addRegularColumn(IS_STRING, BooleanType.instance)
                           .addRegularColumn(ANALYZER, UTF8Type.instance)
                           .addRegularColumn(INDEXED_SSTABLE_COUNT, Int32Type.instance)
                           .addRegularColumn(SSTABLE_COUNT, Int32Type.instance)
                           .addRegularColumn(CELL_COUNT, LongType.instance)
                           .addRegularColumn(PER_TABLE_DISK_SIZE, LongType.instance)
                           .addRegularColumn(PER_COLUMN_DISK_SIZE, LongType.instance)
                           .build());
    }

    @Override
    public void apply(PartitionUpdate update)
    {
        // TODO port DataSet. Now we can't change index queryability via system view
        throw new InvalidRequestException("Modification is not supported by table " + metadata);
    }

    @Override
    public DataSet data()
    {
        SimpleDataSet dataset = new SimpleDataSet(metadata());

        AttachedIndexes.forEach((cfs, index) -> {
            SecondaryIndexManager manager = cfs.indexManager;
            String indexName = index.getIndexMetadata().name;

            // both counts of the sstables are of one moment
            List<AttachedIndex.SSTableState> sstables = index.sstables();
            int indexed = 0;
            long cells = 0;
            long diskSize = 0;
            for (AttachedIndex.SSTableState state : sstables)
            {
                if (state.status != AttachedIndex.SSTableStatus.READY)
                    continue;
                indexed++;
                cells += state.cellCount;
                diskSize += state.diskSize();
            }

            dataset.row(cfs.getKeyspaceName(), indexName)
                   .column(TABLE_NAME, cfs.name)
                   .column(COLUMN_NAME, index.columnName())
                   .column(IS_QUERYABLE, manager.isIndexQueryable(index))
                   .column(IS_BUILDING, manager.isIndexBuilding(indexName) || index.isBuildingInBackground())
                   .column(IS_STRING, index.isString())
                   .column(ANALYZER, index.analyzer())
                   .column(INDEXED_SSTABLE_COUNT, indexed)
                   .column(SSTABLE_COUNT, sstables.size())
                   .column(CELL_COUNT, cells)
                   .column(PER_TABLE_DISK_SIZE, index.sharedDiskSize())
                   .column(PER_COLUMN_DISK_SIZE, diskSize);
        });

        return dataset;
    }
}
