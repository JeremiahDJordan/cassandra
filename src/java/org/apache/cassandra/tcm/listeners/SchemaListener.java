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

package org.apache.cassandra.tcm.listeners;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaDiagnostics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;

public class SchemaListener implements ChangeListener
{
    private static final Logger logger = LoggerFactory.getLogger(SchemaListener.class);

    private final boolean loadSSTables;

    public SchemaListener(boolean loadSSTables)
    {
        this.loadSSTables = loadSSTables;
    }

    @Override
    public void notifyPreCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
    {
        notifyInternal(prev, next, fromSnapshot, loadSSTables);
    }

    protected void notifyInternal(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot, boolean loadSSTables)
    {
        if (isGossipMode(next) ? next.schema == prev.schema
                               : next.epoch.isAfter(Epoch.FIRST) && !fromSnapshot && next.schema.lastModified().equals(prev.schema.lastModified()))
            return;
        if (fromSnapshot && loadSSTables)
            keepSnapshotsOfMissingTables(prev.schema, next.schema);
        next.schema.initializeKeyspaceInstances(prev.schema, loadSSTables);
    }

    /**
     * A snapshot lacks the tables that were dropped since the last epoch of this node. But if the cluster metadata was
     * replaced by an older state, it also lacks those that were created since then, and nobody has dropped them.
     */
    private static void keepSnapshotsOfMissingTables(DistributedSchema prev, DistributedSchema next)
    {
        List<TableMetadata> missing = new ArrayList<>();
        for (KeyspaceMetadata keyspace : prev.getKeyspaces())
        {
            if (SchemaConstants.isSystemKeyspace(keyspace.name))
                continue;

            for (TableMetadata table : keyspace.tablesAndViews())
            {
                ColumnFamilyStore cfs = next.getTableMetadata(table.id) == null ? ColumnFamilyStore.getIfExists(table.id) : null;
                if (cfs == null)
                    continue;

                cfs.alwaysSnapshotOnDrop();
                missing.add(table);
            }
        }

        if (!missing.isEmpty())
            logger.warn("The tables {} are missing in a snapshot of the cluster metadata and are dropped on this node. Snapshots of them with -dropped- in the name are kept " +
                        "and don't expire. If the tables were dropped with a DROP statement, clear these snapshots with nodetool clearsnapshot. Otherwise the cluster metadata " +
                        "was replaced by an older state, for example by a start with an older dump, and the tables have to be restored from the snapshots.", missing);
    }

    @Override
    public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
    {
        if (isGossipMode(next) ? next.schema == prev.schema
                               : !fromSnapshot && next.schema.lastModified().equals(prev.schema.lastModified()))
            return;

        next.schema.notifyPostCommit(prev.schema, loadSSTables);
        DistributedSchema.maybeRebuildViews(prev.schema, next.schema);
        SchemaDiagnostics.versionUpdated(Schema.instance);
        Gossiper.instance.addLocalApplicationState(ApplicationState.SCHEMA, StorageService.instance.valueFactory.schema(next.schema.getVersion()));
        SystemKeyspace.updateSchemaVersion(next.schema.getVersion());
    }

    @Override
    public boolean followsGossipMode()
    {
        return true;
    }

    // a schema change before the first epoch keeps the schema's last modified epoch
    private static boolean isGossipMode(ClusterMetadata metadata)
    {
        return metadata.epoch.isBefore(Epoch.EMPTY);
    }
}
