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
package org.apache.cassandra.tcm.migration;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.SchemaElement;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.SchemaCompatibility;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.schema.Views;
import org.apache.cassandra.service.accord.topology.FastPathStrategy;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * The schema features a schema change can't use before the metadata service is initialized: those the schema tables
 * can't hold in the layout of the release the node upgrades from, and those that release can't load. They become
 * available once the metadata service is initialized, whatever the storage compatibility mode.
 */
public final class GossipSchemaGate
{
    private GossipSchemaGate()
    {
    }

    /**
     * Refuses, in the keyspaces, tables, views and indexes the change creates or alters, the features that need the
     * metadata service whatever the layout: Accord's fast paths and transactional modes, and SAI indexes on the
     * elements of frozen collections. With a layout before 6.0, also refuses values that its schema tables hold but
     * the release the node upgrades from can't load.
     */
    public static void checkValues(StorageCompatibilityMode layout, Keyspaces.KeyspacesDiff diff)
    {
        if (layout == StorageCompatibilityMode.CASSANDRA_5)
        {
            List<String> incompatible = SchemaCompatibility.incompatibilities(diff);
            if (!incompatible.isEmpty())
                throw new InvalidRequestException("Schema changes incompatible with Apache Cassandra 5.0 are refused until the cluster metadata service is initialized (" +
                                                  String.join("; ", incompatible) + ')');
        }
        for (KeyspaceMetadata keyspace : diff.created)
        {
            if (!keyspace.params.fastPath.equals(FastPathStrategy.simple()))
                throw refused("'fast_path' (keyspace " + keyspace.name + ')');
            keyspace.tablesAndViews().forEach(table -> checkValues(layout, null, table));
        }
        for (KeyspaceMetadata.KeyspaceDiff keyspace : diff.altered)
        {
            if (!keyspace.after.params.fastPath.equals(keyspace.before.params.fastPath))
                throw refused("'fast_path' (keyspace " + keyspace.after.name + ')');
            keyspace.tables.created.forEach(table -> checkValues(layout, null, table));
            keyspace.tables.altered.forEach(table -> checkValues(layout, table.before, table.after));
            keyspace.views.created.forEach(view -> checkValues(layout, null, view.metadata));
            keyspace.views.altered.forEach(view -> checkValues(layout, view.before.metadata, view.after.metadata));
        }
    }

    private static void checkValues(StorageCompatibilityMode layout, @Nullable TableMetadata before, TableMetadata table)
    {
        TableParams previous = before == null ? TableParams.builder(table.keyspace).build() : before.params;
        if (!table.params.fastPath.equals(previous.fastPath))
            throw refused("'fast_path' (table " + table + ')');
        if (table.params.transactionalMode != previous.transactionalMode || table.params.transactionalMigrationFrom != previous.transactionalMigrationFrom)
            throw refused("'transactional_mode' (table " + table + ')');
        for (IndexMetadata index : table.indexes)
        {
            if (isSAIOnFrozenElements(table, index))
                throw refused("An SAI index on the elements of a frozen collection (index " + index.name + ')');
        }

        if (!layout.isBefore(6))
            return;
        if (table.params.compression.isDictionaryCompressionEnabled())
            throw refused(table.params.compression.getSstableCompressor().getClass().getSimpleName() + " compression");
        if (layout == StorageCompatibilityMode.HCD_1 && !table.params.memtable.hasCC4Form())
            throw refused("Memtable configuration '" + table.params.memtable.configurationKey() + "', which has no DataStax 4.0 form,");
        for (IndexMetadata index : table.indexes)
        {
            if (isSAI(index) && index.options.containsKey(StorageAttachedIndex.SHARDS_OPTION))
                throw refused("The SAI index option '" + StorageAttachedIndex.SHARDS_OPTION + "'");
        }
    }

    private static boolean isSAI(IndexMetadata index)
    {
        return index.isCustom() && IndexMetadata.isSAIIndex(index.getIndexClassName());
    }

    private static boolean isSAIOnFrozenElements(TableMetadata table, IndexMetadata index)
    {
        if (!isSAI(index))
            return false;
        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, index);
        AbstractType<?> type = target == null ? null : target.left.type;
        return type != null && type.isCollection() && !type.isMultiCell() && target.right.hasElementTarget();
    }

    /**
     * Refuses a change whose keyspaces don't read back from the rows it writes as the change gives them: a feature the
     * schema tables can't hold in their layout.
     *
     * @param expected the keyspaces as the change gives them
     * @param readBack the keyspaces read from the schema tables with the change's rows
     * @param affected the keyspaces the change writes rows of
     */
    public static void checkRoundTrip(Keyspaces expected, Keyspaces readBack, Set<String> affected)
    {
        for (String name : affected)
        {
            KeyspaceMetadata want = asStored(expected.getNullable(name));
            KeyspaceMetadata got = asStored(readBack.getNullable(name));
            if (!Objects.equals(want, got))
                throw refused(difference(want, got));
        }
    }

    /**
     * The keyspace as the schema tables store it: the drop times of dropped columns in milliseconds, and, where CDC is
     * disabled on this node, the tables and views without their cdc flag, which DataStax 5.0 and an initialized cluster
     * accept then.
     */
    private static KeyspaceMetadata asStored(@Nullable KeyspaceMetadata keyspace)
    {
        if (keyspace == null)
            return null;
        Tables tables = keyspace.tables;
        for (TableMetadata table : keyspace.tables)
        {
            TableMetadata stored = asStored(table);
            if (stored != table)
                tables = tables.withSwapped(stored);
        }
        Views views = keyspace.views;
        for (ViewMetadata view : keyspace.views)
        {
            TableMetadata stored = asStored(view.metadata);
            if (stored != view.metadata)
                views = views.withSwapped(view.copy(stored));
        }
        return keyspace.withSwapped(tables).withSwapped(views);
    }

    private static TableMetadata asStored(TableMetadata table)
    {
        boolean cdc = table.params.cdc && !DatabaseDescriptor.isCDCEnabled();
        boolean dropTimes = table.droppedColumns.values().stream().anyMatch(dropped -> dropped.droppedTime % 1000 != 0);
        if (!cdc && !dropTimes)
            return table;
        TableMetadata.Builder builder = table.unbuild();
        if (cdc)
            builder.params(table.params.unbuild().cdc(false).build());
        if (dropTimes)
        {
            Map<ByteBuffer, DroppedColumn> dropped = new HashMap<>();
            table.droppedColumns.forEach((name, column) -> dropped.put(name, new DroppedColumn(column.column, TimeUnit.MILLISECONDS.toMicros(TimeUnit.MICROSECONDS.toMillis(column.droppedTime)))));
            builder.droppedColumns(dropped);
        }
        return builder.build();
    }

    /**
     * What the expected keyspace has that the one read back doesn't, in CQL.
     */
    private static String difference(KeyspaceMetadata expected, KeyspaceMetadata readBack)
    {
        if (expected == null || readBack == null)
            return "The change of keyspace " + (expected == null ? readBack : expected).name;
        if (!expected.params.equals(readBack.params))
            return difference(expected, readBack, "keyspace " + expected.name);
        for (TableMetadata table : expected.tables)
        {
            TableMetadata other = readBack.tables.getNullable(table.name);
            if (!table.equals(other))
                return other == null ? "Table " + table.toString() : cqlDifference(table.toCqlStringWithAllOptions(false, false, false),
                                                                                    other.toCqlStringWithAllOptions(false, false, false),
                                                                                    "table " + table);
        }
        for (ViewMetadata view : expected.views)
        {
            ViewMetadata other = readBack.views.getNullable(view.name());
            if (!view.equals(other))
                return other == null ? "View " + view.metadata : cqlDifference(view.toCqlStringWithAllOptions(false, false),
                                                                               other.toCqlStringWithAllOptions(false, false),
                                                                               "view " + view.metadata);
        }
        if (!expected.types.equals(readBack.types))
            return "The types of keyspace " + expected.name;
        return "The functions of keyspace " + expected.name;
    }

    private static String difference(SchemaElement expected, SchemaElement readBack, String element)
    {
        return cqlDifference(expected.toCqlString(false, false, false), readBack.toCqlString(false, false, false), element);
    }

    /**
     * The first line of the expected CQL that the CQL read back doesn't have.
     */
    private static String cqlDifference(String expected, String readBack, String element)
    {
        Set<String> lines = new HashSet<>(Arrays.asList(readBack.split("\n")));
        for (String line : expected.split("\n"))
        {
            if (!lines.contains(line))
            {
                String clause = line.trim().replaceFirst("^(AND|WITH) ", "").replaceFirst("[,;]$", "");
                return "'" + clause + "' (" + element + ")";
            }
        }
        return "A change of " + element;
    }

    private static InvalidRequestException refused(String feature)
    {
        return new InvalidRequestException(String.format(UpgradeFeatures.REFUSED_BEFORE_METADATA_SERVICE, feature));
    }
}
