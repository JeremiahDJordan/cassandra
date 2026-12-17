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

package org.apache.cassandra.tools;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.DriverException;

import org.apache.cassandra.config.DseModeChecks;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.CreateIndexStatement;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Row.SimpleBuilder;
import org.apache.cassandra.hints.HintsDescriptor;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.nodes.DseNodeRecords;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.DseClasses;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StartupChecks;
import org.apache.cassandra.service.StartupChecks.SSTableFileFormat;
import org.apache.cassandra.tools.DsePreflight.Report;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * The checks {@link DsePreflight} makes on one running DSE node: over CQL, its release, its peers' releases and
 * workloads, its schema as the start of a node in its DSE mode loads and checks it, and its grants; then its DSE
 * settings and JVM arguments, and the headers of its sstables, commit log segments and hints files.
 */
final class DsePreflightNode
{
    static final String SECTION_REMOVE = "Features to remove or turn off (Upgrading from DSE)";
    static final String SECTION_SETTINGS = "DSE settings (Upgrading from DSE)";
    static final String SECTION_ACCESS = "access restrictions and permissions (Upgrading from DSE)";
    static final String SECTION_DSE_51 = "Upgrading from DSE 5.1, Before you start";

    // as the start's refusal of the release a node ran says
    private static final String RELEASE_REMEDY = "start each node in the DSE mode that takes the release it ran, upgrading DSE first where said";
    // as the start's refusal of the records of a node that runs them says
    private static final String RUNNING_FEATURES_REMEDY = "turn DSE Graph and Analytics off on every DSE node before the upgrade, see " + SECTION_REMOVE;
    // a file modified this recently may still be in the middle of being written
    private static final long SETTLED_MILLIS = TimeUnit.MINUTES.toMillis(1);
    private static final int LISTED = 10;

    /** The inputs of the checks besides CQL: DSE's yaml files as read, the running JVM's arguments and directories. */
    static final class Inputs
    {
        Map<String, Object> cassandraYaml = Collections.emptyMap();
        Map<String, Object> dseYaml = Collections.emptyMap();
        List<String> jvmArguments = Collections.emptyList();
        List<Path> dataDirectories = new ArrayList<>();
        @Nullable
        Path commitLogDirectory;
        @Nullable
        Path hintsDirectory;
        @Nullable
        String hostId;
    }

    private final Session session;
    private final Inputs inputs;
    private final Report report;
    @VisibleForTesting
    StorageCompatibilityMode mode;
    private final Keyspaces.Builder loaded = Keyspaces.builder();
    @VisibleForTesting
    boolean hasSai;

    DsePreflightNode(Session session, Inputs inputs, Report report)
    {
        this.session = session;
        this.inputs = inputs;
        this.report = report;
    }

    /**
     * The storage_compatibility_mode of the release of the node read from {@code system.local}, or null when no mode
     * takes it; reports a release no mode takes.
     */
    @Nullable
    StorageCompatibilityMode readLocal()
    {
        Row local = session.execute("SELECT * FROM system.local").one();
        report.hostId = String.valueOf(local.getUUID("host_id"));
        report.clusterName = local.getString("cluster_name");
        report.dataCenter = local.getString("data_center");
        report.address = local.getInet("broadcast_address").getHostAddress();
        report.release = local.getColumnDefinitions().contains("dse_version") ? local.getString("dse_version") : null;
        report.schemaVersion = String.valueOf(local.getUUID("schema_version"));
        report.partitioner = local.getString("partitioner");
        if (report.release == null)
        {
            report.blocking("node %s records no DSE release: it isn't a DSE node", report.address);
            return null;
        }
        checkWorkloads("this node", report.address, local.getSet("workloads", String.class), graph(local));

        mode = checkRelease(report.release);
        return mode;
    }

    /** The DSE mode that takes the DSE release, or null if none does; reports a release no mode takes, as the start does. */
    @VisibleForTesting
    @Nullable
    StorageCompatibilityMode checkRelease(String release)
    {
        StorageCompatibilityMode releaseMode = modeOf(release);
        if (releaseMode == null && release.startsWith("5.1."))
            report.blocking("this node %s: %s", DseNodeRecords.releaseProblem(release, StorageCompatibilityMode.DSE_5_1), RELEASE_REMEDY);
        else if (releaseMode == null)
            report.blocking("this node runs DSE %s, which no DSE mode upgrades from: DSE 6.8, 6.9 or 5.1.51", release);
        return releaseMode;
    }

    /** The DSE mode of a DSE release, the one whose start {@link DseNodeRecords#releaseProblem} doesn't refuse; null if none. */
    @Nullable
    static StorageCompatibilityMode modeOf(String release)
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            if (mode.isAnyDse() && DseNodeRecords.releaseProblem(release, mode) == null)
                return mode;
        }
        return null;
    }

    void checkPeers()
    {
        for (Row peer : session.execute("SELECT * FROM system.peers"))
        {
            String address = peer.getInet("peer").getHostAddress();
            String hostId = String.valueOf(peer.getUUID("host_id"));
            String release = peer.getString("dse_version");
            if (release == null || peer.getUUID("schema_version") == null)
                report.blocking("peer %s (host id %s) has no known DSE release or schema version: check that it is up and runs DSE", address, hostId);
            else if (!release.equals(report.release))
                report.blocking("peer %s runs DSE %s, this node DSE %s: every node runs the same DSE release before the upgrade", address, release, report.release);
            else if (!String.valueOf(peer.getUUID("schema_version")).equals(report.schemaVersion))
                report.blocking("peer %s has schema version %s, this node %s: wait for one schema version (nodetool describecluster) and run this again", address, peer.getUUID("schema_version"), report.schemaVersion);
            checkWorkloads("node " + address + " (host id " + hostId + ')', address, peer.getSet("workloads", String.class), graph(peer));
        }
    }

    @Nullable
    private static Boolean graph(Row node)
    {
        return node.isNull("graph") ? null : node.getBool("graph");
    }

    /**
     * Checks the workloads and graph flag {@code system.local} or {@code system.peers} shows for a node, named
     * {@code node}, as the start checks what DSE records of the nodes, and warns of the Search workload.
     */
    @VisibleForTesting
    void checkWorkloads(String node, String address, Set<String> workloads, @Nullable Boolean graph)
    {
        String features = DseNodeRecords.runningFeatures(workloads, graph);
        if (features != null)
            report.blocking("%s %s: %s", node, features, RUNNING_FEATURES_REMEDY);
        for (String workload : workloads)
        {
            if (workload.contains("Search"))
            {
                report.warning("node %s runs the Search workload: upgraded nodes don't maintain DSE Search indexes and refuse queries that need them (Upgrading from DSE, Tables with DSE Search indexes)", address);
                break;
            }
        }
    }

    /**
     * Loads the node's schema with the schema loader of a node in its DSE mode, then runs the start's checks of the
     * loaded keyspaces, of its views and of its access restrictions.
     */
    void checkSchema()
    {
        Map<String, Collection<Mutation>> mutations = schemaMutations();
        for (String keyspace : mutations.keySet())
        {
            if (SchemaConstants.isLocalSystemKeyspace(keyspace) || SchemaConstants.isVirtualSystemKeyspace(keyspace))
                continue;
            KeyspaceMetadata metadata;
            try
            {
                metadata = SchemaKeyspace.fetchKeyspaces(Collections.singleton(keyspace), mutations.get(keyspace), true).getNullable(keyspace);
            }
            catch (RuntimeException e)
            {
                report.blocking("a node in storage_compatibility_mode %s can't load keyspace %s: %s", mode, keyspace, e.getMessage());
                continue;
            }
            if (metadata == null)
                continue;
            loaded.add(metadata);
            if (Schema.isRefusedLocalStrategyKeyspace(metadata))
                report.blocking("keyspace %s has LocalStrategy, which this release refuses: drop it on DSE before the upgrade", keyspace);
            for (TableMetadata table : metadata.tables)
            {
                for (IndexMetadata index : table.indexes)
                    checkIndex(table, index);
            }
        }

        Keyspaces keyspaces = loaded.build();
        List<String> features = DseModeChecks.dseTableFeatures(keyspaces);
        if (!features.isEmpty())
            report.warning("%s: a node in storage_compatibility_mode %s doesn't start with them without dse_table_features_enabled: true in this " +
                           "release's cassandra.yaml, which keeps them (Upgrading from DSE, Configuration of this release)", String.join("; ", features), mode);
        Set<List<String>> built = viewNames("SELECT keyspace_name, view_name FROM system.built_views");
        // DSE 5.1 names the table views_builds_in_progress; a view it is building isn't in built_views either
        Set<List<String>> building = mode == StorageCompatibilityMode.DSE_5_1
                                     ? Collections.emptySet()
                                     : viewNames("SELECT keyspace_name, view_name FROM system.view_builds_in_progress");
        for (String problem : DseModeChecks.viewProblems(keyspaces,
                                                         (k, v) -> built.contains(List.of(k, v)),
                                                         (k, v) -> building.contains(List.of(k, v))))
            report.blocking("%s: a node in storage_compatibility_mode %s doesn't start with it, see %s", problem, mode, SECTION_REMOVE);

        List<UntypedResultSet.Row> permissions;
        try
        {
            permissions = permissions();
        }
        catch (DriverException e)
        {
            report.blocking("the grants in system_auth.role_permissions can't be read (%s): run this again with every node up", e.getMessage());
            permissions = Collections.emptyList();
        }
        for (String restriction : DseModeChecks.accessRestrictions(permissions, keyspaces))
            report.blocking("%s, which this release doesn't enforce: remove it, see %s", restriction, SECTION_ACCESS);
        for (UntypedResultSet.Row row : permissions)
        {
            if (row.getString("resource").startsWith("rows/"))
                continue;
            Set<String> granted = row.has("permissions") ? row.getSet("permissions", UTF8Type.instance) : Collections.emptySet();
            if (granted.contains("UPDATE") != granted.contains("TRUNCATE"))
                report.warning("role %s has %s on %s without %s, which this release reads only together, as MODIFY: GRANT MODIFY if it needs both, see %s",
                               row.getString("role"), granted.contains("UPDATE") ? "UPDATE" : "TRUNCATE", row.getString("resource"),
                               granted.contains("UPDATE") ? "TRUNCATE" : "UPDATE", SECTION_ACCESS);
        }
    }

    private void checkIndex(TableMetadata table, IndexMetadata index)
    {
        try
        {
            SecondaryIndexManager.validateIndexClass(index);
        }
        catch (RuntimeException e)
        {
            report.blocking("index %s of %s: %s", index.name, table, e.getMessage());
            return;
        }
        String className = index.isCustom() ? index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME) : "";
        if (DseClasses.SASI_INDEX.equals(className))
            report.warning("SASI index %s of %s: upgraded nodes don't maintain it and refuse queries that need it; see %s", index.name, table,
                           mode == StorageCompatibilityMode.DSE_5_1 ? SECTION_DSE_51 : SECTION_REMOVE);
        else if (CreateIndexStatement.DSE_INDEXES.contains(className))
            report.warning("DSE Search index %s of %s: upgraded nodes don't maintain it; rebuild it after going back to DSE (Upgrading from DSE, Tables with DSE Search indexes)", index.name, table);
        else if (className.endsWith("StorageAttachedIndex"))
            hasSai = true;
    }

    /**
     * The mutations that write the rows of the node's schema tables into this release's schema tables, by keyspace:
     * the columns this release's tables don't have are left out, as when the schema is read from DSE's sstables.
     */
    private Map<String, Collection<Mutation>> schemaMutations()
    {
        Set<String> dseTables = new HashSet<>();
        for (Row row : session.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'system_schema'"))
            dseTables.add(row.getString("table_name"));

        Map<String, Mutation.SimpleBuilder> builders = new TreeMap<>();
        for (TableMetadata table : SchemaKeyspace.metadata().tables)
        {
            if (!dseTables.contains(table.name))
                continue;
            for (Row row : session.execute(new SimpleStatement("SELECT * FROM system_schema." + table.name).setFetchSize(1000)))
            {
                Map<String, ByteBuffer> values = values(row);
                ByteBuffer key = values.get("keyspace_name");
                String keyspace = UTF8Type.instance.compose(key);
                Mutation.SimpleBuilder builder = builders.computeIfAbsent(keyspace, k -> Mutation.simpleBuilder(SchemaConstants.SCHEMA_KEYSPACE_NAME, table.partitioner.decorateKey(key))
                                                                                                    .timestamp(0));
                ByteBuffer[] clustering = new ByteBuffer[table.clusteringColumns().size()];
                for (int i = 0; i < clustering.length; i++)
                    clustering[i] = values.get(table.clusteringColumns().get(i).name.toString());
                SimpleBuilder rowBuilder = clustering.length == 0 ? builder.update(table).row() : builder.update(table).row(Clustering.make(clustering));
                for (ColumnMetadata column : table.regularAndStaticColumns())
                {
                    ByteBuffer value = values.get(column.name.toString());
                    if (value != null)
                        rowBuilder.add(column.name.toString(), value);
                }
            }
        }
        Map<String, Collection<Mutation>> mutations = new LinkedHashMap<>();
        builders.forEach((keyspace, builder) -> mutations.put(keyspace, Collections.singleton(builder.build())));
        return mutations;
    }

    private static Map<String, ByteBuffer> values(Row row)
    {
        Map<String, ByteBuffer> values = new HashMap<>();
        int i = 0;
        for (ColumnDefinitions.Definition column : row.getColumnDefinitions())
        {
            ByteBuffer value = row.getBytesUnsafe(i++);
            if (value != null)
                values.put(column.getName(), value);
        }
        return values;
    }

    private Set<List<String>> viewNames(String query)
    {
        Set<List<String>> views = new HashSet<>();
        for (Row row : session.execute(query))
            views.add(List.of(row.getString("keyspace_name"), row.getString("view_name")));
        return views;
    }

    /** The rows of DSE's grants, read with a range read at ONE, which starts no read repair. */
    private List<UntypedResultSet.Row> permissions()
    {
        Set<String> columns = new HashSet<>();
        for (Row row : session.execute("SELECT column_name FROM system_schema.columns WHERE keyspace_name = 'system_auth' AND table_name = 'role_permissions'"))
            columns.add(row.getString("column_name"));
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        if (columns.isEmpty())
            return rows;
        for (Row row : session.execute(new SimpleStatement(DseModeChecks.permissionsQuery(columns.contains("restricted"))).setFetchSize(1000)))
            rows.add(new UntypedResultSet.Row(values(row)));
        return rows;
    }

    /** The settings in DSE's yaml files and JVM arguments that the page asks to change before the upgrade. */
    void checkSettings()
    {
        Map<String, Object> dse = inputs.dseYaml, cassandra = inputs.cassandraYaml;
        for (String feature : List.of("dsefs_options", "alwayson_sql_options", "advanced_replication_options",
                                      "cluster_summary_stats_options", "db_summary_stats_options", "system_info_encryption"))
        {
            if (isTrue(get(dse, feature, "enabled")))
                report.blocking("%s.enabled is true in dse.yaml: turn it off, see %s", feature, SECTION_REMOVE);
        }
        if (isTrue(get(cassandra, "transparent_data_encryption_options", "enabled")))
            report.blocking("transparent_data_encryption_options.enabled is true in cassandra.yaml: turn it off, see %s", SECTION_REMOVE);

        String snitch = String.valueOf(cassandra.get("endpoint_snitch"));
        if (snitch.endsWith("DseDelegateSnitch"))
            snitch = String.valueOf(dse.get("delegated_snitch"));
        if (snitch.equals("null") || snitch.endsWith("DseSimpleSnitch"))
            report.blocking("the node runs DseSimpleSnitch, which this release doesn't have: switch to GossipingPropertyFileSnitch, see %s", SECTION_SETTINGS);

        for (String compression : List.of("commitlog_compression", "hints_compression"))
        {
            Object value = cassandra.get(compression);
            if (value instanceof List && !((List<?>) value).isEmpty())
                value = ((List<?>) value).get(0);
            Object className = value instanceof Map ? ((Map<?, ?>) value).get("class_name") : null;
            if (className != null)
            {
                String problem = CompressionParams.dseCompressorProblem(String.valueOf(className));
                if (problem != null)
                    report.blocking("%s in cassandra.yaml is %s: change it and let DSE replay or deliver what it wrote with it, see %s", compression, problem, SECTION_REMOVE);
            }
        }

        if (mode == StorageCompatibilityMode.DSE_5_1)
        {
            if (isTrue(cassandra.get("start_rpc")) || inputs.jvmArguments.contains("-Dcassandra.start_rpc=true"))
                report.blocking("start_rpc is true: move Thrift clients to CQL and set start_rpc: false, see %s", SECTION_DSE_51);
            for (String argument : inputs.jvmArguments)
            {
                if (argument.startsWith("-Dcassandra.force_3_0_protocol_version") || argument.startsWith("-Denable-old-dse-state"))
                    report.blocking("JVM option %s: remove it, see %s", argument, SECTION_DSE_51);
            }
        }
        else
        {
            if (!isFalse(get(cassandra, "nodesync", "enabled")))
                report.blocking("NodeSync isn't turned off (nodesync.enabled: false in cassandra.yaml), see %s", SECTION_SETTINGS);
            if (isTrue(get(cassandra, "backup_service", "enabled")))
                report.blocking("the backup service is on (backup_service.enabled in cassandra.yaml): turn it off, see %s", SECTION_SETTINGS);
            Object internode = get(cassandra, "server_encryption_options", "internode_encryption");
            if (mode == StorageCompatibilityMode.DSE_6_9 && internode != null && !"none".equalsIgnoreCase(String.valueOf(internode))
                && !isTrue(get(cassandra, "server_encryption_options", "enable_legacy_ssl_storage_port")))
                report.blocking("internode encryption without server_encryption_options.enable_legacy_ssl_storage_port: true, see %s", SECTION_SETTINGS);
            if (hasSai && !inputs.jvmArguments.contains("-Ddse.disable_endpoint_group_range_reads=true"))
                report.blocking("the node has SAI indexes and runs without -Ddse.disable_endpoint_group_range_reads=true, see %s", SECTION_SETTINGS);
        }
        for (String argument : inputs.jvmArguments)
        {
            if (argument.startsWith("-Ddse.schema_change_forwarding.enabled") && !argument.endsWith("=false"))
                report.warning("JVM option %s: make schema changes on DSE nodes without DSE's schema change forwarding (Upgrading from DSE, Schema changes)", argument);
        }
    }

    @Nullable
    private static Object get(Map<String, Object> yaml, String section, String key)
    {
        Object value = yaml.get(section);
        return value instanceof Map ? ((Map<?, ?>) value).get(key) : null;
    }

    private static boolean isTrue(@Nullable Object value)
    {
        return Boolean.TRUE.equals(value) || "true".equalsIgnoreCase(String.valueOf(value));
    }

    private static boolean isFalse(@Nullable Object value)
    {
        return Boolean.FALSE.equals(value) || "false".equalsIgnoreCase(String.valueOf(value));
    }

    /**
     * Checks the sstables of the data directories and tier paths, the commit log segments and the hints files: their
     * formats and versions as the start classifies them, and the compressors and encryption their headers record.
     *
     * @throws IOException if a directory can't be listed
     */
    void checkFiles() throws IOException
    {
        Map<String, List<String>> problems = new TreeMap<>();
        long settled = Clock.Global.currentTimeMillis() - SETTLED_MILLIS;
        Set<Path> skipped = new HashSet<>();
        for (Path directory : new Path[]{ inputs.commitLogDirectory, inputs.hintsDirectory })
        {
            if (directory != null && Files.isDirectory(directory))
                skipped.add(directory.toRealPath());
        }
        for (Path directory : allDataDirectories())
        {
            Files.walkFileTree(directory, EnumSet.of(FileVisitOption.FOLLOW_LINKS), Integer.MAX_VALUE, new SimpleFileVisitor<Path>()
            {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException
                {
                    String name = dir.getFileName() == null ? "" : dir.getFileName().toString();
                    return name.equals(Directories.SNAPSHOT_SUBDIR) || name.equals(Directories.BACKUPS_SUBDIR) || StartupChecks.isUnknownSystemTableDirectory(dir)
                           || skipped.contains(dir.toRealPath())
                           ? FileVisitResult.SKIP_SUBTREE
                           : FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path path, BasicFileAttributes attrs) throws IOException
                {
                    checkSSTableFile(path, settled, problems);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path path, IOException e) throws IOException
                {
                    if (e instanceof NoSuchFileException)
                        return FileVisitResult.CONTINUE;
                    throw e;
                }
            });
        }
        if (inputs.commitLogDirectory != null)
            checkHeaders(inputs.commitLogDirectory, p -> p.getFileName().toString().startsWith("CommitLog-") && p.getFileName().toString().endsWith(".log"),
                         p -> CommitLogDescriptor.replayProblem(new File(p)), "commit log segments", settled, problems);
        if (inputs.hintsDirectory != null)
            checkHeaders(inputs.hintsDirectory, HintsDescriptor::isHintFileName, HintsDescriptor::deliveryProblem, "hints files", settled, problems);

        problems.forEach((problem, files) -> {
            Collections.sort(files);
            String listed = String.join(", ", files.subList(0, Math.min(LISTED, files.size()))) + (files.size() > LISTED ? " and " + (files.size() - LISTED) + " more" : "");
            if (problem.startsWith("W"))
                report.warning("%s: %s", problem.substring(2), listed);
            else
                report.blocking("%s: %s", problem.substring(2), listed);
        });
    }

    private Set<Path> allDataDirectories() throws IOException
    {
        List<Path> directories = new ArrayList<>(inputs.dataDirectories);
        Object tiered = inputs.dseYaml.get("tiered_storage_options");
        if (tiered instanceof Map)
        {
            for (Object strategy : ((Map<?, ?>) tiered).values())
            {
                Object tiers = strategy instanceof Map ? ((Map<?, ?>) strategy).get("tiers") : null;
                if (!(tiers instanceof List))
                    continue;
                for (Object tier : (List<?>) tiers)
                {
                    Object paths = tier instanceof Map ? ((Map<?, ?>) tier).get("paths") : null;
                    if (paths instanceof List)
                        ((List<?>) paths).forEach(p -> directories.add(Path.of(String.valueOf(p))));
                }
            }
        }
        Set<Path> realDirectories = new LinkedHashSet<>();
        for (Path directory : directories)
        {
            if (!Files.isDirectory(directory) || !Files.isReadable(directory))
                throw new AccessDeniedException(directory.toString(), null, "not a readable directory");
            realDirectories.add(directory.toRealPath());
        }
        return realDirectories;
    }

    private void checkSSTableFile(Path path, long settled, Map<String, List<String>> problems) throws IOException
    {
        // the format of an sstable by its data file, its compression by its compression info, as the start finds them
        String name = path.getFileName().toString();
        boolean data = name.endsWith("-" + SSTableFormat.Components.DATA.name);
        boolean compression = name.endsWith("-" + SSTableFormat.Components.COMPRESSION_INFO.name);
        if (!data && !compression)
            return;
        File file = new File(path);
        SSTableFileFormat format = StartupChecks.sstableFileFormat(file);
        if (format == SSTableFileFormat.NOT_AN_SSTABLE || (compression && (format == SSTableFileFormat.UNREADABLE || format == SSTableFileFormat.REFUSED_BY_MODE)))
            return;
        if (data)
        {
            if (format == SSTableFileFormat.UNREADABLE || format == SSTableFileFormat.REFUSED_BY_MODE)
            {
                add(problems, "B sstables of a version a node in storage_compatibility_mode " + mode + " doesn't read; run nodetool upgradesstables on DSE", path);
                return;
            }
            if (format == SSTableFileFormat.NEWER_THAN_MODE)
                add(problems, "W sstables of a version newer than the DSE release of storage_compatibility_mode " + mode + " reads", path);
            return;
        }

        Path dataFile = Descriptor.fromFileWithComponent(file, false).left.fileFor(SSTableFormat.Components.DATA).toPath();
        try (DataInputStream in = new DataInputStream(Files.newInputStream(path)))
        {
            in.readUTF();
        }
        catch (NoSuchFileException e)
        {
            return;
        }
        catch (AccessDeniedException e)
        {
            throw e;
        }
        catch (IOException e)
        {
            if (isSettled(path, settled))
                add(problems, "B sstables whose CompressionInfo.db can't be read, nor by this release; find out why", dataFile);
            return;
        }
        if (StartupChecks.isEncryptedByDse(path))
            add(problems, "B sstables that DSE's transparent data encryption encrypted, which this release can't read: rewrite them on DSE " +
                          "with nodetool upgradesstables -a once their tables are off the encrypting compressor, see " + SECTION_REMOVE, dataFile);
    }

    private interface HeaderCheck
    {
        @Nullable
        String problem(Path file) throws IOException;
    }

    private static void checkHeaders(Path directory, Predicate<Path> filter, HeaderCheck check, String kind, long settled,
                                     Map<String, List<String>> problems) throws IOException
    {
        if (!Files.isDirectory(directory) || !Files.isReadable(directory))
            throw new AccessDeniedException(directory.toString(), null, "not a readable directory");
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> listed = Files.newDirectoryStream(directory))
        {
            for (Path file : listed)
            {
                if (filter.test(file))
                    files.add(file);
            }
        }
        Collections.sort(files);
        for (Path file : files)
        {
            try
            {
                String problem = check.problem(file);
                if (problem != null)
                    add(problems, "B " + kind + " this release can't read (" + problem + "); let DSE replay or deliver them first, see " + SECTION_REMOVE, file);
            }
            catch (NoSuchFileException e)
            {
                // replayed or delivered meanwhile
            }
            catch (AccessDeniedException e)
            {
                throw e;
            }
            catch (IOException | RuntimeException e)
            {
                // a file still being written can't be read whole yet
                if (isSettled(file, settled))
                    add(problems, "B " + kind + " whose header can't be read, nor by this release; find out why", file);
            }
        }
    }

    private static boolean isSettled(Path file, long settled) throws IOException
    {
        try
        {
            return Files.getLastModifiedTime(file).toMillis() < settled;
        }
        catch (NoSuchFileException e)
        {
            return false;
        }
    }

    private static void add(Map<String, List<String>> problems, String problem, Path file)
    {
        problems.computeIfAbsent(problem, p -> new ArrayList<>()).add(file.toString());
    }
}
