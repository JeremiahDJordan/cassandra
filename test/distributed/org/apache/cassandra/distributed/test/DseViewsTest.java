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

package org.apache.cassandra.distributed.test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.commons.io.FileUtils;
import org.junit.Test;

import com.google.common.collect.ImmutableMap;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOCOMPACTION_ON_STARTUP_ENABLED;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node starts in storage_compatibility_mode DSE_6_8 or DSE_6_9 on the files of a DSE node with materialized views,
 * reads the views as DSE did, and maintains them as DSE did: the writes DSE made, made again on twin tables, give the
 * view cells DSE wrote.
 */
public class DseViewsTest extends TestBaseImpl
{
    // the longest TTL of the writes
    private static final int TTL_SECONDS = 10;
    private static final String[] LEGACY_VIEWS = { "_v", "_sub", "_keyonly" };
    private static final String[] DSE_VIEWS = { "_v", "_keyonly", "_sub", "_filt", "_filt_sel", "_two", "_vf" };
    private static final String[] ALL_VIEWS = { "t1_v", "t1_keyonly", "t1_sub", "t1_filt", "t1_filt_sel", "t1_two", "t1_vf",
                                                "lt_v", "lt_sub", "lt_keyonly", "t2_keyonly", "t2_ti", "tg_sub", "tg_sel",
                                                "tadd_all", "tadd_sub", "tadd_a" };
    // refused on the DSE path, naming the elements they change, and taken in NONE
    private static final Map<String, List<String>> VIEW_CHANGES = ImmutableMap.<String, List<String>>builder()
        .put("ALTER TABLE v.tadd ADD m int", List.of("table v.tadd, which has materialized views", "materialized view v.tadd_all", "materialized view v.tadd_sub"))
        .put("ALTER TABLE v.t1 WITH comment = 'changed'", List.of("table v.t1, which has materialized views"))
        .put("ALTER MATERIALIZED VIEW v.t1_v WITH comment = 'changed'", List.of("materialized view v.t1_v"))
        .put("ALTER TYPE v.addr ADD zip int", List.of("table v.t2, which has materialized views", "materialized view v.t2_ti"))
        .put("DROP MATERIALIZED VIEW v.rt1_vf", List.of("materialized view v.rt1_vf"))
        .put("CREATE MATERIALIZED VIEW v.tadd_new AS SELECT k, c FROM v.tadd WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)", List.of("materialized view v.tadd_new"))
        .put("DROP KEYSPACE v", List.of("keyspace v, which has materialized views"))
        .build();
    // the views DSE built over t1 after the writes, as t1_b<name>
    private static final String[] BUILT_VIEWS = { "_v", "_keyonly", "_filt", "_two" };
    // the legacy views of f and rf in the fixture views-filtered
    private static final String[] FILTERED_VIEWS = { "_a", "_av", "_sel", "_v1", "_b", "_s" };
    // the keys whose writes in that fixture move a row out of a view's filter, into it, or both
    private static final List<Integer> MEMBERSHIP_KEYS = List.of(2, 3, 5, 6, 7, 9, 18, 20, 23, 24);
    private static final Pattern WRITE_KEY = Pattern.compile("(WHERE k = |VALUES \\()(\\d+)");
    private static final Pattern ROW_KEY = Pattern.compile("(^|, )k=(\\d+)");

    @Test
    public void testDseFormatViews68() throws Throwable
    {
        testDseFormatViews(DseViewsNode.DSE_6_8_66, "DSE_6_8");
    }

    @Test
    public void testDseFormatViews69() throws Throwable
    {
        testDseFormatViews(DseViewsNode.DSE_6_9_26, "DSE_6_9");
    }

    /**
     * The writes DSE made to the base of its views of DSE 6.7's format and of its legacy views give the same view cells
     * on twin tables, and the writes DSE failed are applied; the view builder gives the cells DSE's built for views
     * created after the writes. The legacy twins read as DSE read their originals, also in UPGRADING and NONE.
     */
    private static void testDseFormatViews(DseViewsNode dse, String mode) throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(dse, mode))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            // DSE failed these: they move or delete a row of t1_two, which has v and a in its key, while a is null
            List<String> failedOnDse = Arrays.asList("UPDATE v.rt1 USING TIMESTAMP 5 SET v = 2 WHERE k = 10 AND c = 1;",
                                                     "DELETE v FROM v.rt1 USING TIMESTAMP 10 WHERE k = 12 AND c = 1;",
                                                     "DELETE FROM v.rt1 USING TIMESTAMP 20 WHERE k = 14 AND c = 1;",
                                                     "DELETE FROM v.rt1 USING TIMESTAMP 2 WHERE k = 6 AND c = 1;",
                                                     "UPDATE v.rt1 USING TIMESTAMP 2 SET v = 7 WHERE k = 15 AND c = 1;");
            replay(cluster, "rt1", failedOnDse);
            assertThat(cells(node, "rt1")).isEqualTo(cells(node, "t1"));
            replay(cluster, "rlt", Collections.emptyList());
            for (String view : LEGACY_VIEWS)
                assertThat(cells(node, "rlt" + view)).describedAs(view).isEqualTo(cells(node, "lt" + view));
            // DSE read the views once the TTLs of the writes had passed
            Thread.sleep(TimeUnit.SECONDS.toMillis(TTL_SECONDS));
            for (String view : DSE_VIEWS)
            {
                assertThat(cells(node, "rt1" + view)).describedAs(view).isEqualTo(cells(node, "t1" + view));
                assertThat(rows(cluster, "rt1" + view)).describedAs(view).isEqualTo(rows(cluster, "t1" + view));
            }
            Map<String, List<String>> dseRows = dseRows(dse);
            assertLegacyTwinRows(cluster, dseRows);

            for (String view : BUILT_VIEWS)
            {
                rebuild(node, "rt1" + view);
                assertThat(cells(node, "rt1" + view)).describedAs(view).isEqualTo(cells(node, "t1_b" + view.substring(1)));
            }

            // the writes DSE failed are applied, and the base rows with both v and a are the rows of t1_two
            for (String statement : failedOnDse)
                cluster.coordinator(1).execute(statement, ConsistencyLevel.ONE);
            List<String> withBoth = new ArrayList<>();
            for (Object[] row : cluster.coordinator(1).execute("SELECT k, c, v, a FROM v.rt1", ConsistencyLevel.ONE))
            {
                if (row[2] != null && row[3] != null)
                    withBoth.add(Arrays.toString(row));
            }
            assertThat(rows(cluster, "rt1_two")).isEqualTo(withBoth);

            for (String next : new String[]{ "UPGRADING", "NONE" })
            {
                restart(node, next);
                assertLegacyTwinRows(cluster, dseRows);
            }
        }
    }

    @Test
    public void testFilteredLegacyViews68() throws Throwable
    {
        testFilteredLegacyViews(DseViewsNode.FILTERED_DSE_6_8_66, "DSE_6_8");
    }

    @Test
    public void testFilteredLegacyViews69() throws Throwable
    {
        testFilteredLegacyViews(DseViewsNode.FILTERED_DSE_6_9_26, "DSE_6_9");
    }

    @Test
    public void testFilteredLegacyViews51() throws Throwable
    {
        testFilteredLegacyViews(DseViewsNode.FILTERED_DSE_5_1_51, "DSE_5_1");
    }

    /**
     * A node in a DSE mode starts on the files of a DSE node with legacy views that filter on columns outside
     * their primary key and reads them as DSE did, and the writes DSE made give the view cells DSE wrote on twin
     * tables. The writes that move rows out of a view's filter and into it give the rows DSE gave, also in UPGRADING
     * and NONE.
     */
    private static void testFilteredLegacyViews(DseViewsNode dse, String mode) throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(dse, mode))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            assertThat(node.callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion())).isEqualTo(dse.schemaVersion);
            Map<String, List<String>> dseRows = dseRows(dse);
            for (String view : FILTERED_VIEWS)
                assertThat(namedRows(cluster, "f" + view)).describedAs(view).isEqualTo(dseRows.get("f" + view));
            replay(cluster, DseFixtures.filteredViewsWrites("rf"));
            for (String view : FILTERED_VIEWS)
                assertThat(cells(node, "rf" + view)).describedAs(view).isEqualTo(cells(node, "f" + view));

            List<String> membership = new ArrayList<>();
            for (String statement : DseFixtures.filteredViewsWrites("rf"))
            {
                if (MEMBERSHIP_KEYS.contains(writeKey(statement)))
                    membership.add(statement);
            }
            int offset = 0;
            for (String phase : new String[]{ mode, "UPGRADING", "NONE" })
            {
                if (!phase.equals(mode))
                    restart(node, phase);
                offset += 100;
                List<String> moved = new ArrayList<>();
                for (String statement : membership)
                    moved.add(withWriteKey(statement, writeKey(statement) + offset));
                replay(cluster, moved);
                for (String view : FILTERED_VIEWS)
                    assertThat(rowsOfKeys(namedRows(cluster, "rf" + view), MEMBERSHIP_KEYS, offset)).describedAs(phase + ' ' + view)
                                                                                                    .containsExactlyInAnyOrderElementsOf(rowsOfKeys(dseRows.get("f" + view), MEMBERSHIP_KEYS, 0));
            }
        }
    }

    private static int writeKey(String statement)
    {
        Matcher matcher = WRITE_KEY.matcher(statement);
        return matcher.find() ? Integer.parseInt(matcher.group(2)) : -1;
    }

    private static String withWriteKey(String statement, int key)
    {
        return WRITE_KEY.matcher(statement).replaceFirst("$1" + key);
    }

    /**
     * The rows of {@code rows} of a key of {@code keys} plus {@code offset}, with that key.
     */
    private static List<String> rowsOfKeys(List<String> rows, List<Integer> keys, int offset)
    {
        List<String> selected = new ArrayList<>();
        for (String row : rows)
        {
            Matcher matcher = ROW_KEY.matcher(row);
            if (matcher.find() && keys.contains(Integer.parseInt(matcher.group(2)) - offset))
                selected.add(matcher.replaceFirst("$1k=" + (Integer.parseInt(matcher.group(2)) - offset)));
        }
        return selected;
    }

    private static void assertLegacyTwinRows(Cluster cluster, Map<String, List<String>> dseRows)
    {
        for (String view : LEGACY_VIEWS)
            assertThat(namedRows(cluster, "rlt" + view)).describedAs(view).isEqualTo(dseRows.get("lt" + view));
    }

    @Test
    public void testDseModes68() throws Throwable
    {
        testDseModes(DseViewsNode.DSE_6_8_66, "DSE_6_8");
    }

    @Test
    public void testDseModes69() throws Throwable
    {
        testDseModes(DseViewsNode.DSE_6_9_26, "DSE_6_9");
    }

    /**
     * A node in DSE_6_8 or DSE_6_9 on the files of a DSE node with views of both formats has DSE's schema version,
     * reads and compacts the views as DSE does, and refuses changes of views and of their base tables, through
     * UPGRADING; in NONE it takes them.
     */
    private static void testDseModes(DseViewsNode dse, String mode) throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(dse, mode))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            assertThat(node.callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion())).isEqualTo(dse.schemaVersion);
            Map<String, List<String>> dseRows = dseRows(dse);
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));
            assertRefusesViewChanges(cluster, mode);

            for (String view : ALL_VIEWS)
                node.forceCompact("v", view);
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));

            restart(node, "UPGRADING");
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));
            assertRefusesViewChanges(cluster, "UPGRADING after " + mode);

            restart(node, "NONE");
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));
            for (String change : VIEW_CHANGES.keySet())
                cluster.schemaChange(change);
        }
    }

    private static void assertRefusesViewChanges(Cluster cluster, String mode)
    {
        for (Map.Entry<String, List<String>> change : VIEW_CHANGES.entrySet())
            assertThatThrownBy(() -> cluster.coordinator(1).execute(change.getKey(), ConsistencyLevel.ONE))
            .describedAs(change.getKey())
            .hasMessageStartingWith("Refused in storage_compatibility_mode " + mode + ", as DSE nodes apply their own rules to " +
                                    "changes of materialized views and of their base tables: ")
            .hasMessageContainingAll(change.getValue().toArray(new String[0]))
            .hasMessageEndingWith(". Make it once every node runs in storage_compatibility_mode NONE.");
    }

    /**
     * Two nodes with the schema of a DSE node with views, in DSE_6_8, restart one at a time to UPGRADING, then to
     * NONE, and agree on the schema version after each restart.
     */
    @Test
    public void testRollingRestarts() throws Throwable
    {
        DseViewsNode dse = DseViewsNode.DSE_6_8_66;
        try (Cluster cluster = Cluster.build(2)
                                      .withTokenSupplier((TokenSupplier) nodeId -> Collections.singletonList(nodeId == 1 ? dse.token : "0"))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(2, "dc1", "rack1"))
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("cluster_name", "dse_fixture")
                                                        .set("storage_compatibility_mode", "DSE_6_8")
                                                        .set("materialized_views_enabled", true))
                                      .createWithoutStarting())
        {
            install(cluster.get(1), dse);
            Path fixture = DseFixtures.viewsNodeDirectory(dse);
            Path data = Paths.get(((String[]) cluster.get(2).config().get("data_file_directories"))[0]);
            for (String keyspace : new String[]{ SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaConstants.SYSTEM_KEYSPACE_NAME })
                FileUtils.copyDirectory(fixture.resolve(keyspace).toFile(), data.resolve(keyspace).toFile());
            cluster.startup();
            UUID version = assertAgreement(cluster);
            assertThat(version).isEqualTo(dse.schemaVersion);
            for (IInvokableInstance node : new IInvokableInstance[]{ cluster.get(1), cluster.get(2) })
            {
                restart(node, "UPGRADING");
                assertAgreement(cluster);
            }
            for (IInvokableInstance node : new IInvokableInstance[]{ cluster.get(1), cluster.get(2) })
            {
                restart(node, "NONE");
                assertAgreement(cluster);
            }
        }
    }

    private static UUID assertAgreement(Cluster cluster)
    {
        Util.spinAssertEquals(true, () -> cluster.get(1).callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion())
                                                 .equals(cluster.get(2).callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion())), 60);
        return cluster.get(1).callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion());
    }

    /**
     * The rows of each view the DSE node of the fixture returned, as cqlsh printed them: {@code name=value} per column,
     * without the user type column {@code u}, whose text form differs.
     */
    private static Map<String, List<String>> dseRows(DseViewsNode node) throws IOException
    {
        Map<String, List<String>> rows = new HashMap<>();
        List<String> lines = Files.readAllLines(DseFixtures.ROOT.resolve(node.fixture).resolve(node.dir + "-rows.txt"));
        for (int i = 0; i < lines.size(); i++)
        {
            String view = lines.get(i).substring("> SELECT * FROM v.".length());
            String[] names = cqlshCells(lines.get(i + 1));
            List<String> viewRows = new ArrayList<>();
            for (i += 3; !lines.get(i).startsWith("("); i++)
                viewRows.add(namedRow(names, cqlshCells(lines.get(i))));
            rows.put(view, viewRows);
        }
        return rows;
    }

    private static String[] cqlshCells(String line)
    {
        String[] cells = line.split("\\|");
        for (int i = 0; i < cells.length; i++)
            cells[i] = cells[i].trim();
        return cells;
    }

    private static String namedRow(String[] names, Object[] values)
    {
        List<String> cells = new ArrayList<>();
        for (int i = 0; i < names.length; i++)
        {
            if (!names[i].equals("u"))
                cells.add(names[i] + '=' + values[i]);
        }
        return String.join(", ", cells);
    }

    private static List<String> namedRows(Cluster cluster, String view)
    {
        SimpleQueryResult result = cluster.coordinator(1).executeWithResult("SELECT * FROM v." + view, ConsistencyLevel.ONE);
        String[] names = result.names().toArray(new String[0]);
        List<String> rows = new ArrayList<>();
        for (Object[] row : result.toObjectArrays())
            rows.add(namedRow(names, row));
        return rows;
    }

    private static List<String> rows(Cluster cluster, String view)
    {
        List<String> rows = new ArrayList<>();
        for (Object[] row : cluster.coordinator(1).execute("SELECT * FROM v." + view, ConsistencyLevel.ONE))
            rows.add(Arrays.toString(row));
        return rows;
    }

    // builds the view again from its base, as the view builder does
    private static void rebuild(IInvokableInstance node, String view)
    {
        node.runOnInstance(() -> {
            Keyspace keyspace = Keyspace.open("v");
            keyspace.getColumnFamilyStore(view).truncateBlocking();
            SystemKeyspace.setViewRemoved("v", view);
            keyspace.viewManager.getByName(view).build();
        });
        Util.spinAssertEquals(true, () -> node.callOnInstance(() -> SystemKeyspace.isViewBuilt("v", view)), 60);
        node.flush("v");
    }

    /**
     * A node in a DSE mode refuses to start, naming each, with views it can't maintain as DSE did.
     */
    @Test
    public void testStartRefusals() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(DseViewsNode.DSE_6_8_66, "DSE_6_8"))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            node.executeInternal("DELETE FROM system.built_views WHERE keyspace_name = 'v' AND view_name = 'lt_sub'");
            node.executeInternal("INSERT INTO system.view_builds_in_progress (keyspace_name, view_name, start_token, end_token, last_token, keys_built) " +
                                 "VALUES ('v', 'lt_keyonly', '0', '10', '5', 1)");
            // a legacy view DSE creates and this release doesn't maintain
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'rlt_v'");
            node.executeInternal("UPDATE system_schema.columns SET kind = 'clustering', position = 2, clustering_order = 'asc' " +
                                 "WHERE keyspace_name = 'v' AND table_name = 'rlt_v' AND column_name = 'a'");
            // views of both formats that filter with LIKE, which DSE takes with a SASI index, also nested
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND v LIKE ''1%''' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'lt_v'");
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND c IS NOT NULL AND (v = ''0'' OR (v IS NOT NULL AND v LIKE ''1%''))' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 't1_v'");
            // views of both formats that filter with OR, which DSE evaluates as AND
            node.executeInternal("UPDATE system_schema.views SET where_clause = '(k IS NOT NULL OR c IS NOT NULL) AND c IS NOT NULL' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'rlt_keyonly'");
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND (c IS NOT NULL OR v IS NOT NULL)' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 't1_keyonly'");
            node.flush(SchemaConstants.SCHEMA_KEYSPACE_NAME);
            node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            node.shutdown().get();
            assertThatThrownBy(node::startup).hasMessageContainingAll("materialized view v.lt_sub isn't built on this node",
                                                                     "materialized view v.lt_keyonly is being built on this node",
                                                                     "materialized view v.rlt_v has more than one regular base column in its primary key",
                                                                     "materialized view v.lt_v filters with LIKE",
                                                                     "materialized view v.t1_v filters with LIKE",
                                                                     "materialized view v.rlt_keyonly filters with OR",
                                                                     "materialized view v.t1_keyonly filters with OR");
        }
    }

    /**
     * Makes the writes of the fixture on the base table {@code base}, except those in {@code skipped}.
     */
    private static void replay(Cluster cluster, String base, List<String> skipped) throws IOException, InterruptedException
    {
        List<String> statements = new ArrayList<>(DseFixtures.viewsWrites(base));
        statements.removeAll(skipped);
        replay(cluster, statements);
    }

    /**
     * Makes the writes {@code statements}, with the {@code -- flush} and {@code -- sleep <seconds>} lines of the
     * fixtures, and flushes.
     */
    private static void replay(Cluster cluster, List<String> statements) throws InterruptedException
    {
        for (String statement : statements)
        {
            if (statement.equals("-- flush"))
                cluster.get(1).flush("v");
            else if (statement.startsWith("-- sleep "))
                Thread.sleep(1000L * Integer.parseInt(statement.substring("-- sleep ".length())));
            else
                cluster.coordinator(1).execute(statement, ConsistencyLevel.ONE);
        }
        cluster.get(1).flush("v");
    }

    /**
     * The contents of the sstables of a table, merged: the partition key, clustering, primary key liveness, row
     * deletion and cells of each row, with timestamps and TTLs but without local deletion times, which depend on when
     * the write was made.
     */
    private static List<String> cells(IInvokableInstance node, String table)
    {
        return node.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open("v").getColumnFamilyStore(table);
            TableMetadata metadata = cfs.metadata();
            List<ISSTableScanner> scanners = cfs.getLiveSSTables().stream().map(SSTableReader::getScanner).collect(Collectors.toList());
            List<String> lines = new ArrayList<>();
            if (scanners.isEmpty())
                return lines;
            try (UnfilteredPartitionIterator partitions = UnfilteredPartitionIterators.merge(scanners, UnfilteredPartitionIterators.MergeListener.NOOP))
            {
                while (partitions.hasNext())
                {
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        String key = metadata.partitionKeyType.getString(partition.partitionKey().getKey());
                        if (!partition.partitionLevelDeletion().isLive())
                            lines.add(key + " partition deletion@" + partition.partitionLevelDeletion().markedForDeleteAt());
                        if (!partition.staticRow().isEmpty())
                            lines.add(key + ' ' + describe(metadata, partition.staticRow()));
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            lines.add(key + ' ' + (unfiltered.isRow() ? describe(metadata, (Row) unfiltered)
                                                                      : describe(metadata, (RangeTombstoneMarker) unfiltered)));
                        }
                    }
                }
            }
            return lines;
        });
    }

    private static String describe(TableMetadata metadata, Row row)
    {
        StringBuilder builder = new StringBuilder(row.clustering().toString(metadata));
        builder.append(" liveness=");
        if (row.primaryKeyLivenessInfo().isEmpty())
            builder.append('-');
        else
            builder.append(row.primaryKeyLivenessInfo().timestamp()).append(row.primaryKeyLivenessInfo().isExpiring() ? " ttl=" + row.primaryKeyLivenessInfo().ttl() : "");
        builder.append(" deletion=").append(row.deletion().isLive() ? "-" : row.deletion().time().markedForDeleteAt() + (row.deletion().isShadowable() ? " shadowable" : ""));
        for (ColumnData data : row)
        {
            if (data.column().isComplex())
            {
                ComplexColumnData complex = (ComplexColumnData) data;
                if (!complex.complexDeletion().isLive())
                    builder.append(' ').append(data.column().name).append(" deleted@").append(complex.complexDeletion().markedForDeleteAt());
                for (Cell<?> cell : complex)
                    builder.append(' ').append(describe(cell));
            }
            else
            {
                builder.append(' ').append(describe((Cell<?>) data));
            }
        }
        return builder.toString();
    }

    private static String describe(TableMetadata metadata, RangeTombstoneMarker marker)
    {
        String bound = marker.clustering().toString(metadata) + ' ' + marker.kind();
        if (marker.isBoundary())
            return bound + " close@" + marker.closeDeletionTime(false).markedForDeleteAt() + " open@" + marker.openDeletionTime(false).markedForDeleteAt();
        return bound + (marker.isOpen(false) ? " open@" + marker.openDeletionTime(false).markedForDeleteAt() : " close@" + marker.closeDeletionTime(false).markedForDeleteAt());
    }

    private static String describe(Cell<?> cell)
    {
        String name = cell.column().name + (cell.path() == null ? "" : "[" + ByteBufferUtil.bytesToHex(cell.path().get(0)) + ']');
        if (cell.isTombstone())
            return name + '@' + cell.timestamp() + " deleted";
        return name + '@' + cell.timestamp() + (cell.isExpiring() ? " ttl=" + cell.ttl() : "") + " = " + ByteBufferUtil.bytesToHex(cell.buffer());
    }

    private static void restart(IInvokableInstance node, String mode) throws Exception
    {
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", mode);
        node.startup();
    }

    /**
     * A one-node cluster in {@code mode} whose node, not started, has the files of {@code dse}.
     */
    private static Cluster cluster(DseViewsNode dse, String mode) throws IOException
    {
        Cluster cluster = Cluster.build(1)
                                 .withTokenSupplier((TokenSupplier) nodeId -> Collections.singletonList(dse.token))
                                 .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(1, "dc1", "rack1"))
                                 .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                   .set("cluster_name", "dse_fixture")
                                                   .set("storage_compatibility_mode", mode)
                                                   .set("materialized_views_enabled", true)
                                                   .set("sstable", ImmutableMap.of("selected_format", mode.equals("DSE_5_1") ? "big" : "bti"))
                                                   .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                 .createWithoutStarting();
        install(cluster.get(1), dse);
        return cluster;
    }

    private static void install(IInvokableInstance node, DseViewsNode dse) throws IOException
    {
        Path fixture = DseFixtures.viewsNodeDirectory(dse);
        Path data = Paths.get(((String[]) node.config().get("data_file_directories"))[0]);
        for (String keyspace : new String[]{ SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaConstants.SYSTEM_KEYSPACE_NAME, "v" })
            FileUtils.copyDirectory(fixture.resolve(keyspace).toFile(), data.resolve(keyspace).toFile());
        // DSE 5.1 keeps its node metadata in system.local and system.peers
        if (Files.exists(fixture.resolve("nodes")))
            FileUtils.copyDirectory(fixture.resolve("nodes").toFile(), new File((String) node.config().get("metadata_directory"), "nodes"));
    }
}
