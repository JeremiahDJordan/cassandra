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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.service.snapshot.SnapshotManifest;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Node 2 can't write the manifest or the schema of the snapshots of a table, as with a full disk.
 */
public class SnapshotFailureTest extends TestBaseImpl
{
    private static final int ROWS = 10;
    private static final String FULL_DEVICE = "/dev/full";

    @After
    public void clear()
    {
        Failure.table = null;
        Failure.schema = false;
    }

    @Test
    public void testTruncate() throws IOException
    {
        try (Cluster cluster = start())
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage().contains("Unable to create snapshot"));
            createTable(cluster, "tbl");
            Failure.table = "tbl";
            assertThatThrownBy(() -> truncate(cluster)).hasMessageContaining("Truncate failed on replica");
            assertEquals(ROWS, rows(cluster, "tbl"));

            Failure.table = null;
            truncate(cluster);
            assertEquals(0, rows(cluster, "tbl"));
        }
    }

    /**
     * The disk is full once the file for the schema was opened.
     */
    @Test
    public void testTruncateWithFailedSchemaWrite() throws IOException
    {
        assumeTrue(new File(FULL_DEVICE).exists());
        try (Cluster cluster = start())
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage().contains("Unable to create snapshot"));
            createTable(cluster, "tbl");
            Failure.schema = true;
            Failure.table = "tbl";
            assertThatThrownBy(() -> truncate(cluster)).hasMessageContaining("Truncate failed on replica");
            assertEquals(ROWS, rows(cluster, "tbl"));
        }
    }

    /**
     * The snapshot of a legacy index is below the directory of a snapshot of its table.
     */
    @Test
    public void testScrubOfLegacyIndex() throws IOException
    {
        try (Cluster cluster = start())
        {
            createTable(cluster, "tbl");
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD v int"));
            cluster.schemaChange(withKeyspace("CREATE INDEX idx ON %s.tbl (v) USING 'legacy_local_table'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (id, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
            cluster.get(2).flush(KEYSPACE);

            Failure.table = "tbl";
            cluster.get(2).nodetoolResult("scrub", KEYSPACE, "tbl.idx").asserts().failure().errorContains("No space left on device");
            Failure.table = null;
            cluster.get(2).runOnInstance(() -> SnapshotManager.instance.restart(true));
            assertTrue(cluster.get(2).callOnInstance(() -> SnapshotManager.instance.getSnapshots(KEYSPACE).isEmpty()));
        }
    }

    @Test
    public void testNodetoolSnapshot() throws IOException
    {
        try (Cluster cluster = start())
        {
            createTable(cluster, "tbl");
            createTable(cluster, "other");
            Failure.table = "tbl";
            cluster.get(2).nodetoolResult("snapshot", "-t", "snap", KEYSPACE).asserts().failure().errorContains("No space left on device");
            Failure.table = null;

            // loads the snapshots from disk, as a restart of the node does
            cluster.get(2).runOnInstance(() -> SnapshotManager.instance.restart(true));
            assertTrue(cluster.get(2).callOnInstance(() -> SnapshotManager.instance.exists(KEYSPACE, "other", "snap")));
            assertFalse(cluster.get(2).callOnInstance(() -> SnapshotManager.instance.exists(KEYSPACE, "tbl", "snap")));
        }
    }

    /**
     * Node 2 keeps the data files of the dropped table, from which it can be restored.
     */
    @Test
    public void testDropTable() throws IOException
    {
        try (Cluster cluster = start())
        {
            createTable(cluster, "tbl");
            cluster.get(2).flush(KEYSPACE);
            File directory = tableDirectories(cluster, "tbl").get(0);

            Failure.table = "tbl";
            cluster.schemaChange(withKeyspace("DROP TABLE %s.tbl"));
            assertTrue(dataFiles(directory) > 0);
            assertEquals(0, new File(directory, "snapshots").tryListNames().length);
            Failure.table = null;

            ClusterUtils.stopUnchecked(cluster.get(2));
            cluster.get(2).startup();
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY)"));
            assertEquals(0, rows(cluster, "tbl"));
            cluster.get(2).nodetoolResult("import", "--copy-data", KEYSPACE, "tbl", directory.path()).asserts().success();
            assertEquals(ROWS, rows(cluster, "tbl"));
        }
    }

    @Test
    public void testDropTableWithStopPolicy() throws IOException
    {
        try (Cluster cluster = start("stop"))
        {
            createTable(cluster, "tbl");
            Failure.table = "tbl";
            cluster.schemaChange(withKeyspace("DROP TABLE %s.tbl"));
            await().atMost(1, TimeUnit.MINUTES).until(() -> !cluster.get(2).callOnInstance(() -> StorageService.instance.isGossipActive()));
            assertFalse(cluster.get(2).callOnInstance(() -> Schema.instance.getKeyspaceMetadata(KEYSPACE).hasTable("tbl")));
        }
    }

    private static List<File> tableDirectories(Cluster cluster, String table)
    {
        List<File> directories = new ArrayList<>();
        for (String directory : (String[]) cluster.get(2).config().get("data_file_directories"))
            for (File tableDirectory : new File(directory, KEYSPACE).tryList())
                if (tableDirectory.name().startsWith(table + '-') && dataFiles(tableDirectory) > 0)
                    directories.add(tableDirectory);
        return directories;
    }

    private static int dataFiles(File directory)
    {
        return directory.tryList((dir, name) -> name.endsWith("-Data.db")).length;
    }

    private static Cluster start() throws IOException
    {
        return start("ignore");
    }

    private static Cluster start(String diskFailurePolicy) throws IOException
    {
        return init(Cluster.build(2)
                           .withDataDirCount(1)
                           .withConfig(config -> config.with(GOSSIP, NETWORK).set("disk_failure_policy", diskFailurePolicy))
                           .withInstanceInitializer(BBHelper::install)
                           .start());
    }

    private static void createTable(Cluster cluster, String table)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (id int PRIMARY KEY)"));
        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (id) VALUES (?)"), ConsistencyLevel.ALL, i);
    }

    private static void truncate(Cluster cluster)
    {
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
    }

    private static int rows(Cluster cluster, String table)
    {
        return cluster.get(2).executeInternal(withKeyspace("SELECT id FROM %s." + table)).length;
    }

    @Shared
    public static class Failure
    {
        public static volatile String table;
        public static volatile boolean schema;
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber != 2)
                return;
            new ByteBuddy().rebase(SnapshotManifest.class)
                           .method(named("serializeToJsonFile"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void serializeToJsonFile(@Argument(0) File manifestFile, @SuperCall Callable<Void> zuper) throws Exception
        {
            boolean fails = Failure.table != null && manifestFile.path().contains('/' + Failure.table + '-');
            if (fails && !Failure.schema)
                throw new IOException("No space left on device");
            zuper.call();
            if (fails)
                Files.createSymbolicLink(new File(manifestFile.parent(), "schema.cql").toPath(), Path.of(FULL_DEVICE));
        }
    }
}
