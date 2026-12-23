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


package org.apache.cassandra.distributed.upgrade;

import java.io.IOException;
import java.net.URL;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Predicate;

import com.google.common.collect.Maps;
import org.apache.commons.lang3.ArrayUtils;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.Hex;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes SAI indexes in Apache Cassandra's format on a node of this build and loads them on an Apache node.
 */
public abstract class ApacheIndexFormatTestBase extends ApacheMixedClusterTestBase
{
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    protected static Path tableDir(IInstanceConfig config, String table) throws IOException
    {
        try (DirectoryStream<Path> dirs = Files.newDirectoryStream(Paths.get(((String[]) config.get("data_file_directories"))[0], KEYSPACE)))
        {
            for (Path dir : dirs)
            {
                if (dir.getFileName().toString().startsWith(table + '-'))
                    return dir;
            }
        }
        throw new NoSuchElementException("No directory of table " + table);
    }

    /**
     * Checks that Apache rebuilds the indexes, with segments of the same rows, into the bytes this build wrote: the
     * files staged in {@code stagedDir}, which the rebuild replaces in {@code tableDir}.
     */
    protected static void assertRebuildWritesSameBytes(IInvokableInstance node, String table, Path stagedDir, Path tableDir, long segmentRows, List<String> indexes) throws Throwable
    {
        node.runOnInstance(() -> {
            try
            {
                Class.forName("org.apache.cassandra.index.sai.disk.v1.segment.SegmentBuilder")
                     .getMethod("updateLastValidSegmentRowId", long.class)
                     .invoke(null, segmentRows);
            }
            catch (ReflectiveOperationException e)
            {
                throw new RuntimeException(e);
            }
        });
        Map<String, String> written = saiFiles(stagedDir);
        Map<String, Object> keys = fileKeys(tableDir, written.keySet()::contains);
        for (String index : indexes)
            node.nodetoolResult("rebuild_index", KEYSPACE, table, index).asserts().success();

        Map<String, String> rebuilt = saiFiles(tableDir);
        rebuilt.keySet().retainAll(written.keySet());
        assertThat(Maps.difference(written, rebuilt).entriesDiffering().keySet()).as("files rewritten differently").isEmpty();
        assertThat(rebuilt.keySet()).as("files rewritten").isEqualTo(written.keySet());
        Map<String, Object> rebuiltKeys = fileKeys(tableDir, written.keySet()::contains);
        assertThat(keys.keySet()).as("files replaced").allMatch(name -> !keys.get(name).equals(rebuiltKeys.get(name)));
    }

    /**
     * The checksums of the SAI files in {@code directory}, by name.
     */
    protected static Map<String, String> saiFiles(Path directory) throws IOException, NoSuchAlgorithmException
    {
        Map<String, String> files = new TreeMap<>();
        try (DirectoryStream<Path> paths = Files.newDirectoryStream(directory))
        {
            for (Path path : paths)
            {
                if (path.getFileName().toString().contains("-SAI+"))
                    files.put(path.getFileName().toString(), Hex.bytesToHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path))));
            }
        }
        assertThat(files).isNotEmpty();
        return files;
    }

    /**
     * Writes sstables of the tables in Apache Cassandra's SAI format on a node of this build in
     * storage_compatibility_mode CASSANDRA_5, and copies the files of each table to its own directory, whose TOCs
     * list exactly their files.
     */
    protected Path writeInApacheFormat(Consumer<Consumer<String>> schema, Consumer<IInvokableInstance> write, String... tables) throws Throwable
    {
        Path files = temporaryFolder.newFolder().toPath();
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> {
                                          config.set("storage_compatibility_mode", "CASSANDRA_5");
                                          oneDataDirectory(config);
                                      })
                                      .start())
        {
            schema.accept(cluster::schemaChange);
            // the copied directories hold only the files of live sstables
            cluster.get(1).nodetoolResult("disableautocompaction", KEYSPACE).asserts().success();
            write.accept(cluster.get(1));
            cluster.get(1).flush(KEYSPACE);

            for (String table : tables)
            {
                Path tableFiles = Files.createDirectory(files.resolve(table));
                List<String> dirs = cluster.get(1).callOnInstance(() -> {
                    List<String> paths = new ArrayList<>();
                    for (File dir : Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getDirectories().getCFDirectories())
                        paths.add(dir.absolutePath());
                    return paths;
                });
                for (String dir : dirs)
                {
                    try (DirectoryStream<Path> paths = Files.newDirectoryStream(Paths.get(dir)))
                    {
                        for (Path path : paths)
                        {
                            if (Files.isRegularFile(path))
                                Files.copy(path, tableFiles.resolve(path.getFileName()));
                        }
                    }
                }
                assertTableOfContentsListsFiles(tableFiles);
            }
        }
        return files;
    }

    /**
     * Starts an Apache Cassandra node with the schema, stops it, copies the files of each table to its directory,
     * restarts it, checks that it built no index and that the checksums of the index files are valid, then runs the
     * checks.
     */
    protected static void loadOnApache(Path files, Consumer<Consumer<String>> schema, ApacheChecks checks, String... tables) throws Throwable
    {
        // the Apache node loads the validation below from this build's test classes, after its own classes
        Versions.Version apache = apacheVersion();
        URL testClasses = ApacheIndexFormatTestBase.class.getProtectionDomain().getCodeSource().getLocation();
        Versions.Version apacheWithTests = new Versions.Version(apache.version, ArrayUtils.add(apache.classpath, testClasses));
        try (UpgradeableCluster cluster = startCluster(1, config -> oneDataDirectory(config.set("uuid_sstable_identifiers_enabled", true)), apacheWithTests))
        {
            schema.accept(cluster::schemaChange);
            IInvokableInstance node = (IInvokableInstance) cluster.get(1);
            Map<String, Path> tableDirs = new HashMap<>();
            for (String table : tables)
                tableDirs.put(table, tableDir(node.config(), table));
            long mark = node.logs().mark();
            node.shutdown().get();
            // the sstables, with their index files, as a node of this build writes them
            for (String table : tables)
            {
                try (DirectoryStream<Path> paths = Files.newDirectoryStream(files.resolve(table)))
                {
                    for (Path path : paths)
                        Files.copy(path, tableDirs.get(table).resolve(path.getFileName()));
                }
            }
            Map<String, Map<String, Object>> keys = new HashMap<>();
            for (String table : tables)
                keys.put(table, fileKeys(tableDirs.get(table), name -> name.contains("-SAI+")));
            node.startup();

            assertThat(node.logs().grep(mark, "initial index builds").getResult()).isEmpty();
            for (String table : tables)
                assertThat(fileKeys(tableDirs.get(table), name -> name.contains("-SAI+"))).as("index files of %s kept", table).isEqualTo(keys.get(table));
            for (String table : tables)
            {
                assertThat(node.callOnInstance(() -> {
                    ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
                    return cfs.indexManager.validateSSTableAttachedIndexes(cfs.getLiveSSTables(), true, true);
                })).isTrue();
            }
            checks.check(cluster, node, tableDirs);
        }
    }

    // which vector indexes require, on Apache and in the mode
    protected static void oneDataDirectory(IInstanceConfig config)
    {
        config.set("data_file_directories", new String[]{ ((String[]) config.get("data_file_directories"))[0] });
    }

    protected interface ApacheChecks
    {
        void check(UpgradeableCluster cluster, IInvokableInstance node, Map<String, Path> tableDirs) throws Throwable;
    }

    /**
     * Checks that the TOC of each sstable in {@code directory} lists exactly its files there, but for the PartitionToSize
     * file of a skinny table, which Apache Cassandra writes and doesn't list either.
     */
    protected static void assertTableOfContentsListsFiles(Path directory) throws IOException
    {
        try (DirectoryStream<Path> tocs = Files.newDirectoryStream(directory, "*-TOC.txt"))
        {
            for (Path toc : tocs)
            {
                String prefix = toc.getFileName().toString().replace("TOC.txt", "");
                List<String> listed = Files.readAllLines(toc);
                boolean skinny = !listed.contains("SAI+aa+ClusteringKeyBlocks.db");
                List<String> components = new ArrayList<>();
                try (DirectoryStream<Path> paths = Files.newDirectoryStream(directory))
                {
                    for (Path path : paths)
                    {
                        String name = path.getFileName().toString();
                        if (name.startsWith(prefix) && !(skinny && name.endsWith("+PartitionToSize.db")))
                            components.add(name.substring(prefix.length()));
                    }
                }
                assertThat(listed).as(toc.toString()).containsExactlyInAnyOrderElementsOf(components);
            }
        }
    }

    /**
     * The file keys (inodes) and modification times of the files in {@code directory} whose names {@code names}
     * accepts, which a rewrite changes.
     */
    protected static Map<String, Object> fileKeys(Path directory, Predicate<String> names) throws IOException
    {
        Map<String, Object> keys = new HashMap<>();
        try (DirectoryStream<Path> paths = Files.newDirectoryStream(directory))
        {
            for (Path path : paths)
            {
                if (!names.test(path.getFileName().toString()))
                    continue;
                BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class);
                keys.put(path.getFileName().toString(), List.of(attributes.fileKey(), attributes.lastModifiedTime()));
            }
        }
        assertThat(keys).isNotEmpty();
        return keys;
    }

    protected static List<Object> pks(Object[][] rows)
    {
        List<Object> pks = new ArrayList<>(rows.length);
        for (Object[] row : rows)
            pks.add(row[0]);
        return pks;
    }

    protected static List<Object> pks(int rows, IntPredicate filter)
    {
        List<Object> pks = new ArrayList<>();
        for (int pk = 0; pk < rows; pk++)
        {
            if (filter.test(pk))
                pks.add(pk);
        }
        return pks;
    }
}
