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

package org.apache.cassandra.io.sstable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.compaction.SSTableCursor;
import org.apache.cassandra.io.sstable.compaction.SortedStringTableCursor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.bti.BtiTableReader;
import org.apache.cassandra.io.sstable.format.bti.ScrubPartitionIterator;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@RunWith(Parameterized.class)
public class SSTableWithZeroCopyMetadataTest
{
    private final static Logger logger = LoggerFactory.getLogger(SSTableWithZeroCopyMetadataTest.class);

    private static final String KEYSPACE = "ZeroCopyStreamingTest";
    private static final String TABLE = "Standard1";

    private static final Path UNCOMPRESSED_DATA_DIR = Paths.get("test/data/zcs/uncompressed");
    private static final Path COMPRESSED_DATA_DIR = Paths.get("test/data/zcs/compressed");

    private static final List<Long> skippedCacheLengths = new CopyOnWriteArrayList<>();

    @Parameterized.Parameters(name = "compressed={0}, diskAccessMode={1}")
    public static Object[] parameters()
    {
        return new Object[][]{ { false, Config.DiskAccessMode.standard },
                               { false, Config.DiskAccessMode.mmap },
                               { true, Config.DiskAccessMode.standard },
                               { true, Config.DiskAccessMode.mmap } };
    }

    @Parameterized.Parameter(0)
    public boolean compressed;

    @Parameterized.Parameter(1)
    public Config.DiskAccessMode diskAccessMode;

    private Path dataDir;
    private Path tableDataDir;
    private TableMetadataRef metadataRef;
    private ColumnFamilyStore realm;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.partitioner = Murmur3Partitioner.class.getName();
            return config;
        });
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        StorageService.instance.initServer();
    }

    @Before
    public void beforeTest() throws IOException
    {
        DatabaseDescriptor.setDiskAccessMode(diskAccessMode);
        dataDir = Files.createTempDirectory("zcs-" + (compressed ? "compressed" : "uncompressed"));
        FileUtils.copyDirectory((compressed ? COMPRESSED_DATA_DIR : UNCOMPRESSED_DATA_DIR).toFile(), dataDir.toFile());
        tableDataDir = dataDir.resolve(KEYSPACE).resolve(TABLE);
        metadataRef = Schema.instance.getTableMetadataRef(KEYSPACE, TABLE);
        realm = ColumnFamilyStore.getIfExists(metadataRef.keyspace, metadataRef.name);
        realm.disableAutoCompaction();
    }

    @After
    public void afterTest() throws IOException
    {
        realm.truncateBlockingWithoutSnapshot();
    }

    @Test
    public void testStreamingEntireSSTables() throws ExecutionException, InterruptedException
    {
        DatabaseDescriptor.getRawConfig().stream_entire_sstables = true;
        testStreamingSSTables();
    }

    @Test
    public void testStreamingPartialSSTables() throws ExecutionException, InterruptedException
    {
        DatabaseDescriptor.getRawConfig().stream_entire_sstables = false;
        testStreamingSSTables();
    }

    private void testStreamingSSTables() throws ExecutionException, InterruptedException
    {
        SSTableLoader.Client client = new SSTableLoader.Client()
        {
            @Override
            public void init(String keyspace)
            {
                for (Replica replica : StorageService.instance.getLocalReplicas(keyspace))
                    addRangeForEndpoint(replica.range(), FBUtilities.getBroadcastAddressAndPort());
            }

            @Override
            public TableMetadataRef getTableMetadata(String tableName)
            {
                return metadataRef;
            }
        };
        try
        {
            SSTableLoader loader = new SSTableLoader(new File(tableDataDir), client, new OutputHandler.LogOutput(logger));
            loader.stream().get();
        }
        finally
        {
            client.stop();
        }
        assertThat(realm.getLiveSSTables()).hasSize(4);

        realm.forceMajorCompaction();

        assertThat(realm.getLiveSSTables()).hasSizeLessThan(4);
    }


    @Test
    public void testIterations()
    {
        LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
            Descriptor desc = Descriptor.fromFilename(file);
            SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, false);
            assertThatCode(() -> {
                assertThat(sstable.getSSTableMetadata().zeroCopyMetadata.exists()).isTrue();
                try
                {
                    checkSSTableReader(sstable);
                    checkVerifier(sstable);
                    checkScrubber(sstable);
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
                finally
                {
                    if (sstable.selfRef().globalCount() > 0) sstable.selfRef().release();
                }
            }).describedAs(sstable.toString()).doesNotThrowAnyException();
        });
    }

    /**
     * Compaction reads each slice from its first partition, not from the start of the original sstable's data.
     */
    @Test
    public void testCompaction()
    {
        realm.importNewSSTables(Collections.singleton(tableDataDir.toString()), false, false, false, false, false, false, false);
        assertThat(realm.getLiveSSTables()).allMatch(sstable -> sstable.getSSTableMetadata().zeroCopyMetadata.exists());
        List<FilteredPartition> partitions = Util.getAll(Util.cmd(realm).build());
        assertThat(partitions).isNotEmpty();

        realm.forceMajorCompaction();

        assertThat(realm.getLiveSSTables()).noneMatch(sstable -> sstable.getSSTableMetadata().zeroCopyMetadata.exists());
        assertThat(Util.getAll(Util.cmd(realm).build())).hasSameSizeAs(partitions);
    }

    /**
     * A compaction cursor or a scanner over a token range that misses a slice returns no data and reads nothing.
     */
    @Test
    public void testRangeOutsideSlice()
    {
        LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
            Descriptor desc = Descriptor.fromFilename(file);
            SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, false);
            Range<Token> range = new Range<>(sstable.getLast().getToken(), new Murmur3Partitioner.LongToken(Long.MAX_VALUE));
            assertThatCode(() -> {
                try (SortedStringTableCursor cursor = new SortedStringTableCursor(sstable, range))
                {
                    assertThat(cursor.advance()).isEqualTo(SSTableCursor.Type.EXHAUSTED);
                    try (ISSTableScanner scanner = sstable.getScanner(range))
                    {
                        assertThat(scanner.hasNext()).isFalse();
                        assertThat(scanner.getBytesScanned()).isZero();
                    }
                }
                finally
                {
                    if (sstable.selfRef().globalCount() > 0) sstable.selfRef().release();
                }
            }).describedAs(sstable.toString()).doesNotThrowAnyException();
        });
    }

    /**
     * A slice whose filter is missing is opened with a filter rebuilt from the slice's keys.
     */
    @Test
    public void testWithoutFilter()
    {
        LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
            Descriptor desc = Descriptor.fromFilename(file);
            desc.fileFor(Components.FILTER).delete();
            SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, true);
            assertThatCode(() -> {
                try
                {
                    long keys = sstable.getSSTableMetadata().zeroCopyMetadata.estimatedKeys();
                    assertThat(((SSTableReaderWithFilter) sstable).getFilterOffHeapSize()).isEqualTo(FilterFactory.getFilterOffHeapSize(keys, metadataRef.get().params.bloomFilterFpChance));
                    checkSSTableReader(sstable);
                }
                finally
                {
                    if (sstable.selfRef().globalCount() > 0) sstable.selfRef().release();
                }
            }).describedAs(sstable.toString()).doesNotThrowAnyException();
        });
    }

    /**
     * The key range read without opening the sstable (what {@code sstablemetadata} prints) must be the one of the
     * slice, not the one of the partition index the slice shares with the original sstable.
     */
    @Test
    public void testReadKeyRange()
    {
        AtomicInteger narrowed = new AtomicInteger();
        LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
            Descriptor desc = Descriptor.fromFilename(file);
            SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, false);
            assertThatCode(() -> {
                try
                {
                    ZeroCopyMetadata zeroCopyMetadata = StatsComponent.load(desc).statsMetadata().zeroCopyMetadata;
                    assertThat(zeroCopyMetadata.exists()).isTrue();
                    IPartitioner partitioner = sstable.getPartitioner();

                    Pair<DecoratedKey, DecoratedKey> keyRange = desc.getFormat().getReaderFactory().readKeyRange(desc, partitioner, zeroCopyMetadata);
                    assertThat(keyRange.left).isEqualTo(partitioner.decorateKey(zeroCopyMetadata.firstKey())).isEqualTo(sstable.getFirst());
                    assertThat(keyRange.right).isEqualTo(partitioner.decorateKey(zeroCopyMetadata.lastKey())).isEqualTo(sstable.getLast());

                    // without the zero-copy metadata, the key range is the one of the whole partition index
                    Pair<DecoratedKey, DecoratedKey> indexKeyRange = desc.getFormat().getReaderFactory().readKeyRange(desc, partitioner);
                    assertThat(indexKeyRange.left).isLessThanOrEqualTo(keyRange.left);
                    assertThat(indexKeyRange.right).isGreaterThanOrEqualTo(keyRange.right);
                    if (!indexKeyRange.equals(keyRange))
                        narrowed.incrementAndGet();
                }
                finally
                {
                    if (sstable.selfRef().globalCount() > 0) sstable.selfRef().release();
                }
            }).describedAs(sstable.toString()).doesNotThrowAnyException();
        });
        // at least one of the test sstables is a slice that does not cover its whole partition index
        assertThat(narrowed.get()).isPositive();
    }

    /**
     * Moving the start of a slice, as compaction with early open does, drops from the page cache only the part of the
     * data file before the new start: nothing when the new start is in the slice's first chunk.
     */
    @Test
    public void testDropPageCacheOnNewStart() throws Throwable
    {
        Injection recordSkipCache = Injections.newCustom("record_skip_cache")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(ChannelProxy.class).onMethod("trySkipCache"))
                                              .add(ActionBuilder.newActionBuilder().actions().doAction(SSTableWithZeroCopyMetadataTest.class.getName() + ".recordSkipCache($2)"))
                                              .build();
        Injections.inject(recordSkipCache);
        try
        {
            AtomicInteger dropped = new AtomicInteger();
            LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
                Descriptor desc = Descriptor.fromFilename(file);
                dropped.addAndGet(dropPageCacheOnNewStart(desc, sstable -> sstable.firstKeyBeyond(sstable.getFirst())));
                dropped.addAndGet(dropPageCacheOnNewStart(desc, SSTableReader::getLast));
            });
            assertThat(dropped.get()).isPositive();
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    /**
     * @return the number of parts of the data file dropped from the page cache
     */
    private int dropPageCacheOnNewStart(Descriptor desc, Function<SSTableReader, DecoratedKey> newStart)
    {
        SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, false);
        if (sstable.getDataFileSliceDescriptor().sliceStart == 0 || sstable.getFirst().equals(sstable.getLast()))
        {
            sstable.selfRef().release();
            return 0;
        }

        SSTableReader movedStart = sstable.cloneWithNewStart(newStart.apply(sstable));
        skippedCacheLengths.clear();
        sstable.selfRef().release();
        try
        {
            // waits for the instance tidier of the released reader, which drops the page cache
            LifecycleTransaction.waitForDeletions();
            assertThat(skippedCacheLengths).describedAs(sstable.toString()).allMatch(length -> length > 0 && length < sstable.onDiskLength());
            return skippedCacheLengths.size();
        }
        finally
        {
            movedStart.selfRef().release();
        }
    }

    public static void recordSkipCache(long length)
    {
        skippedCacheLengths.add(length);
    }

    private void checkScrubber(SSTableReader sstable)
    {
        IScrubber.Options options = IScrubber.options()
                                             .skipCorrupted(false)
                                             .checkData(true)
                                             .reinsertOverflowedTTLRows(false)
                                             .build();
        try (IScrubber scrubber = sstable.descriptor.getFormat().getScrubber(realm, LifecycleTransaction.offline(OperationType.SCRUB, sstable), new OutputHandler.LogOutput(), options))
        {
            IScrubber.ScrubResult result = scrubber.scrubWithResult();
            assertThat(result.badPartitions).isZero();
        }
    }

    private void checkVerifier(SSTableReader sstable)
    {
        IVerifier.Options options = IVerifier.options()
                                             .extendedVerification(true)
                                             .checkVersion(false)
                                             .quick(false)
                                             .build();

        try (IVerifier verifier = sstable.getVerifier(realm, new OutputHandler.LogOutput(), false, options))
        {
            verifier.verify();
        }
    }

    private void checkSSTableReader(SSTableReader sstable) throws IOException
    {
        List<DecoratedKey> keys = new ArrayList<>();
        try (RandomAccessReader dataReader = sstable.openDataReader(ReadPattern.SEQUENTIAL))
        {
            checkAllKeysIterator(sstable, dataReader, keys);
            checkSrubPartitionsIterator(sstable, dataReader, keys);

            // test getting and iterating over a single partition
            for (DecoratedKey key : keys)
            {
                int idx = keys.indexOf(key);

                // EQ position
                long eqPos = sstable.getPosition(key, SSTableReader.Operator.EQ);
                dataReader.seek(eqPos);
                ByteBuffer keyFromDataFile = ByteBufferUtil.readWithShortLength(dataReader);
                assertThat(sstable.getPartitioner().decorateKey(keyFromDataFile)).isEqualTo(key);

                // GE position
                long gePos = sstable.getPosition(key, SSTableReader.Operator.GE);
                assertThat(gePos).isEqualTo(eqPos); // because the key exists

                // GT position
                long gtPos = sstable.getPosition(key, SSTableReader.Operator.GT);
                if (idx != keys.size() - 1)
                {
                    DecoratedKey nextKey = keys.get(idx + 1);
                    long nextEqPos = sstable.getPosition(nextKey, SSTableReader.Operator.EQ);
                    assertThat(gtPos).isGreaterThan(eqPos);
                    assertThat(gtPos).isEqualTo(nextEqPos);
                }

                if (idx == 0)
                    assertThat(key).isEqualTo(sstable.first);
                if (idx == keys.size() - 1)
                {
                    assertThat(key).isEqualTo(sstable.last);
                    assertThat(gtPos).isNegative();
                    assertThat(sstable.firstKeyBeyond(key)).isNull();
                }

                try (UnfilteredRowIterator it = sstable.simpleIterator(dataReader, key, sstable.getDataFileSliceDescriptor().dataStart, false))
                {
                    while (it.hasNext())
                    {
                        Unfiltered next = it.next();
                        next.validateData(sstable.metadata());
                    }
                }

                try (UnfilteredRowIterator it = sstable.rowIterator(key, Slices.ALL, ColumnFilter.NONE, false, SSTableReadsListener.NOOP_LISTENER))
                {
                    while (it.hasNext())
                    {
                        Unfiltered next = it.next();
                        next.validateData(sstable.metadata());
                    }
                }
            }
        }
    }

    private static void checkSrubPartitionsIterator(SSTableReader sstable, RandomAccessReader dataReader, List<DecoratedKey> keys) throws IOException
    {
        try (ScrubPartitionIterator it = ((BtiTableReader) sstable).scrubPartitionsIterator())
        {
            while (!it.isExhausted())
            {
                dataReader.seek(it.dataPosition());
                ByteBuffer keyFromDataFile = ByteBufferUtil.readWithShortLength(dataReader);
                DecoratedKey key = sstable.getPartitioner().decorateKey(keyFromDataFile);
                assertThat(keys).contains(key);
                it.advance();
            }
        }
    }

    private static void checkAllKeysIterator(SSTableReader sstable, RandomAccessReader dataReader, List<DecoratedKey> keys) throws IOException
    {
        try (KeyReader it = sstable.keyReader())
        {
            while (!it.isExhausted())
            {
                ByteBuffer keyFromIterator = it.key();
                dataReader.seek(it.dataPosition());
                ByteBuffer keyFromDataFile = ByteBufferUtil.readWithShortLength(dataReader);
                DecoratedKey key = sstable.getPartitioner().decorateKey(keyFromDataFile);
                assertThat(keyFromIterator).isEqualTo(keyFromDataFile);
                assertThat(key).isGreaterThanOrEqualTo(sstable.first);
                assertThat(key).isLessThanOrEqualTo(sstable.last);
                keys.add(key);
                it.advance();
            }
        }
    }
}
