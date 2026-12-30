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

package org.apache.cassandra.stress;

import java.io.File;
import java.io.IOError;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.inject.Inject;

import com.google.common.collect.Lists;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.Uninterruptibles;

import io.airlift.airline.Cli;
import io.airlift.airline.Command;
import io.airlift.airline.Help;
import io.airlift.airline.HelpOption;
import io.airlift.airline.Option;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.DeleteStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.schema.CreateIndexStatement;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.StressCQLSSTableWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.trie.TrieLocalReadExecutor;
import org.apache.cassandra.service.reads.trie.TrieReadResponse;
import org.apache.cassandra.stress.generate.PartitionGenerator;
import org.apache.cassandra.stress.generate.SeedManager;
import org.apache.cassandra.stress.generate.values.FileTexts;
import org.apache.cassandra.stress.generate.values.FileVectors;
import org.apache.cassandra.stress.operations.userdefined.SchemaInsert;
import org.apache.cassandra.stress.settings.StressSettings;
import org.apache.cassandra.tools.nodetool.CompactionStats;
import org.apache.cassandra.tools.nodetool.formatter.TableBuilder;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * Tool that allows fast route to loading data for arbitrary schemas to disk
 * and compacting them.
 */
public abstract class CompactionStress implements Runnable
{
    @Inject
    public HelpOption helpOption;

    @Option(name = { "-p", "--profile" }, description = "Path to stress yaml file", required = true)
    String profile;

    @Option(name = { "-d", "--datadir" }, description = "Data directory (can be used many times to specify multiple data dirs)", required = true)
    List<String> dataDirs;

    @Option(name = {"-v", "--vnodes"}, description = "number of local tokens to generate (default 256)")
    Integer numTokens = 256;

    @Option(name = {"-f", "--format"}, description = "Format of the sstables to write (default: the one selected in cassandra.yaml)")
    String format;

    static
    {
        DatabaseDescriptor.daemonInitialization();
        CommitLog.instance.start();
    }

    List<File> getDataDirectories()
    {
        List<File> dataDirectories = new ArrayList<>(dataDirs.size());
        for (String dataDir : dataDirs)
        {
            File outputDir = new File(dataDir);

            if (!outputDir.exists())
            {
                System.err.println("Invalid output dir (missing): " + outputDir);
                System.exit(1);
            }

            if (!outputDir.isDirectory())
            {
                System.err.println("Invalid output dir (not a directory): " + outputDir);
                System.exit(2);
            }

            if (!outputDir.canWrite())
            {
                System.err.println("Invalid output dir (no write permissions): " + outputDir);
                System.exit(3);
            }

            dataDirectories.add(outputDir);
        }

        return dataDirectories;
    }

    ColumnFamilyStore initCf(StressProfile stressProfile, boolean loadSSTables)
    {
        if (format != null)
        {
            SSTableFormat<?, ?> selected = DatabaseDescriptor.getSSTableFormats().get(format);
            if (selected == null)
                throw new IllegalArgumentException("Unknown sstable format " + format);
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
        }
        generateTokens(stressProfile.seedStr, StorageService.instance.getTokenMetadata(), numTokens);

        CreateTableStatement.Raw createStatement = stressProfile.getCreateStatement();
        List<File> dataDirectories = getDataDirectories();
        List<CreateIndexStatement.Raw> indexes = new ArrayList<>();
        for (String index : stressProfile.getIndexStatements())
            indexes.add(StressCQLSSTableWriter.parseStatement(index, CreateIndexStatement.Raw.class, "CREATE INDEX"));

        ColumnFamilyStore cfs = StressCQLSSTableWriter.Builder.createOfflineTable(createStatement, Collections.emptyList(), indexes, dataDirectories);

        if (loadSSTables)
        {
            Directories.SSTableLister lister = cfs.getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).skipTemporary(true);
            List<SSTableReader> sstables = new ArrayList<>();

            //Offline open sstables
            for (Map.Entry<Descriptor, Set<Component>> entry : lister.list().entrySet())
            {
                Set<Component> components = entry.getValue();
                if (!components.contains(Components.DATA))
                    continue;

                try
                {
                    SSTableReader sstable = SSTableReader.openNoValidation(entry.getKey(), components, cfs);
                    sstables.add(sstable);
                }
                catch (Exception e)
                {
                    JVMStabilityInspector.inspectThrowable(e);
                    System.err.println(String.format("Error Loading %s: %s", entry.getKey(), e.getMessage()));
                }
            }

            if (sstables.isEmpty())
                throw new IllegalStateException("There are no sstables in " + dataDirs);

            cfs.disableAutoCompaction();

            //Register with cfs
            cfs.addSSTables(sstables, OperationType.COMPACTION);
        }

        return cfs;
    }

    static void setCompactorThreads(int threads)
    {
        // the core size must not exceed the maximum at any time
        if (threads < CompactionManager.instance.getCoreCompactorThreads())
            CompactionManager.instance.setCoreCompactorThreads(threads);
        CompactionManager.instance.setMaximumCompactorThreads(threads);
        CompactionManager.instance.setCoreCompactorThreads(threads);
    }

    StressProfile getStressProfile()
    {
        try
        {
            File yamlFile = new File(profile);
            return StressProfile.load(yamlFile.exists() ? yamlFile.toURI() : URI.create(profile));
        }
        catch ( IOError e)
        {
            e.printStackTrace();
            System.err.print("Invalid profile URI : " + profile);
            System.exit(4);
        }

        return null;
    }

    /**
     * Populate tokenMetadata consistently across runs.
     *
     * We need consistency to write and compact the same data offline
     * in the case of a range aware sstable writer.
     */
    private void generateTokens(String seed, TokenMetadata tokenMetadata, Integer numTokens)
    {
        Random random = new Random(seed.hashCode());

        IPartitioner p = tokenMetadata.partitioner;
        tokenMetadata.clearUnsafe();
        for (int i = 1; i <= numTokens; i++)
        {
            InetAddressAndPort addr = FBUtilities.getBroadcastAddressAndPort();
            List<Token> tokens = Lists.newArrayListWithCapacity(numTokens);
            for (int j = 0; j < numTokens; ++j)
                tokens.add(p.getRandomToken(random));

            tokenMetadata.updateNormalTokens(tokens, addr);
        }
    }

    public abstract void run();


    @Command(name = "compact", description = "Compact data in directory")
    public static class Compaction extends CompactionStress
    {

        @Option(name = {"-m", "--maximal"}, description = "Force maximal compaction (default true)")
        Boolean maximal = false;

        @Option(name = {"-t", "--threads"}, description = "Number of compactor threads to use for bg compactions (default 4)")
        Integer threads = 4;

        public void run()
        {
            //Setup
            setCompactorThreads(threads);
            CompactionManager.instance.setRateInBytes(0);

            StressProfile stressProfile = getStressProfile();
            ColumnFamilyStore cfs = initCf(stressProfile, true);
            cfs.getCompactionStrategy().getCompactionLogger().enable();

            List<Future<?>> futures = new ArrayList<>(threads);
            if (maximal)
            {
                futures = CompactionManager.instance.submitMaximal(cfs, cfs.gcBefore(FBUtilities.nowInSeconds()), false);
            }
            else
            {
                cfs.enableAutoCompaction();
                cfs.getCompactionStrategyContainer().enable();
                for (int i = 0; i < threads; i++)
                    futures.add(CompactionManager.instance.submitBackground(cfs));
            }

            long start = System.nanoTime();
            long working;
            //Report compaction stats while working
            while ((working = futures.stream().filter(f -> !f.isDone()).count()) > 0 || CompactionManager.instance.getActiveCompactions() > 0 || (!maximal && cfs.getCompactionStrategy().getEstimatedRemainingTasks() > 0))
            {
                //Re-up any bg jobs
                if (!maximal)
                {
                    for (long i = working; i < threads; i++)
                        futures.add(CompactionManager.instance.submitBackground(cfs));
                }

                reportCompactionStats();
                long nextReport = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (System.nanoTime() < nextReport && !areDone(futures))
                    Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            }
            System.out.printf("Compacted in %.2f s to %d sstables, %d bytes%n", (System.nanoTime() - start) / 1e9,
                              cfs.getLiveSSTables().size(), cfs.metric.liveDiskSpaceUsed.getCount());
            FBUtilities.waitOnFutures(futures);
            reportCompactorUsage();

            System.out.println("Finished! Shutting down...");
            CompactionManager.instance.forceShutdown();

            //Wait for cleanup to finish before forcing
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
            LifecycleTransaction.removeUnfinishedLeftovers(cfs);
        }
    }

    private static boolean areDone(List<Future<?>> futures)
    {
        for (Future<?> future : futures)
        {
            if (!future.isDone())
                return false;
        }
        return true;
    }

    /** Prints the CPU time and allocation of the compaction threads so far. */
    static void reportCompactorUsage()
    {
        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long cpuNanos = 0;
        long allocated = 0;
        for (Thread thread : Thread.getAllStackTraces().keySet())
        {
            if (!thread.getName().startsWith("CompactionExecutor"))
                continue;
            cpuNanos += Math.max(0, threads.getThreadCpuTime(thread.getId()));
            allocated += Math.max(0, threads.getThreadAllocatedBytes(thread.getId()));
        }
        System.out.printf("Compaction threads used %.2f s of CPU and allocated %d MiB%n", cpuNanos / 1e9, allocated >> 20);
        System.out.printf("All threads of the process used %.2f s of CPU%n",
                          ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class).getProcessCpuTime() / 1e9);
    }

    void reportCompactionStats()
    {
        System.out.println("========");
        System.out.println(String.format("Pending compactions: %d\n", CompactionManager.instance.getPendingTasks()));
        CompactionStats.reportCompactionTable(CompactionManager.instance.getCompactions(), 0, true, System.out, new TableBuilder());
    }


    @Command(name = "write", description = "write data directly to disk")
    public static class DataWriter extends CompactionStress
    {
        private static double BYTES_IN_GIB = 1024 * 1014 * 1024;

        @Option(name = { "-g", "--gbsize"}, description = "Total GB size on disk you wish to write", required = true)
        Integer totalSizeGiB;

        @Option(name = { "-t", "--threads" }, description = "Number of sstable writer threads (default 2)")
        Integer threads = 2;

        @Option(name = { "-c", "--partition-count"}, description = "Number of partitions to loop over (default 1000000)")
        Integer partitions = 1000000;

        @Option(name = { "-b", "--buffer-size-mb"}, description = "Buffer in MiB writes before writing new sstable (default 128)")
        Integer bufferSize = 128;

        @Option(name = { "-r", "--range-aware"}, description = "Splits the local ranges in number of data directories and makes sure we never write the same token in two different directories (default true)")
        Boolean makeRangeAware = true;

        @Option(name = { "--population" }, description = "Distribution of the partitions to write, such as uniform(1..1000000) (default: each of --partition-count in turn, repeatedly)")
        String population;

        @Option(name = { "--ops" }, description = "How often to apply the insert and statements of the queries section of the profile, such as insert=8,delete=1 (default insert=1)")
        String ops = "insert=1";

        public void run()
        {
            StressProfile stressProfile = getStressProfile();
            ColumnFamilyStore cfs = initCf(stressProfile, false);
            List<String> statements = new ArrayList<>();
            List<Integer> weights = Lists.newArrayList(0);
            for (String op : ops.split(","))
            {
                if (!op.trim().matches("\\w+=\\d+"))
                    throw new IllegalArgumentException("Invalid operation in --ops, expected name=weight: " + op);
                String[] nameAndWeight = op.trim().split("=");
                int weight = Integer.parseInt(nameAndWeight[1]);
                if (nameAndWeight[0].equals("insert"))
                {
                    weights.set(0, weight);
                    continue;
                }
                statements.add(stressProfile.getQueryCql(nameAndWeight[0]));
                weights.add(weight);
            }
            boolean writesData = weights.get(0) > 0;
            for (int i = 0; i < statements.size(); i++)
            {
                ModificationStatement.Parsed statement = StressCQLSSTableWriter.parseStatement(statements.get(i), ModificationStatement.Parsed.class, "INSERT/UPDATE/DELETE");
                writesData |= weights.get(i + 1) > 0 && !(statement instanceof DeleteStatement.Parsed);
            }
            // the writers don't count the size of deletions of partitions and ranges, and would keep them all in memory
            if (!writesData)
                throw new IllegalArgumentException("--ops needs an insert or update with a weight above 0: " + ops);
            Directories directories = cfs.getDirectories();

            StressSettings settings = StressSettings.parse(new String[]{ "write", "-pop " + (population == null ? "seq=1.." + partitions : "dist=" + population) });
            SeedManager seedManager = new SeedManager(settings);
            WorkManager workManager = new WorkManager.FixedWorkManager(Long.MAX_VALUE);

            ExecutorService executorService = Executors.newFixedThreadPool(threads);
            AtomicReference<Throwable> failure = new AtomicReference<>();

            double currentSizeGiB;
            try
            {
                for (int i = 0; i < threads; i++)
                {
                    //Every thread needs it's own writer
                    PartitionGenerator generator = stressProfile.getOfflineGenerator();
                    final SchemaInsert insert = stressProfile.getOfflineInsert(null, generator, seedManager, settings);
                    final StressCQLSSTableWriter tableWriter = insert.createWriter(cfs, bufferSize, makeRangeAware, statements);
                    executorService.submit(() -> {
                        try (StressCQLSSTableWriter writer = tableWriter)
                        {
                            insert.runOffline(writer, workManager, Ints.toArray(weights));
                        }
                        catch (Throwable t)
                        {
                            failure.compareAndSet(null, t);
                        }
                    });
                }
                executorService.shutdown();

                while ((currentSizeGiB = directories.getRawDiretoriesSize() / BYTES_IN_GIB) < totalSizeGiB)
                {
                    if (executorService.isTerminated() || failure.get() != null)
                        break;

                    System.out.println(String.format("Written %.2fGB of %dGB", currentSizeGiB, totalSizeGiB));

                    Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);
                }
            }
            finally
            {
                workManager.stop();
                executorService.shutdown();
                Uninterruptibles.awaitTerminationUninterruptibly(executorService);
                FileVectors.closeFiles();
                FileTexts.closeFiles();
            }

            currentSizeGiB = directories.getRawDiretoriesSize() / BYTES_IN_GIB;
            if (failure.get() != null)
                throw new RuntimeException(String.format("Failed after writing %.2fGB", currentSizeGiB), failure.get());
            System.out.println(String.format("Finished writing %.2fGB", currentSizeGiB));
        }
    }

    @Command(name = "rewrite", description = "Rewrite each sstable in directory by itself, in the selected format")
    public static class Rewrite extends CompactionStress
    {
        @Option(name = {"-t", "--threads"}, description = "Number of sstables to rewrite at a time (default 2)")
        Integer threads = 2;

        public void run()
        {
            setCompactorThreads(threads);
            CompactionManager.instance.setRateInBytes(0);

            ColumnFamilyStore cfs = initCf(getStressProfile(), true);
            long start = System.nanoTime();
            try
            {
                CompactionManager.AllSSTableOpStatus status = CompactionManager.instance.performSSTableRewrite(cfs, sstable -> true, threads);
                if (status != CompactionManager.AllSSTableOpStatus.SUCCESSFUL)
                    throw new RuntimeException("Failed to rewrite the sstables: " + status);
            }
            catch (InterruptedException | ExecutionException e)
            {
                throw new RuntimeException(e);
            }
            System.out.printf("Rewrote %d sstables in %.2f s, %d bytes%n", cfs.getLiveSSTables().size(), (System.nanoTime() - start) / 1e9,
                              cfs.metric.liveDiskSpaceUsed.getCount());
            CompactionManager.instance.forceShutdown();
            LifecycleTransaction.waitForDeletions();
        }
    }

    @Command(name = "read", description = "Read random partitions or rows of the sstables in directory")
    public static class Read extends CompactionStress
    {
        @Option(name = {"-t", "--threads"}, description = "Number of reading threads (default 1)")
        Integer threads = 1;

        @Option(name = {"-s", "--samples"}, description = "Number of partitions or rows to choose from (default 20000)")
        Integer samples = 20000;

        @Option(name = {"--rows"}, description = "How many rows to read, from a random one of the partition on, or 0 to read whole partitions (default 1)")
        Integer rows = 1;

        @Option(name = {"--warmup"}, description = "Seconds to read before measuring (default 10)")
        Integer warmup = 10;

        @Option(name = {"--duration"}, description = "Seconds to measure (default 20)")
        Integer duration = 20;

        @Option(name = {"--trie-path"}, description = "Read with the trie read path instead of the iterators")
        Boolean triePath = false;

        public void run()
        {
            ColumnFamilyStore cfs = initCf(getStressProfile(), true);
            List<ReadCommand> commands = sampleCommands(cfs);
            for (ReadCommand command : commands)
                read(cfs, command);
            readFor(cfs, commands, warmup);

            long readBytes = processReadBytes();
            long[][] results = readFor(cfs, commands, duration);
            readBytes = processReadBytes() - readBytes;

            long cpuNanos = 0;
            int count = 0;
            for (long[] result : results)
            {
                cpuNanos += result[0];
                count += result.length - 1;
            }
            if (count == 0)
                throw new IllegalStateException("No read completed in " + duration + " seconds");
            long[] latencies = new long[count];
            int offset = 0;
            for (long[] result : results)
            {
                System.arraycopy(result, 1, latencies, offset, result.length - 1);
                offset += result.length - 1;
            }
            Arrays.sort(latencies);
            System.out.printf("Read %d times, per read: %.2f us of CPU, %.0f bytes from files, p50 %.1f us, p99 %.1f us%n",
                              count, cpuNanos / 1e3 / count, (double) readBytes / count, latencies[count / 2] / 1e3, latencies[(int) (count * 0.99)] / 1e3);
        }

        /** Reads for some time. Returns the CPU time and the latency of every read of each thread, in nanoseconds. */
        private long[][] readFor(ColumnFamilyStore cfs, List<ReadCommand> commands, int seconds)
        {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            try
            {
                List<java.util.concurrent.Future<long[]>> futures = new ArrayList<>(threads);
                for (int i = 0; i < threads; i++)
                {
                    Random random = new Random(i);
                    futures.add(executor.submit(() -> readUntil(cfs, commands, random, end)));
                }
                long[][] results = new long[threads][];
                for (int i = 0; i < threads; i++)
                    results[i] = futures.get(i).get();
                return results;
            }
            catch (InterruptedException | ExecutionException e)
            {
                throw new RuntimeException(e);
            }
            finally
            {
                executor.shutdown();
            }
        }

        private long[] readUntil(ColumnFamilyStore cfs, List<ReadCommand> commands, Random random, long end)
        {
            long[] result = new long[1 << 16];
            int count = 1;
            long cpuStart = ManagementFactory.getThreadMXBean().getCurrentThreadCpuTime();
            for (long start = System.nanoTime(); start < end; )
            {
                read(cfs, commands.get(random.nextInt(commands.size())));
                long now = System.nanoTime();
                if (count == result.length)
                    result = Arrays.copyOf(result, count * 2);
                result[count++] = now - start;
                start = now;
            }
            result[0] = ManagementFactory.getThreadMXBean().getCurrentThreadCpuTime() - cpuStart;
            return Arrays.copyOf(result, count);
        }

        private void read(ColumnFamilyStore cfs, ReadCommand command)
        {
            try (ReadExecutionController controller = command.executionController())
            {
                if (triePath)
                {
                    TrieReadResponse response = TrieLocalReadExecutor.execute(command, cfs, controller);
                    if (response instanceof TrieReadResponse.TrieDataResponse)
                        ((TrieReadResponse.TrieDataResponse) response).release();
                    return;
                }
                try (UnfilteredPartitionIterator partitions = command.executeLocally(controller))
                {
                    if (command.createResponse(partitions, controller.getRepairedDataInfo()) == null)
                        throw new AssertionError();
                }
            }
        }

        private List<ReadCommand> sampleCommands(ColumnFamilyStore cfs)
        {
            TableMetadata metadata = cfs.metadata();
            List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
            Random random = new Random(1);
            long now = FBUtilities.nowInSeconds();
            List<ReadCommand> commands = new ArrayList<>(samples);
            for (long attempts = 10L * samples; commands.size() < samples && attempts > 0; attempts--)
            {
                SSTableReader sstable = sstables.get(random.nextInt(sstables.size()));
                DecoratedKey key = sstable.firstKeyBeyond(metadata.partitioner.getRandomToken(random).minKeyBound());
                if (key == null)
                    continue;
                SinglePartitionReadCommand partition = SinglePartitionReadCommand.fullPartitionRead(metadata, now, key);
                Clustering<?> clustering = randomRow(cfs, partition, random);
                if (clustering == null)
                    continue;
                if (rows == 0 || metadata.comparator.size() == 0)
                    commands.add(partition);
                else if (rows == 1)
                    commands.add(SinglePartitionReadCommand.create(metadata, now, key, clustering));
                else
                    commands.add(SinglePartitionReadCommand.create(metadata, now, ColumnFilter.all(metadata), RowFilter.none(), DataLimits.cqlLimits(rows), key,
                                                                   new ClusteringIndexSliceFilter(Slices.with(metadata.comparator, Slice.make(ClusteringBound.inclusiveStartOf(clustering), ClusteringBound.TOP)), false)));
            }
            if (commands.isEmpty())
                throw new IllegalStateException("No partition with live rows found");
            return commands;
        }

        private static Clustering<?> randomRow(ColumnFamilyStore cfs, SinglePartitionReadCommand command, Random random)
        {
            Clustering<?> chosen = null;
            int count = 0;
            try (ReadExecutionController controller = command.executionController();
                 UnfilteredPartitionIterator partitions = command.executeLocally(controller))
            {
                while (partitions.hasNext())
                {
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            if (unfiltered.isRow() && random.nextInt(++count) == 0)
                                chosen = ((Row) unfiltered).clustering();
                        }
                    }
                }
            }
            return chosen;
        }

        /** The bytes this process has read from files so far, whether they were cached or not. */
        private static long processReadBytes()
        {
            try
            {
                for (String line : Files.readAllLines(Paths.get("/proc/self/io")))
                {
                    if (line.startsWith("rchar: "))
                        return Long.parseLong(line.substring("rchar: ".length()));
                }
                return 0;
            }
            catch (IOException e)
            {
                return 0;
            }
        }
    }

    public static void main(String[] args)
    {
        Cli.CliBuilder<Runnable> builder = Cli.<Runnable>builder("compaction-stress")
                                           .withDescription("benchmark for compaction")
                                           .withDefaultCommand(Help.class)
                                           .withCommands(Help.class, DataWriter.class, Compaction.class, Rewrite.class, Read.class);

        Cli<Runnable> stress = builder.build();

        try
        {
            stress.parse(args).run();
        }
        catch (Throwable t)
        {
            t.printStackTrace();
            System.exit(6);
        }

        System.exit(0);
    }
}


