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

package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.Lock;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;

import org.apache.lucene.index.CorruptIndexException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.CompressionMetadataReaderType;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.CompressionInfoComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Refs;

public class SSTableImporter
{
    private static final Logger logger = LoggerFactory.getLogger(ColumnFamilyStore.class);

    private final ColumnFamilyStore cfs;

    public SSTableImporter(ColumnFamilyStore cfs)
    {
        this.cfs = cfs;
    }

    /**
     * Imports sstables from the directories given in options.srcPaths
     *
     * If import fails in any of the directories, that directory is skipped and the failed directories
     * are returned so that the user can re-upload files or remove corrupt files.
     *
     * If one of the directories in srcPaths is not readable/does not exist, we exit immediately to let
     * the user change permissions or similar on the directory. The same goes for the data directory of a table.
     *
     * @param options
     * @return list of failed directories
     */
    @VisibleForTesting
    synchronized List<String> importNewSSTables(Options options)
    {
        // refused while the DSE 6 upgrade is in progress: an import changes the data behind the DSE nodes' back
        DseUpgradeGuards.refuseWhileUpgrading("import");
        UUID importID = UUID.randomUUID();
        logger.info("[{}] Loading new SSTables for {}/{}: {}", importID, cfs.getKeyspaceName(), cfs.getTableName(), options);

        try
        {
            abortIfDraining();
        }
        catch (InterruptedException e)
        {
            throw new RuntimeException(e);
        }

        List<Pair<Directories.SSTableLister, String>> listers = getSSTableListers(options.srcPaths);

        Set<Descriptor> currentDescriptors = new HashSet<>();
        for (SSTableReader sstable : cfs.getSSTables(SSTableSet.CANONICAL))
            currentDescriptors.add(sstable.descriptor);
        List<String> failedDirectories = new ArrayList<>();

        // verify first to avoid starting to copy sstables to the data directories and then have to abort.
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        for (Pair<Directories.SSTableLister, String> listerPair : listers)
        {
            Directories.SSTableLister lister = listerPair.left;
            String dir = listerPair.right;
            for (Map.Entry<Descriptor, Set<Component>> entry : lister.list(true).entrySet())
            {
                Descriptor descriptor = entry.getKey();
                if (!currentDescriptors.contains(entry.getKey()))
                {
                    try
                    {
                        abortIfDraining();
                        validatePartitioner(descriptor);

                        if (mode.writesApacheSSTables())
                            checkApacheReadable(mode, descriptor, entry.getValue());

                        if (options.failOnMissingIndex)
                        {
                            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
                            if (group != null)
                            {
                                try
                                {
                                    checkSAIComponentsComplete(descriptor, group);
                                }
                                finally
                                {
                                    invalidateFileSystemCache(descriptor, entry.getValue());
                                }
                            }
                        }

                        if (options.verifySSTables || options.verifyTokens)
                            verifySSTableForImport(descriptor, entry.getValue(), options);
                    }
                    catch (Throwable t)
                    {
                        if (dir != null)
                        {
                            logger.error("[{}] Failed verifying SSTable {} in directory {}", importID, descriptor, dir, t);
                            failedDirectories.add(dir);
                        }
                        else
                        {
                            logger.error("[{}] Failed verifying SSTable {}", importID, descriptor, t);
                            throw new RuntimeException("Failed verifying SSTable " + descriptor, t);
                        }
                        break;
                    }
                }
            }
        }

        Set<SSTableReader> newSSTables = new HashSet<>();
        for (Pair<Directories.SSTableLister, String> listerPair : listers)
        {
            Directories.SSTableLister lister = listerPair.left;
            String dir = listerPair.right;
            if (failedDirectories.contains(dir))
                continue;

            Set<MovedSSTable> movedSSTables = new HashSet<>();
            Set<SSTableReader> newSSTablesPerDirectory = new HashSet<>();
            for (Map.Entry<Descriptor, Set<Component>> entry : lister.list(true).entrySet())
            {
                try
                {
                    abortIfDraining();
                    Descriptor oldDescriptor = entry.getKey();
                    if (currentDescriptors.contains(oldDescriptor))
                        continue;

                    File targetDir = getTargetDirectory(dir, oldDescriptor, entry.getValue());
                    Descriptor newDescriptor = cfs.getUniqueDescriptorFor(oldDescriptor, targetDir);
                    // A table without SAI needs none of its files, which can be of a version this node doesn't know.
                    boolean skipIndexes = options.copyData && StorageAttachedIndexGroup.getIndexGroup(cfs) == null;
                    Set<Component> components = skipIndexes ? Sets.filter(entry.getValue(), c -> !isIndexComponent(c)) : entry.getValue();
                    if (!options.copyData)
                        maybeMutateMetadata(oldDescriptor, options);
                    movedSSTables.add(new MovedSSTable(newDescriptor, oldDescriptor, components));
                    SSTableReader sstable = SSTableReader.moveAndOpenSSTable(cfs, oldDescriptor, newDescriptor, components, options.copyData,
                                                                             () -> prepareCopy(newDescriptor, skipIndexes, options));
                    newSSTablesPerDirectory.add(sstable);
                }
                catch (Throwable t)
                {
                    newSSTablesPerDirectory.forEach(s -> s.selfRef().release());
                    if (dir != null)
                    {
                        logger.error("[{}] Failed importing sstables in directory {}", importID, dir, t);
                        failedDirectories.add(dir);
                        if (options.copyData)
                        {
                            removeCopiedSSTables(movedSSTables);
                        }
                        else
                        {
                            moveSSTablesBack(movedSSTables);
                        }
                        movedSSTables.clear();
                        newSSTablesPerDirectory.clear();
                        break;
                    }
                    else
                    {
                        logger.error("[{}] Failed importing sstables from data directory - renamed SSTables are: {}", importID, movedSSTables, t);
                        throw new RuntimeException("Failed importing SSTables", t);
                    }
                }
            }
            newSSTables.addAll(newSSTablesPerDirectory);
        }

        if (newSSTables.isEmpty())
        {
            logger.info("[{}] No new SSTables were found for {}/{}", importID, cfs.getKeyspaceName(), cfs.getTableName());
            return failedDirectories;
        }

        logger.info("[{}] Loading new SSTables and building secondary indexes for {}/{}: {}", importID, cfs.getKeyspaceName(), cfs.getTableName(), newSSTables);
        if (logger.isTraceEnabled())
            logLeveling(importID, newSSTables);

        try (Refs<SSTableReader> refs = Refs.ref(newSSTables))
        {
            abortIfDraining();

            // Validate existing SSTable-attached indexes, and then build any that are missing:
            Lock addLock = cfs.indexManager.buildSSTableAttachedIndexesBeforeAdding(newSSTables, Collections.emptySet(), options.validateIndexChecksum);
            try
            {
                cfs.getTracker().addSSTables(newSSTables, OperationType.UNKNOWN);
            }
            finally
            {
                addLock.unlock();

                // also if the build of an index fails, because the sstables are live then

                // whatever the options say, because the next update of a counter adds to its cached count
                if (cfs.metadata().isCounter())
                    invalidateCounterCache(newSSTables);

                for (SSTableReader reader : newSSTables)
                {
                    if (options.invalidateCaches && cfs.isRowCacheEnabled())
                        invalidateCachesForSSTable(reader);
                }
            }
            // An SSTable-attached index created since they were validated or built doesn't cover them.
            cfs.indexManager.checkSSTableAttachedIndexesAfterAdding(newSSTables);
        }
        catch (Throwable t)
        {
            logger.error("[{}] Failed adding SSTables", importID, t);
            throw new RuntimeException("Failed adding SSTables", t);
        }

        logger.info("[{}] Done loading load new SSTables for {}/{}", importID, cfs.getKeyspaceName(), cfs.getTableName());
        if (cfs.metadata().requiresAccordSupport())
            logger.warn("[{}] {}/{} uses Accord, which can read from a single replica. Run a full repair of the table on all nodes before clients use the imported data",
                        importID, cfs.getKeyspaceName(), cfs.getTableName());
        return failedDirectories;
    }

    /**
     * Check the state of this node and throws an {@link InterruptedException} if it is currently draining
     *
     * @throws InterruptedException if the node is draining
     */
    private static void abortIfDraining() throws InterruptedException
    {
        if (StorageService.instance.isDraining())
            throw new InterruptedException("SSTables import has been aborted");
    }

    private void logLeveling(UUID importID, Set<SSTableReader> newSSTables)
    {
        StringBuilder sb = new StringBuilder();
        for (SSTableReader sstable : cfs.getSSTables(SSTableSet.CANONICAL))
            sb.append(formatMetadata(sstable));
        logger.debug("[{}] Current sstables: {}", importID, sb);
        sb = new StringBuilder();
        for (SSTableReader sstable : newSSTables)
            sb.append(formatMetadata(sstable));
        logger.debug("[{}] New sstables: {}", importID, sb);
    }

    private static String formatMetadata(SSTableReader sstable)
    {
        return String.format("{[%s, %s], %d, %s, %d}",
                             sstable.getFirst().getToken(),
                             sstable.getLast().getToken(),
                             sstable.getSSTableLevel(),
                             sstable.isRepaired(),
                             sstable.onDiskLength());
    }

    /**
     * Opens the sstablereader described by descriptor and figures out the correct directory for it based
     * on the first token
     *
     * srcPath == null means that the sstable is in a data directory and we can use that directly.
     *
     * If we fail figuring out the directory we will pick the one with the most available disk space.
     */
    private File getTargetDirectory(String srcPath, Descriptor descriptor, Set<Component> components)
    {
        if (srcPath == null)
            return descriptor.directory;

        File targetDirectory = null;
        SSTableReader sstable = null;
        try
        {
            sstable = SSTableReader.openForBatch(cfs, descriptor, components, cfs.metadata);
            targetDirectory = cfs.getDirectories().getLocationForDisk(cfs.diskBoundaryManager.getDiskBoundaries(cfs).getCorrectDiskForSSTable(sstable));
        }
        finally
        {
            if (sstable != null)
                sstable.selfRef().release();
            invalidateFileSystemCache(descriptor, components);
        }
        return targetDirectory == null ? cfs.getDirectories().getWriteableLocationToLoadFile(new File(descriptor.baseFileUri())) : targetDirectory;
    }

    /**
     * Has to be called before an sstable is opened, because the disk failure policy applies to an sstable that can't be
     * opened.
     */
    private void validatePartitioner(Descriptor descriptor) throws IOException
    {
        ValidationMetadata validation = StatsComponent.load(descriptor, MetadataType.VALIDATION).validationMetadata();
        String partitioner = cfs.getPartitioner().getClass().getCanonicalName();
        if (validation != null && !partitioner.equals(validation.partitioner))
            throw new RuntimeException(String.format("Cannot import %s, because its partitioner %s is not the partitioner %s of the table",
                                                     descriptor, validation.partitioner, partitioner));
    }

    /**
     * Create SSTableListers based on srcPaths
     *
     * If srcPaths is empty, we create a lister that lists sstables in the data directories (deprecated use)
     */
    private List<Pair<Directories.SSTableLister, String>> getSSTableListers(Set<String> srcPaths)
    {
        List<Pair<Directories.SSTableLister, String>> listers = new ArrayList<>();

        if (!srcPaths.isEmpty())
        {
            for (String path : srcPaths)
            {
                File dir = new File(path);
                if (!dir.exists())
                {
                    throw new RuntimeException(String.format("Directory %s does not exist", path));
                }
                if (!Directories.verifyFullPermissions(dir))
                {
                    throw new RuntimeException("Insufficient permissions on directory " + path);
                }
                // the offline tools only import copies, and the check would open keyspaces that they don't use
                if (DatabaseDescriptor.isDaemonInitialized())
                    validateNotDataDirectory(dir, path);
                listers.add(Pair.create(cfs.getDirectories().sstableLister(dir, Directories.OnTxnErr.IGNORE).skipTemporary(true), path));
            }
        }
        else
        {
            listers.add(Pair.create(cfs.getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).skipTemporary(true), null));
        }

        return listers;
    }

    /**
     * The sstables of another table are live, and an import would move them or change their metadata. New sstables in
     * the directory of the table itself are loaded by a refresh.
     */
    private void validateNotDataDirectory(File dir, String path)
    {
        for (ColumnFamilyStore table : ColumnFamilyStore.all())
        {
            for (ColumnFamilyStore store : table.concatWithIndexes())
            {
                for (File dataDirectory : store.getDirectories().getCFDirectoriesUnchecked())
                {
                    if (isSameFile(dir, dataDirectory))
                        throw new RuntimeException(String.format("Cannot import from %s, because it is the data directory of %s.%s%s",
                                                                 path, store.getKeyspaceName(), store.getTableName(), advice(store)));
                }
            }
        }
    }

    private String advice(ColumnFamilyStore source)
    {
        if (source.isIndex())
            return "";
        return source == cfs ? ". Use nodetool refresh to load new SSTables from it"
                             : ". Import from a copy of a snapshot or a backup of the table instead";
    }

    private static boolean isSameFile(File a, File b)
    {
        try
        {
            return Files.isSameFile(a.toPath(), b.toPath());
        }
        catch (IOException e)
        {
            // the source directory was readable just before, so it isn't one that can't be read or doesn't exist
            return false;
        }
    }

    private static class MovedSSTable
    {
        private final Descriptor newDescriptor;
        private final Descriptor oldDescriptor;
        private final Set<Component> components;

        private MovedSSTable(Descriptor newDescriptor, Descriptor oldDescriptor, Set<Component> components)
        {
            this.newDescriptor = newDescriptor;
            this.oldDescriptor = oldDescriptor;
            this.components = components;
        }

        public String toString()
        {
            return String.format("%s moved to %s with components %s", oldDescriptor, newDescriptor, components);
        }
    }

    /**
     * If we fail when opening the sstable (if for example the user passes in --no-verify and there are corrupt sstables)
     * we might have started copying sstables to the data directory, these need to be moved back to the original name/directory
     */
    private void moveSSTablesBack(Set<MovedSSTable> movedSSTables)
    {
        for (MovedSSTable movedSSTable : movedSSTables)
        {
            if (movedSSTable.newDescriptor.fileFor(Components.DATA).exists())
            {
                logger.debug("Moving sstable {} back to {}", movedSSTable.newDescriptor.fileFor(Components.DATA)
                                                          , movedSSTable.oldDescriptor.fileFor(Components.DATA));
                SSTable.rename(movedSSTable.newDescriptor, movedSSTable.oldDescriptor, movedSSTable.components);
            }
        }
    }

    /**
     * Similarly for moving case, we need to delete all SSTables which were copied already but the
     * copying as a whole has failed so we do not leave any traces behind such failed import.
     *
     * @param movedSSTables tables we have moved already (by copying) which need to be removed
     */
    private void removeCopiedSSTables(Set<MovedSSTable> movedSSTables)
    {
        logger.debug("Removing copied SSTables which were left in data directories after failed SSTable import.");
        for (MovedSSTable movedSSTable : movedSSTables)
        {
            // no logging here as for moveSSTablesBack case above as logging is done in delete method
            movedSSTable.newDescriptor.getFormat().delete(movedSSTable.newDescriptor);
            // The format doesn't know the files of storage-attached indexes.
            for (Component component : movedSSTable.components)
            {
                if (isIndexComponent(component))
                    movedSSTable.newDescriptor.fileFor(component).deleteIfExists();
            }
        }
    }

    /**
     * Iterates over all keys in the sstable index and invalidates the row cache
     */
    @VisibleForTesting
    void invalidateCachesForSSTable(SSTableReader reader)
    {
        try (KeyIterator iter = reader.keyIteratorForScan())
        {
            while (iter.hasNext())
            {
                DecoratedKey decoratedKey = iter.next();
                cfs.invalidateCachedPartition(decoratedKey);
            }
        }
        catch (IOException ex)
        {
            throw new RuntimeException("Failed to import sstable " + reader.getFilename(), ex);
        }
    }

    private void invalidateCounterCache(Set<SSTableReader> sstables)
    {
        List<Bounds<Token>> bounds = new ArrayList<>(sstables.size());
        for (SSTableReader sstable : sstables)
            bounds.add(new Bounds<>(sstable.getFirst().getToken(), sstable.getLast().getToken()));
        cfs.invalidateCounterCache(bounds);
    }

    /**
     * Refuse files that the Apache rollback target cannot read, including DataStax SAI components.
     */
    private void checkApacheReadable(StorageCompatibilityMode mode, Descriptor descriptor, Set<Component> components)
    {
        List<String> unreadable = new ArrayList<>(ApacheReadability.unreadable(mode, descriptor.version, components,
                                                                               CompressionInfoComponent.readCompressionParamsIfExists(descriptor, CompressionMetadataReaderType.READ_TIME)));
        ApacheReadability.dataStaxSAIComponents(components).forEach(name -> unreadable.add("SAI component " + name));
        if (!unreadable.isEmpty())
            throw new IllegalStateException(String.format("storage_compatibility_mode %s doesn't import %s, which Apache Cassandra %d.0 can't read: %s",
                                                          mode, descriptor, mode.major, String.join("; ", unreadable)));
    }

    private static Set<IndexContext> indexContexts(StorageAttachedIndexGroup group)
    {
        Set<IndexContext> contexts = new HashSet<>();
        for (StorageAttachedIndex index : group.getIndexes())
            contexts.add(index.getIndexContext());
        return contexts;
    }

    /**
     * Checks that the SSTable to import has complete SAI components for every SAI index of the table.
     * <p>
     * This works from the descriptor alone, without opening the SSTable or caching anything in the index group, as
     * the SSTable isn't part of the table yet.
     */
    private void checkSAIComponentsComplete(Descriptor descriptor, StorageAttachedIndexGroup group)
    {
        Set<IndexContext> contexts = indexContexts(group);
        IndexDescriptor indexDescriptor = IndexDescriptor.load(descriptor, cfs.metadata(), contexts);
        if (!indexDescriptor.perSSTableComponents().isComplete())
            throw new IllegalStateException(String.format("Missing SAI index to import for SSTable %s on %s.%s",
                                                          descriptor,
                                                          cfs.getKeyspaceName(),
                                                          cfs.getTableName()));

        for (IndexContext context : contexts)
        {
            if (!indexDescriptor.perIndexComponents(context).isComplete())
                throw new IllegalStateException(String.format("Missing SAI index to import for index %s on %s.%s",
                                                              context.getIndexName(),
                                                              cfs.getKeyspaceName(),
                                                              cfs.getTableName()));
        }
    }

    private void verifySSTableForImport(Descriptor descriptor, Set<Component> components, Options options)
    {
        SSTableReader reader = null;
        try
        {
            reader = SSTableReader.openForBatch(cfs, descriptor, components, cfs.metadata);
            IVerifier.Options verifierOptions = IVerifier.options()
                                                         .extendedVerification(options.extendedVerify)
                                                         .checkOwnsTokens(options.verifyTokens)
                                                         .quick(!options.verifySSTables)
                                                         .verifyAttachedIndexes(false)
                                                         .invokeDiskFailurePolicy(false)
                                                         .mutateRepairStatus(false).build();

            try (IVerifier verifier = reader.getVerifier(cfs, new OutputHandler.LogOutput(), false, verifierOptions))
            {
                verifier.verify();
            }
            verifyAttachedIndexes(reader, options.validateIndexChecksum);
        }
        catch (Throwable t)
        {
            throw new RuntimeException("Can't import sstable " + descriptor, t);
        }
        finally
        {
            if (reader != null)
                reader.selfRef().release();
            invalidateFileSystemCache(descriptor, components);
        }
    }

    /**
     * Throws an exception if the files of a storage-attached index are damaged, or if missing ones can't be built, and
     * changes none of them. Missing ones are built when the sstable is in the data directory.
     */
    private void verifyAttachedIndexes(SSTableReader reader, boolean validateChecksum) throws CorruptIndexException
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        if (group == null)
            return;

        Set<IndexContext> contexts = indexContexts(group);
        if (contexts.isEmpty())
            return;

        IndexDescriptor descriptor = IndexDescriptor.load(reader, contexts, () -> StorageAttachedIndexGroup.versionForNewSSTables(cfs));
        IndexComponents.ForRead perSSTable = descriptor.perSSTableComponents();
        if (perSSTable.isComplete())
        {
            if (perSSTable.isEmpty())
                throw new CorruptIndexException("Missing SAI components of all indexes", reader.getFilename());
            verifyComponents(perSSTable, validateChecksum);
        }

        for (IndexContext context : contexts)
        {
            IndexComponents.ForRead perIndex = descriptor.perIndexComponents(context);
            if (perSSTable.isComplete() && perIndex.isComplete())
                verifyComponents(perIndex, validateChecksum);
            else if (!descriptor.versionForNewComponents().canWrite(context))
                throw new IllegalStateException(String.format("SSTable %s has SAI components of version %s, in which the index %s can't be built",
                                                              reader.getFilename(), descriptor.versionForNewComponents(), context.getIndexName()));
        }
    }

    private static void verifyComponents(IndexComponents.ForRead components, boolean validateChecksum) throws CorruptIndexException
    {
        if (components.isEmpty())
            return;

        if (!components.isValid(validateChecksum))
            throw new CorruptIndexException("Damaged SAI components of " + (components.context() == null ? "all indexes" : "index " + components.context().getIndexName()),
                                            components.descriptor().toString());

        // Opening an index always checks the metadata checksum.
        if (!validateChecksum)
            components.onDiskFormat().validateIndexComponent(components.get(components.metadataComponent()), true);
    }

    /**
     * Forgets files at the source path. The tidier of a reader leaves out custom components, such as those of SAI, and
     * files that have been moved already.
     */
    private static void invalidateFileSystemCache(Descriptor descriptor, Set<Component> components)
    {
        for (Component component : components)
            StorageProvider.instance.invalidateFileSystemCache(descriptor.fileFor(component));
    }

    /**
     * Depending on the options passed in, this might reset level on the sstable to 0 and/or remove the repair information
     * and the commit log intervals from the sstable
     */
    private void maybeMutateMetadata(Descriptor descriptor, Options options) throws IOException
    {
        if ((!options.copyData || options.resetLevel || options.clearRepaired) && descriptor.fileFor(Components.STATS).exists())
        {
            descriptor.getMetadataSerializer().mutate(descriptor, "the state of an imported sstable", stats -> {
                // SSTable.copy and SSTable.hardlink clear the intervals in the copy.
                if (!options.copyData)
                    stats = stats.clearCommitLogIntervals();
                if (options.resetLevel)
                    stats = stats.mutateLevel(0);
                if (options.clearRepaired)
                    stats = stats.mutateRepairedMetadata(ActiveRepairService.UNREPAIRED_SSTABLE, null, false);
                return stats;
            });
        }
    }

    /**
     * Changes the files of a copy before its data file is there, so that a crash doesn't leave it with the metadata of
     * the source.
     */
    private void prepareCopy(Descriptor descriptor, boolean skipIndexes, Options options)
    {
        try
        {
            if (skipIndexes && descriptor.fileFor(Components.TOC).exists())
            {
                Set<Component> toc = TOCComponent.loadTOC(descriptor, false);
                if (toc.removeIf(SSTableImporter::isIndexComponent))
                    TOCComponent.rewriteTOC(descriptor, toc);
            }
            maybeMutateMetadata(descriptor, options);
        }
        catch (IOException | FSWriteError e)
        {
            throw new RuntimeException("Failed to change the metadata of " + descriptor, e);
        }
    }

    private static boolean isIndexComponent(Component component)
    {
        return component.name.startsWith(Version.SAI_DESCRIPTOR);
    }

    public static class Options
    {
        final Set<String> srcPaths;
        final boolean resetLevel;
        final boolean clearRepaired;
        final boolean verifySSTables;
        final boolean verifyTokens;
        final boolean invalidateCaches;
        final boolean extendedVerify;
        final boolean copyData;
        final boolean failOnMissingIndex;
        final boolean validateIndexChecksum;

        public Options(Set<String> srcPaths, boolean resetLevel, boolean clearRepaired,
                       boolean verifySSTables, boolean verifyTokens, boolean invalidateCaches,
                       boolean extendedVerify, boolean copyData, boolean failOnMissingIndex,
                       boolean validateIndexChecksum)
        {
            this.srcPaths = srcPaths;
            this.resetLevel = resetLevel;
            this.clearRepaired = clearRepaired;
            this.verifySSTables = verifySSTables;
            this.verifyTokens = verifyTokens;
            this.invalidateCaches = invalidateCaches;
            this.extendedVerify = extendedVerify;
            this.copyData = copyData;
            this.failOnMissingIndex = failOnMissingIndex;
            this.validateIndexChecksum = validateIndexChecksum;
        }

        public static Builder options(String srcDir)
        {
            return new Builder(Collections.singleton(srcDir));
        }

        public static Builder options(Set<String> srcDirs)
        {
            return new Builder(srcDirs);
        }

        public static Builder options()
        {
            return options(Collections.emptySet());
        }

        @Override
        public String toString()
        {
            return "Options{" +
                   "srcPaths='" + srcPaths + '\'' +
                   ", resetLevel=" + resetLevel +
                   ", clearRepaired=" + clearRepaired +
                   ", verifySSTables=" + verifySSTables +
                   ", verifyTokens=" + verifyTokens +
                   ", invalidateCaches=" + invalidateCaches +
                   ", extendedVerify=" + extendedVerify +
                   ", copyData=" + copyData +
                   ", failOnMissingIndex=" + failOnMissingIndex +
                   ", validateIndexChecksum=" + validateIndexChecksum +
                   '}';
        }

        static class Builder
        {
            private final Set<String> srcPaths;
            private boolean resetLevel = false;
            private boolean clearRepaired = false;
            private boolean verifySSTables = false;
            private boolean verifyTokens = false;
            private boolean invalidateCaches = false;
            private boolean extendedVerify = false;
            private boolean copyData = false;
            private boolean failOnMissingIndex = false;
            private boolean validateIndexChecksum = true;

            private Builder(Set<String> srcPath)
            {
                assert srcPath != null;
                this.srcPaths = srcPath;
            }

            public Builder resetLevel(boolean value)
            {
                resetLevel = value;
                return this;
            }

            public Builder clearRepaired(boolean value)
            {
                clearRepaired = value;
                return this;
            }

            public Builder verifySSTables(boolean value)
            {
                verifySSTables = value;
                return this;
            }

            public Builder verifyTokens(boolean value)
            {
                verifyTokens = value;
                return this;
            }

            public Builder invalidateCaches(boolean value)
            {
                invalidateCaches = value;
                return this;
            }

            public Builder extendedVerify(boolean value)
            {
                extendedVerify = value;
                return this;
            }

            public Builder copyData(boolean value)
            {
                copyData = value;
                return this;
            }

            public Builder failOnMissingIndex(boolean value)
            {
                failOnMissingIndex = value;
                return this;
            }

            public Builder validateIndexChecksum(boolean value)
            {
                validateIndexChecksum = value;
                return this;
            }

            public Options build()
            {
                return new Options(srcPaths, resetLevel, clearRepaired,
                                   verifySSTables, verifyTokens, invalidateCaches,
                                   extendedVerify, copyData, failOnMissingIndex,
                                   validateIndexChecksum);
            }
        }
    }

}
