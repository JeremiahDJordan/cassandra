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

import java.io.IOError;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponentDiscovery;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Refs;
import org.apache.lucene.index.CorruptIndexException;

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
     * the user change permissions or similar on the directory.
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
        if (options.verifySSTables || options.verifyTokens || options.failOnMissingIndex)
        {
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

                            if (options.failOnMissingIndex)
                                requireAttachedIndexes(descriptor, entry.getValue());

                            if (options.verifySSTables || options.verifyTokens)
                                verifySSTableForImport(descriptor, entry.getValue(), options.verifyTokens, options.verifySSTables, options.extendedVerify, options.validateIndexChecksum);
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
        }

        Set<SSTableReader> newSSTables = new HashSet<>();
        // without those that were in the data directory already
        Set<MovedSSTable> allMovedSSTables = new HashSet<>();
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
                    Descriptor newDescriptor = cfs.getUniqueDescriptorFor(entry.getKey(), targetDir);
                    Set<Component> components = options.copyData ? withoutIncompleteIndexes(oldDescriptor, entry.getValue()) : entry.getValue();
                    if (!options.copyData)
                        maybeMutateMetadata(entry.getKey(), options);
                    movedSSTables.add(new MovedSSTable(newDescriptor, entry.getKey(), components));
                    SSTableReader sstable = SSTableReader.moveAndOpenSSTable(cfs, entry.getKey(), newDescriptor, components, options.copyData,
                                                                             () -> prepareCopy(newDescriptor, components, options));
                    newSSTablesPerDirectory.add(sstable);
                }
                catch (Throwable t)
                {
                    newSSTablesPerDirectory.forEach(s -> s.selfRef().release());
                    if (dir != null)
                    {
                        logger.error("[{}] Failed importing sstables in directory {}", importID, dir, t);
                        failedDirectories.add(dir);
                        undoMove(importID, movedSSTables, options);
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
            if (dir != null)
                allMovedSSTables.addAll(movedSSTables);
        }

        if (newSSTables.isEmpty())
        {
            logger.info("[{}] No new SSTables were found for {}/{}", importID, cfs.getKeyspaceName(), cfs.getTableName());
            return failedDirectories;
        }

        logger.info("[{}] Loading new SSTables and building secondary indexes for {}/{}: {}", importID, cfs.getKeyspaceName(), cfs.getTableName(), newSSTables);
        if (logger.isTraceEnabled())
            logLeveling(importID, newSSTables);

        boolean isBuilding = false;
        boolean areAdded = false;
        try (Refs<SSTableReader> refs = Refs.ref(newSSTables))
        {
            abortIfDraining();

            // Validate existing SSTable-attached indexes, and then build any that are missing:
            if (!cfs.indexManager.validateSSTableAttachedIndexes(newSSTables, false, options.validateIndexChecksum))
            {
                isBuilding = true;
                cfs.indexManager.buildSSTableAttachedIndexesBlocking(newSSTables);
            }

            areAdded = true;
            cfs.getTracker().addSSTables(newSSTables, OperationType.UNKNOWN);
            for (SSTableReader reader : newSSTables)
            {
                if (options.invalidateCaches && cfs.isRowCacheEnabled())
                    invalidateCachesForSSTable(reader);
            }
        }
        catch (Throwable t)
        {
            logger.error("[{}] Failed adding SSTables", importID, t);
            // they can be in use
            if (areAdded)
                throw new RuntimeException("Failed adding SSTables", t);

            // files can't be read by an interrupted thread
            boolean isInterrupted = Thread.interrupted();
            try
            {
                release(newSSTables, t);
                if (!isBuilding)
                {
                    undoMove(importID, allMovedSSTables, options);
                    throw new RuntimeException("Failed adding SSTables", t);
                }
                deleteUnlistedIndexFiles(importID, newSSTables);
                String table = cfs.getKeyspaceName() + ' ' + cfs.getTableName();
                String message = String.format("Failed to build the indexes of the new SSTables of %s.%s. Their files are in %s and not in use. " +
                                               "When the cause is gone, nodetool refresh %s adds them",
                                               cfs.getKeyspaceName(), cfs.getTableName(), directories(newSSTables), table);
                String indexes = indexNames();
                if (!indexes.isEmpty())
                    message += String.format(", and then nodetool rebuild_index %s %s is needed for queries by the indexes", table, indexes);
                logger.error("[{}] {}", importID, message);
                throw new RuntimeException(message, t);
            }
            finally
            {
                if (isInterrupted)
                    Thread.currentThread().interrupt();
            }
        }

        logger.info("[{}] Done loading load new SSTables for {}/{}", importID, cfs.getKeyspaceName(), cfs.getTableName());
        return failedDirectories;
    }

    /**
     * Closes SSTables that aren't in the table. The storage-attached indexes know those that were checked or whose
     * index was built.
     */
    private void release(Set<SSTableReader> sstables, Throwable failure)
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        if (group != null)
            Throwables.perform(failure, () -> group.onSSTableChanged(sstables, Collections.emptySet(), group.getIndexes(), false));
        Refs.release(Refs.selfRefs(sstables), failure);
    }

    /**
     * Deletes the files of storage-attached indexes that a failed build has left and that no TOC lists, as the next
     * build would write to them.
     */
    private void deleteUnlistedIndexFiles(UUID importID, Set<SSTableReader> sstables)
    {
        for (SSTableReader sstable : sstables)
        {
            Descriptor descriptor = sstable.descriptor;
            try
            {
                Set<String> listed = new HashSet<>();
                for (Component component : TOCComponent.loadTOC(descriptor, false))
                    listed.add(component.name);

                String prefix = descriptor.filenamePart() + Component.SEPARATOR;
                for (File file : descriptor.directory.tryList(file -> file.name().startsWith(prefix)))
                {
                    String name = file.name().substring(prefix.length());
                    if (Version.tryParseFileName(name).isPresent() && !listed.contains(name))
                        file.delete();
                }
            }
            catch (IOException | RuntimeException | IOError e)
            {
                logger.error("[{}] Failed deleting the index files of {} that aren't complete", importID, descriptor, e);
            }
        }
    }

    /**
     * @return the names of the storage-attached indexes, none if they were dropped
     */
    private String indexNames()
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        Set<String> names = new TreeSet<>();
        if (group != null)
        {
            for (StorageAttachedIndex index : group.getIndexes())
                names.add(index.getIndexMetadata().name);
        }
        return String.join(" ", names);
    }

    private static Set<File> directories(Set<SSTableReader> sstables)
    {
        Set<File> directories = new TreeSet<>();
        for (SSTableReader sstable : sstables)
            directories.add(sstable.descriptor.directory);
        return directories;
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
            // only the first key is needed, and this way no missing file is made in the source directory
            sstable = SSTableReader.openForBatch(cfs, descriptor, components, cfs.metadata);
            targetDirectory = cfs.getDirectories().getLocationForDisk(cfs.diskBoundaryManager.getDiskBoundaries(cfs).getCorrectDiskForSSTable(sstable));
        }
        finally
        {
            if (sstable != null)
                sstable.selfRef().release();
        }
        return targetDirectory == null ? cfs.getDirectories().getWriteableLocationToLoadFile(new File(descriptor.baseFileUri())) : targetDirectory;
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
                listers.add(Pair.create(cfs.getDirectories().sstableLister(dir, Directories.OnTxnErr.IGNORE).skipTemporary(true), path));
            }
        }
        else
        {
            listers.add(Pair.create(cfs.getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).skipTemporary(true), null));
        }

        return listers;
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
     * or when checking its indexes, we might have started moving or copying sstables to the data directory. These need to
     * be moved back to the original name/directory, or the copies need to be deleted.
     */
    private void undoMove(UUID importID, Set<MovedSSTable> movedSSTables, Options options)
    {
        for (MovedSSTable movedSSTable : movedSSTables)
        {
            try
            {
                if (options.copyData)
                    removeCopiedSSTable(movedSSTable);
                else
                    moveSSTableBack(movedSSTable);
            }
            catch (RuntimeException | IOError e)
            {
                logger.error("[{}] Failed undoing the import of SSTable {}, files of it are left at {}", importID, movedSSTable.oldDescriptor, movedSSTable.newDescriptor, e);
            }
        }
    }

    private void moveSSTableBack(MovedSSTable movedSSTable)
    {
        // the move has failed before the data file, which is the last one
        if (!movedSSTable.newDescriptor.fileFor(Components.DATA).exists())
        {
            for (Component component : movedSSTable.components)
            {
                File moved = movedSSTable.newDescriptor.fileFor(component);
                if (moved.exists())
                    moved.move(movedSSTable.oldDescriptor.fileFor(component));
            }
            return;
        }

        logger.debug("Moving sstable {} back to {}", movedSSTable.newDescriptor.fileFor(Components.DATA)
                                                  , movedSSTable.oldDescriptor.fileFor(Components.DATA));
        // the check of the indexes deletes the files of a damaged one
        Set<Component> components = new HashSet<>(movedSSTable.components);
        components.removeIf(component -> isIndexComponent(component) && !movedSSTable.newDescriptor.fileFor(component).exists());
        SSTable.rename(movedSSTable.newDescriptor, movedSSTable.oldDescriptor, components);

        // these were made when it was opened, if the source didn't have them
        movedSSTable.newDescriptor.fileFor(Components.TOC).deleteIfExists();
        for (Component component : movedSSTable.newDescriptor.getFormat().generatedOnLoadComponents())
            movedSSTable.newDescriptor.fileFor(component).deleteIfExists();
    }

    private void removeCopiedSSTable(MovedSSTable movedSSTable)
    {
        // no logging here as for moveSSTableBack case above as logging is done in delete method
        movedSSTable.newDescriptor.getFormat().delete(movedSSTable.newDescriptor);
        // which leaves those of storage-attached indexes
        for (Component component : movedSSTable.components)
            movedSSTable.newDescriptor.fileFor(component).deleteIfExists();
    }

    /**
     * Iterates over all keys in the sstable index and invalidates the row cache
     */
    @VisibleForTesting
    void invalidateCachesForSSTable(SSTableReader reader)
    {
        try (KeyIterator iter = reader.keyIterator())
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

    /**
     * Verify an sstable for import, throws exception if there is a failure verifying.
     *
     * @param verifyTokens to verify that the tokens are owned by the current node
     * @param verifySSTables to verify the sstables given. If this is false a "quick" verification will be run, just deserializing metadata
     * @param extendedVerify to validate the values in the sstables
     * @param validateIndexChecksum to compare the checksums of the storage-attached indexes
     */
    private void verifySSTableForImport(Descriptor descriptor, Set<Component> components, boolean verifyTokens, boolean verifySSTables, boolean extendedVerify, boolean validateIndexChecksum)
    {
        SSTableReader reader = null;
        try
        {
            reader = SSTableReader.openForBatch(cfs, descriptor, components, cfs.metadata);
            IVerifier.Options verifierOptions = IVerifier.options()
                                                         .extendedVerification(extendedVerify)
                                                         .checkOwnsTokens(verifyTokens)
                                                         .quick(!verifySSTables)
                                                         .verifyAttachedIndexes(false)
                                                         .invokeDiskFailurePolicy(false)
                                                         .mutateRepairStatus(false).build();

            try (IVerifier verifier = reader.getVerifier(cfs, new OutputHandler.LogOutput(), false, verifierOptions))
            {
                verifier.verify();
            }
            verifyAttachedIndexes(reader, validateIndexChecksum);
        }
        catch (Throwable t)
        {
            throw new RuntimeException("Can't import sstable " + descriptor, t);
        }
        finally
        {
            if (reader != null)
                reader.selfRef().release();
        }
    }

    /**
     * Throws an exception if the sstable lacks files of a storage-attached index.
     */
    private void requireAttachedIndexes(Descriptor descriptor, Set<Component> components)
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        if (group == null)
            return;

        SSTableReader reader = SSTableReader.openForBatch(cfs, descriptor, components, cfs.metadata);
        try
        {
            IndexDescriptor indexDescriptor = loadIndexDescriptor(reader, group);
            if (!indexDescriptor.perSSTableComponents().isComplete())
                throw new IllegalStateException(String.format("Missing SAI index to import for SSTable %s on %s.%s",
                                                              descriptor, cfs.getKeyspaceName(), cfs.getTableName()));

            for (StorageAttachedIndex index : group.getIndexes())
            {
                if (!indexDescriptor.perIndexComponents(index.getIndexContext()).isComplete())
                    throw new IllegalStateException(String.format("Missing SAI index to import for index %s on %s.%s",
                                                                  index.getIndexMetadata().name, cfs.getKeyspaceName(), cfs.getTableName()));
            }
        }
        finally
        {
            reader.selfRef().release();
        }
    }

    /**
     * Throws an exception if the files of a storage-attached index are damaged, or if missing ones can't be built, and
     * changes none of them. Missing ones are built when the sstable is in the data directory.
     */
    private void verifyAttachedIndexes(SSTableReader reader, boolean validateChecksum) throws CorruptIndexException
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        if (group == null || group.getIndexes().isEmpty())
            return;

        IndexDescriptor descriptor = loadIndexDescriptor(reader, group);
        IndexComponents.ForRead perSSTable = descriptor.perSSTableComponents();
        if (perSSTable.isComplete())
        {
            if (perSSTable.isEmpty())
                throw new CorruptIndexException("Missing SAI components of all indexes", reader.getFilename());
            verifyComponents(perSSTable, validateChecksum);
        }

        for (StorageAttachedIndex index : group.getIndexes())
        {
            IndexContext context = index.getIndexContext();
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

        // when an index is opened, the checksum of this one is always compared
        components.onDiskFormat().validateIndexComponent(components.get(components.metadataComponent()), true);
    }

    /**
     * That of the group would stay in memory, and be used for another import of the same files.
     */
    private IndexDescriptor loadIndexDescriptor(SSTableReader reader, StorageAttachedIndexGroup group)
    {
        Set<IndexContext> contexts = new HashSet<>();
        for (StorageAttachedIndex index : group.getIndexes())
            contexts.add(index.getIndexContext());
        return IndexDescriptor.load(reader, contexts, () -> StorageAttachedIndexGroup.versionForNewSSTables(cfs));
    }

    /**
     * Depending on the options passed in, this might reset level on the sstable to 0 and/or remove the repair information
     * from the sstable
     */
    private void maybeMutateMetadata(Descriptor descriptor, Options options) throws IOException
    {
        if ((options.resetLevel || options.clearRepaired) && descriptor.fileFor(Components.STATS).exists())
        {
            descriptor.getMetadataSerializer().mutate(descriptor, "the state of an imported sstable", stats -> {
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
    private void prepareCopy(Descriptor descriptor, Set<Component> components, Options options)
    {
        try
        {
            if (components.contains(Components.TOC))
            {
                Set<Component> toc = TOCComponent.loadTOC(descriptor, false);
                toc.removeIf(SSTableImporter::isIndexComponent);
                toc.addAll(Sets.filter(components, SSTableImporter::isIndexComponent));
                TOCComponent.rewriteTOC(descriptor, toc);
            }
            maybeMutateMetadata(descriptor, options);
        }
        catch (IOException | FSWriteError e)
        {
            throw new RuntimeException("Failed to change the metadata of " + descriptor, e);
        }
    }

    /**
     * Leaves out the files of storage-attached indexes that have to be built. The build writes to files that have the
     * names of the new ones, and in the data directory they would be hard links to those of the source. A table without
     * such an index needs none of them, and they can be of a version that this node doesn't know.
     */
    private Set<Component> withoutIncompleteIndexes(Descriptor descriptor, Set<Component> components)
    {
        if (StorageAttachedIndexGroup.getIndexGroup(cfs) == null)
            return Sets.filter(components, component -> !isIndexComponent(component));

        SSTableIndexComponentsState state = IndexComponentDiscovery.instance().discoverComponents(descriptor, cfs.metadata());
        // the names of the complete indexes, and null if the files that they share are complete
        Set<String> complete = new HashSet<>();
        for (Component component : components)
        {
            Version.ParsedFileName file = Version.tryParseFileName(component.name).orElse(null);
            if (file != null && isInUse(file, state) && (file.component == IndexComponentType.GROUP_COMPLETION_MARKER || file.component == IndexComponentType.COLUMN_COMPLETION_MARKER))
                complete.add(file.indexName);
        }

        Set<Component> remaining = new HashSet<>();
        for (Component component : components)
        {
            Version.ParsedFileName file = Version.tryParseFileName(component.name).orElse(null);
            if (file == null || isInUse(file, state) && complete.contains(null) && complete.contains(file.indexName))
                remaining.add(component);
        }
        return remaining;
    }

    private static boolean isInUse(Version.ParsedFileName file, SSTableIndexComponentsState state)
    {
        return file.buildId.equals(file.indexName == null ? state.perSSTableBuild() : state.perIndexBuild(file.indexName));
    }

    private static boolean isIndexComponent(Component component)
    {
        return component.name.startsWith(Version.SAI_DESCRIPTOR);
    }

    public static class Options
    {
        private final Set<String> srcPaths;
        private final boolean resetLevel;
        private final boolean clearRepaired;
        private final boolean verifySSTables;
        private final boolean verifyTokens;
        private final boolean invalidateCaches;
        private final boolean extendedVerify;
        private final boolean copyData;
        private final boolean failOnMissingIndex;
        public final boolean validateIndexChecksum;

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
                   ", copyData= " + copyData +
                   ", failOnMissingIndex= " + failOnMissingIndex +
                   ", validateIndexChecksum= " + validateIndexChecksum +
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
