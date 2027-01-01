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
package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteOrder;
import java.nio.file.NoSuchFileException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

import com.google.common.collect.MapMaker;

import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.ComponentsContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentDiscovery;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDefinitionDigest;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableStreamRebuildState;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The builds of a JSON index for the sstables of its table, whose files are SAI components.
 */
final class JsonComponents implements ComponentsContext
{
    /**
     * What is written together with an sstable. SAI's is 0, which isn't in the names, and an index with a number for its name would be taken for a generation then.
     */
    private static final int FIRST_GENERATION = 1;

    /**
     * The last generation of each index name of an sstable that this process has given to a build or has used, if it is after the first one, also when the index was dropped since.
     * No two builds have files of the same names, which readers and the chunk cache go by. The keys are what all readers of an sstable share, so an entry goes with the last
     * of them.
     */
    private static final Map<SSTableStreamRebuildState, Map<String, Integer>> lastGenerations = new MapMaker().weakKeys().makeMap();

    private final JsonIndex index;
    private final String name;
    private final String keyspace;
    private final ClusteringComparator comparator;
    private final IndexMetadata definition;

    JsonComponents(JsonIndex index, String keyspace, ClusteringComparator comparator)
    {
        this.index = index;
        this.name = index.getIndexMetadata().name;
        this.keyspace = keyspace;
        this.comparator = comparator;
        Map<String, String> options = new HashMap<>(index.getIndexMetadata().options);
        // only searches use the vector column
        options.remove(JsonIndex.VECTOR_COLUMN_OPTION);
        // and only writes the limits
        options.keySet().removeAll(JsonIndex.LIMIT_OPTIONS);
        this.definition = IndexMetadata.fromSchemaMetadata(name, index.getIndexMetadata().kind, options);
    }

    @Override
    public String getIndexName()
    {
        return name;
    }

    @Override
    public String temporaryFileName()
    {
        return name;
    }

    @Override
    public IndexMetadata getIndexMetadata()
    {
        return definition;
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(Version version)
    {
        Set<IndexComponentType> types = SegmentFiles.types(index.textPaths());
        types.add(IndexComponentType.COLUMN_COMPLETION_MARKER);
        return types;
    }

    @Override
    public ByteOrder byteOrderFor(IndexComponentType component, Version version)
    {
        return ByteOrder.LITTLE_ENDIAN;
    }

    private IndexComponents.ForWrite build(Descriptor descriptor, ComponentsBuildId build)
    {
        return IndexDescriptor.empty(descriptor, comparator).newPerIndexComponentsForWrite(this, build);
    }

    /**
     * @return the build that a flush or a compaction writes
     */
    IndexComponents.ForWrite ofNewSSTable(Descriptor descriptor)
    {
        return build(descriptor, ComponentsBuildId.of(Version.current(keyspace), FIRST_GENERATION));
    }

    Set<Component> namesForNewSSTable()
    {
        return IndexDescriptor.perIndexComponentsForBuild(this, ComponentsBuildId.of(Version.current(keyspace), FIRST_GENERATION));
    }

    /**
     * Finds the last generation of each sstable, before {@link #next} gives new ones.
     *
     * @param collectFiles whether to return the names of this index in storage, including those not in the TOC
     */
    Map<SSTableReader, Set<Component>> countBuilds(Collection<SSTableReader> sstables, boolean collectFiles) throws IOException
    {
        Map<SSTableReader, Set<String>> listed = SSTableWatcher.instance.listSAIComponentFiles(sstables);
        Map<SSTableReader, Set<Component>> files = collectFiles ? new HashMap<>() : Collections.emptyMap();
        for (SSTableReader sstable : sstables)
        {
            // the first one can have been there and gone with a dropped index
            int last = Math.max(FIRST_GENERATION, maxGeneration(sstable.components()));
            Set<Component> onDisk = collectFiles ? new HashSet<>() : null;
            for (String file : listed.getOrDefault(sstable, Collections.emptySet()))
            {
                Version.ParsedFileName parsed = parse(file);
                if (parsed == null)
                    continue;
                last = Math.max(last, parsed.buildId.generation());
                if (onDisk != null)
                    onDisk.add(new Component(SSTableFormat.Components.Types.CUSTOM, file));
            }
            if (onDisk != null)
                files.put(sstable, onDisk);
            count(sstable, last);
        }
        return files;
    }

    int maxGeneration(Iterable<Component> components)
    {
        int last = 0;
        for (Component component : components)
        {
            Version.ParsedFileName parsed = parse(component.name);
            if (parsed != null)
                last = Math.max(last, parsed.buildId.generation());
        }
        return last;
    }

    private void count(SSTableReader sstable, int generation)
    {
        lastGenerations.computeIfAbsent(sstable.streamRebuildState(), state -> new ConcurrentHashMap<>()).merge(name, generation, Math::max);
    }

    /**
     * @return another build of an sstable that {@link #countBuilds} was called for
     */
    IndexComponents.ForWrite next(SSTableReader sstable)
    {
        int generation = lastGenerations.get(sstable.streamRebuildState()).merge(name, 1, Integer::sum);
        return build(sstable.descriptor, ComponentsBuildId.of(Version.current(keyspace), generation));
    }

    /**
     * @param build that searches use, which others can have made
     */
    void used(SSTableReader sstable, ComponentsBuildId build)
    {
        if (build.generation() > FIRST_GENERATION)
            count(sstable, build.generation());
    }

    SegmentFiles files(IndexComponents.ForWrite components)
    {
        return new SegmentFiles(components, index.documents().name(), index.patternPaths(), index.textPaths());
    }

    /**
     * @return the build that the sstable has for the definition of this index, or {@code null} if it has no complete one
     */
    @Nullable
    IndexComponents.ForWrite complete(SSTableReader sstable)
    {
        return complete(sstable.descriptor, IndexComponentDiscovery.instance().discoverComponents(sstable).perIndexBuild(name));
    }

    /**
     * @return the build that an sstable that isn't in the table yet has for the definition of this index, or {@code null} if it has none with all files
     */
    @Nullable
    IndexComponents.ForWrite completeForImport(Descriptor descriptor, TableMetadata table)
    {
        IndexComponents.ForWrite build = complete(descriptor, IndexComponentDiscovery.instance().discoverComponents(descriptor, table).perIndexBuild(name));
        if (build == null)
            return null;
        for (Component component : build.allAsCustomComponents())
        {
            if (!descriptor.fileFor(component).exists())
                return null;
        }
        return build;
    }

    @Nullable
    private IndexComponents.ForWrite complete(Descriptor descriptor, @Nullable ComponentsBuildId id)
    {
        if (id == null || id.version().isApache())
            return null;
        IndexComponents.ForWrite build = build(descriptor, id);
        // all files are always written, so one that isn't there is damage, which the opening finds out
        for (IndexComponentType type : perIndexComponentTypes(id.version()))
            build.addOrGet(type);
        try
        {
            byte[] marker = IndexDefinitionDigest.readMarker(build.get(IndexComponentType.COLUMN_COMPLETION_MARKER).file());
            // an empty one is accepted for indexes from before the digest, which aren't of this kind
            return marker.length > 0 && IndexDefinitionDigest.matches(marker, definition, isAnalyzedMapEntries()) ? build : null;
        }
        catch (NoSuchFileException e)
        {
            return null;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @return those of the names that an index with the name of this one has, of any kind and build
     */
    Set<Component> ofThisName(Iterable<Component> components)
    {
        Set<Component> ofThisName = new HashSet<>();
        for (Component component : components)
        {
            if (parse(component.name) != null)
                ofThisName.add(component);
        }
        return ofThisName;
    }

    @Nullable
    private Version.ParsedFileName parse(String fileName)
    {
        Optional<Version.ParsedFileName> parsed = Version.tryParseFileName(fileName);
        return parsed.isPresent() && name.equals(parsed.get().indexName) ? parsed.get() : null;
    }

    /**
     * @param names of this index
     * @return the files by their builds, as far as they exist
     */
    Collection<IndexComponents.ForWrite> builds(Descriptor descriptor, Iterable<Component> names)
    {
        Map<ComponentsBuildId, Set<IndexComponentType>> types = new HashMap<>();
        for (Component component : names)
        {
            Version.ParsedFileName parsed = parse(component.name);
            if (parsed != null && parsed.component != null)
                types.computeIfAbsent(parsed.buildId, id -> new HashSet<>()).add(parsed.component);
        }
        Set<IndexComponents.ForWrite> builds = new HashSet<>();
        IndexDescriptor indexDescriptor = IndexDescriptor.empty(descriptor, comparator);
        for (Map.Entry<ComponentsBuildId, Set<IndexComponentType>> build : types.entrySet())
            builds.add(indexDescriptor.perIndexComponentsOfBuild(this, build.getKey(), build.getValue()));
        return builds;
    }
}
