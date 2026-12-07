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

package com.datastax.bdp.cassandra.db.tiered;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.apache.cassandra.db.Directories;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableMetadata;

/**
 * A tier set: the paths of each tier, fastest first, and the local options that override the compaction options of
 * the tables that use it.
 */
public class TieredStorageConfig
{
    public final Map<String, String> localOptions;
    public final List<Tier> tiers;

    TieredStorageConfig(List<Tier> tiers, Map<String, String> localOptions)
    {
        this.tiers = ImmutableList.copyOf(tiers);
        this.localOptions = ImmutableMap.copyOf(localOptions);
    }

    /**
     * The tier set {@code name} of {@code tiered_storage_options}. Each tier needs at least one path, which no other
     * tier has; missing paths are created, and a path a tier lists twice is kept once.
     */
    static TieredStorageConfig fromYaml(String name, TieredStorageYamlConfig yaml)
    {
        if (yaml == null || yaml.tiers == null || yaml.tiers.isEmpty())
            throw new ConfigurationException(String.format("No tiers provided for the tiered storage configuration '%s'", name), false);
        List<Tier> tiers = new ArrayList<>(yaml.tiers.size());
        Set<File> allPaths = new HashSet<>();
        for (int level = 0; level < yaml.tiers.size(); level++)
        {
            TieredStorageYamlConfig.Tier tier = yaml.tiers.get(level);
            if (tier == null || tier.paths == null || tier.paths.isEmpty())
                throw new ConfigurationException(String.format("No paths provided for tier %d of '%s'", level, name), false);
            List<File> paths = new ArrayList<>(tier.paths.size());
            for (String path : tier.paths)
            {
                File file = new File(path);
                if (!file.exists() && !file.tryCreateDirectories())
                    throw new ConfigurationException(String.format("Path '%s' provided for tier %d of '%s' does not exist", path, level, name), false);
                if (!file.isDirectory())
                    throw new ConfigurationException(String.format("Path '%s' provided for tier %d of '%s' is not a directory", path, level, name), false);
                File canonical = file.toCanonical();
                if (paths.contains(canonical))
                    continue;
                if (!allPaths.add(canonical))
                    throw new ConfigurationException(String.format("Path '%s' provided for tier %d of '%s' belongs to another tier", path, level, name), false);
                paths.add(canonical);
            }
            tiers.add(new Tier(paths));
        }
        Map<String, String> localOptions = new HashMap<>();
        if (yaml.local_options != null)
            yaml.local_options.forEach((option, value) -> localOptions.put(option, String.valueOf(value)));
        return new TieredStorageConfig(tiers, localOptions);
    }

    /**
     * The table's compaction options with the local options of this tier set applied over them.
     */
    public Map<String, String> applyLocalOptions(Map<String, String> options)
    {
        Map<String, String> applied = new HashMap<>(options);
        applied.putAll(localOptions);
        return applied;
    }

    public static class Tier
    {
        public final List<File> paths;

        Tier(List<File> paths)
        {
            this.paths = ImmutableList.copyOf(paths);
        }

        public Directories.DataDirectory[] createDataDirectories()
        {
            Directories.DataDirectory[] directories = new Directories.DataDirectory[paths.size()];
            for (int i = 0; i < paths.size(); i++)
                directories[i] = new Directories.DataDirectory(paths.get(i));
            return directories;
        }

        public Directories createDirectories(TableMetadata metadata)
        {
            return new Directories(metadata, createDataDirectories());
        }
    }
}
