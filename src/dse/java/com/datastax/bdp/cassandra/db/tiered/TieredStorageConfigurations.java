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
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The tier sets of {@code tiered_storage_options}.
 */
public final class TieredStorageConfigurations
{
    private static final Logger logger = LoggerFactory.getLogger(TieredStorageConfigurations.class);

    private static volatile Map<String, TieredStorageConfig> configs = ImmutableMap.of();

    private TieredStorageConfigurations()
    {
    }

    /**
     * Registers the tier sets of {@code tiered_storage_options}, creating missing tier paths, and returns the paths of
     * all their tiers.
     */
    public static File[] init(Map<String, TieredStorageYamlConfig> options)
    {
        ImmutableMap.Builder<String, TieredStorageConfig> builder = ImmutableMap.builder();
        Set<File> paths = new LinkedHashSet<>();
        for (Map.Entry<String, TieredStorageYamlConfig> entry : (options == null ? Collections.<String, TieredStorageYamlConfig>emptyMap() : options).entrySet())
        {
            TieredStorageConfig config = TieredStorageConfig.fromYaml(entry.getKey(), entry.getValue());
            builder.put(entry.getKey(), config);
            for (TieredStorageConfig.Tier tier : config.tiers)
                paths.addAll(tier.paths);
        }
        configs = builder.build();
        return paths.toArray(new File[0]);
    }

    public static TieredStorageConfig getConfig(String name)
    {
        return configs.get(name);
    }

    /**
     * The tier set {@code name}, or, when this node doesn't have it, a single tier over the data directories.
     */
    public static TieredStorageConfig getConfigOrDefault(String name, TableMetadata table)
    {
        TieredStorageConfig config = getConfig(name);
        if (config != null)
            return config;
        // a strategy is created for each disk, repair state and reload
        NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, "missing-tiered-config:" + table.id, 1, TimeUnit.HOURS,
                         "{} uses the tiered storage configuration '{}', which tiered_storage_options of this node doesn't have: " +
                         "its sstables are written to the data directories until it is added and the node restarted", table, name);
        List<File> dataDirectories = new ArrayList<>();
        for (File directory : DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations())
            dataDirectories.add(directory.toCanonical());
        return new TieredStorageConfig(Collections.singletonList(new TieredStorageConfig.Tier(dataDirectories)), ImmutableMap.of());
    }
}
