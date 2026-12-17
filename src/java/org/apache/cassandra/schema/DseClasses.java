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

package org.apache.cassandra.schema;

import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;

/**
 * The classes of DSE that this release loads for the tables DSE created: those only such tables use, and DSE's table
 * features, which dse_table_features_enabled keeps.
 */
public final class DseClasses
{
    public static final String DATE_TIERED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.DateTieredCompactionStrategy";
    public static final String SOLR_AUGMENTATION_TRIGGER = "com.datastax.bdp.search.solr.triggers.SolrAugmentationTrigger";
    public static final String CONFIG_ONLY_INDEX = "com.datastax.bdp.util.ConfigOnlyIndex";

    public static final String TIERED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.TieredCompactionStrategy";
    public static final String MEMORY_ONLY_STRATEGY = "org.apache.cassandra.db.compaction.MemoryOnlyStrategy";
    public static final String CFS_COMPACTION_STRATEGY = "com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy";
    // has the name of Apache Cassandra's SASI index
    public static final String SASI_INDEX = "org.apache.cassandra.index.sasi.SASIIndex";

    private static final Set<String> TABLE_FEATURE_STRATEGIES = ImmutableSet.of(TIERED_COMPACTION_STRATEGY, MEMORY_ONLY_STRATEGY, CFS_COMPACTION_STRATEGY);

    private DseClasses()
    {
    }

    /** Whether the compaction strategy of full or short name {@code name} is one of DSE's table features. */
    public static boolean isTableFeatureStrategy(@Nullable String name)
    {
        return name != null && TABLE_FEATURE_STRATEGIES.contains(CompactionParams.fullClassName(name));
    }

    /** The refusal of {@code name}, a class or option, in a schema change. */
    public static String onlyForDseTables(String name)
    {
        return name + " is only for the tables DSE created with it";
    }
}
