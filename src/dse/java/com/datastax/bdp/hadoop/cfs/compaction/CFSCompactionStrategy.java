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

package com.datastax.bdp.hadoop.cfs.compaction;

import java.util.Map;

import org.apache.cassandra.db.compaction.CompactionStrategyFactory;
import org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy;
import org.apache.cassandra.exceptions.ConfigurationException;

/**
 * DSE's CFSCompactionStrategy, for the sblocks tables of the CFS keyspaces DSE 5.1 created. As in DSE, it is
 * {@link SizeTieredCompactionStrategy}, and {@code max_sstable_fragmentation} and {@code max_multirow_sstable_count} are
 * accepted and have no effect.
 */
public class CFSCompactionStrategy extends SizeTieredCompactionStrategy
{
    static final String MAX_SSTABLE_FRAGMENTATION_KEY = "max_sstable_fragmentation";
    static final String MAX_MULTIROW_SSTABLE_COUNT_KEY = "max_multirow_sstable_count";

    public CFSCompactionStrategy(CompactionStrategyFactory factory, Map<String, String> options)
    {
        super(factory, options);
    }

    public static Map<String, String> validateOptions(Map<String, String> options) throws ConfigurationException
    {
        Map<String, String> uncheckedOptions = SizeTieredCompactionStrategy.validateOptions(options);
        uncheckedOptions.remove(MAX_SSTABLE_FRAGMENTATION_KEY);
        uncheckedOptions.remove(MAX_MULTIROW_SSTABLE_COUNT_KEY);
        return uncheckedOptions;
    }
}
