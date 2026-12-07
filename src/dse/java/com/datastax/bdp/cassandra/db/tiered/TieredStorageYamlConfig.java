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
import java.util.List;
import java.util.Map;

/**
 * A tier set of {@code tiered_storage_options}, as in DSE's dse.yaml: its tiers, fastest first, and the compaction
 * options that override those of the tables that use it on this node.
 */
public class TieredStorageYamlConfig
{
    public List<Tier> tiers = new ArrayList<>();
    // values as dse.yaml has them, such as numbers
    public Map<String, Object> local_options = new HashMap<>();

    public static class Tier
    {
        public List<String> paths = new ArrayList<>();
    }
}
