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

package com.datastax.bdp.search.solr.triggers;

import java.util.Collection;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.triggers.ITrigger;

/**
 * The trigger DSE Search left on the tables of search indexes created before DSE 6. As on DSE 6, it adds nothing to a
 * write.
 */
public class SolrAugmentationTrigger implements ITrigger
{
    @Override
    public Collection<Mutation> augment(Partition update)
    {
        return null;
    }
}
