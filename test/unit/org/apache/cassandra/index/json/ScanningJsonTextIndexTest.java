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

package org.apache.cassandra.index.json;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;

import static org.assertj.core.api.Assertions.assertThat;

public class ScanningJsonTextIndexTest extends JsonTextIndexTester
{
    @Override
    protected String indexClass()
    {
        return ScanningJsonIndex.class.getName();
    }

    /**
     * The lists have given some entries when the rows turn out to be cheaper.
     */
    @Test
    public void testRowsAfterSomeEntriesOfTheLists()
    {
        long refused = JsonSearchMetrics.endedByLimit.getCount();
        ScanningJsonIndex.filteredRows.set(0);
        ScanningJsonIndex.wordsForAnEntry = 100;
        try
        {
            checkListsAndRowsOfAFilter();
        }
        finally
        {
            ScanningJsonIndex.wordsForAnEntry = 0;
        }
        assertThat(ScanningJsonIndex.filteredRows.getAndSet(0)).isPositive();
        // these searches went on with the rows
        assertThat(JsonSearchMetrics.endedByLimit.getCount()).isEqualTo(refused);
    }

    @Test
    public void testRowsAreNotReadForFewWords()
    {
        createTenants();
        String search = "{\"filter\": {\"tenant\": \"small\"}, \"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 5}}}";
        ScanningJsonIndex.filteredRows.set(0);
        // four rows are cheaper than 154 words
        assertThat(ids(search, 10)).hasSize(4);
        assertThat(ScanningJsonIndex.filteredRows.getAndSet(0)).isPositive();
        // and 154 words cheaper than 150 rows
        assertThat(ids(search.replace("small", "big"), 200)).hasSize(150);
        assertThat(ScanningJsonIndex.filteredRows.get()).isZero();
    }

    /**
     * With each letter that is typed the search is another one, but its filter is the same.
     */
    @Test
    public void testRowsAreCountedOnceForAFilter()
    {
        createTenants();
        String search = "{\"filter\": {\"tenant\": \"%s\"}, \"sort\": {\"$search\": {\"query\": \"%s\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 600_000))
        {
            ScanningJsonIndex.countedFilters.set(0);
            for (String typed : new String[]{ "sh", "sho", "shoe", "shoez" })
                assertThat(ids(String.format(search, "small", typed), 10)).as(typed).hasSize(4);
            assertThat(ScanningJsonIndex.countedFilters.get()).isEqualTo(1);
            assertThat(ids(String.format(search, "big", "shoe"), 200)).hasSize(150);
            assertThat(ScanningJsonIndex.countedFilters.getAndSet(0)).isEqualTo(2);
        }
    }
}
