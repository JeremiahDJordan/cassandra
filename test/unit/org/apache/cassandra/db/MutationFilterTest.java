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

package org.apache.cassandra.db;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.schema.TableMetadata;

import static org.junit.Assert.assertEquals;

public class MutationFilterTest extends CQLTester
{
    @Test
    public void testFilterTestsEachTableOnce()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata first = currentTableMetadata();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata second = currentTableMetadata();
        Mutation mutation = Mutation.merge(Arrays.asList(new RowUpdateBuilder(first, 0, 1).add("v", 1).build(),
                                                         new RowUpdateBuilder(second, 0, 1).add("v", 1).build()));

        // the answer for the second table changes after it is first asked, as for a table dropped meanwhile
        AtomicInteger asked = new AtomicInteger();
        Mutation filtered = mutation.filter(id -> id.equals(second.id) && asked.getAndIncrement() == 0);
        assertEquals(Collections.singleton(second.id), filtered.getTableIds());
    }
}
