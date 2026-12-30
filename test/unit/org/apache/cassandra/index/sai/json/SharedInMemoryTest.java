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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import org.junit.Test;

import org.apache.lucene.search.DocIdSetIterator;

import static org.assertj.core.api.Assertions.assertThat;

public class SharedInMemoryTest
{
    @Test
    public void testRandomRows()
    {
        Random random = new Random(7);
        for (int count : new int[]{ 0, 1, 255, 256, 257, 5000 })
        {
            SharedInMemory shared = new SharedInMemory();
            int[] rows = new int[count];
            for (int by = 0; by < count; by++)
            {
                rows[by] = random.nextInt(10_000);
                shared.add(rows[by], by);
            }
            for (int end : new int[]{ 0, count / 3, count })
            {
                TreeSet<Integer> expected = new TreeSet<>();
                for (int by = 0; by < end; by++)
                    expected.add(rows[by]);
                List<SharedInMemory.Rows> all = new ArrayList<>();
                shared.addTo(all, end);
                assertThat(all.stream().allMatch(SharedInMemory.Rows::isEmpty)).isEqualTo(expected.isEmpty());
                SharedInMemory.Walk walk = new SharedInMemory.Walk(all);
                List<Integer> found = new ArrayList<>();
                for (int row = walk.firstFrom(0); row != DocIdSetIterator.NO_MORE_DOCS; row = walk.firstFrom(row + 1))
                    found.add(row);
                assertThat(found).containsExactlyElementsOf(expected);
                walk = new SharedInMemory.Walk(all);
                for (int row = random.nextInt(50); row < 10_000; row += random.nextInt(50))
                    assertThat(walk.firstFrom(row) == row).isEqualTo(expected.contains(row));
            }
        }
    }
}
