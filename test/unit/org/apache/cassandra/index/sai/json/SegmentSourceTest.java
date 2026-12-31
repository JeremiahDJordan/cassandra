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

import org.junit.Test;

import org.apache.cassandra.index.sai.disk.json.KeyedRows;

import static org.assertj.core.api.Assertions.assertThat;

public class SegmentSourceTest
{
    /**
     * A document with the number of a deletion would delete the row.
     */
    @Test
    public void testNoDocumentHasTheNumberOfADeletion()
    {
        for (long hash : new long[]{ 0, 1L << 48, -1L << 48, Long.MIN_VALUE })
            assertThat(SegmentSource.numberOf(hash)).as("%x", hash).isNotEqualTo(KeyedRows.DELETION);
        for (long hash : new long[]{ -1, 1, Long.MAX_VALUE, 0x1234_5678_9ABC_DEF0L })
            assertThat(SegmentSource.numberOf(hash)).as("%x", hash).isBetween(1L, (1L << 48) - 1).isEqualTo(hash & (1L << 48) - 1);
    }
}
