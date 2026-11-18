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

package org.apache.cassandra.index.sai.disk.v2;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class DiskBinarySearchTest
{
    @Test
    public void testFirstValueAfterAGap()
    {
        // the row ids of the vectors of an sstable whose row 6 (e.g. a static row) has none
        int[] rowIds = { 0, 1, 2, 3, 4, 5, 7, 8 };
        assertEquals(6, DiskBinarySearch.searchFloor(0, rowIds.length, 6, i -> rowIds[(int) i]));
        assertEquals(-1, DiskBinarySearch.searchFloor(0, rowIds.length, 9, i -> rowIds[(int) i]));
        assertEquals(0, DiskBinarySearch.searchFloor(0, rowIds.length, -1, i -> rowIds[(int) i]));
    }
}
