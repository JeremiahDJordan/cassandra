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

/**
 * Histories of three steps with some kinds of writes, and of two steps with all kinds.
 */
public class RowHistoriesTest extends RowHistoriesTester
{
    @Test
    public void testThreeSteps() throws Throwable
    {
        check(SOME, 3, Schedule.FLUSHES);
    }

    @Test
    public void testThreeStepsWithCompaction() throws Throwable
    {
        check(SOME, 3, Schedule.COMPACTED_BETWEEN);
    }

    @Test
    public void testThreeStepsWithTwoInOneMemtable() throws Throwable
    {
        check(SOME, 3, Schedule.ONE_MEMTABLE);
    }

    @Test
    public void testTwoStepsWithAllWrites() throws Throwable
    {
        check(ALL, 2, Schedule.FLUSHES);
    }

    @Test
    public void testTwoStepsWithAllWritesInOneMemtable() throws Throwable
    {
        check(ALL, 2, Schedule.ONE_MEMTABLE);
    }
}
