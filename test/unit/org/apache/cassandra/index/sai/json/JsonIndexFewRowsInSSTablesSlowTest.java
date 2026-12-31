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

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import org.apache.cassandra.index.json.search.SlowRows;
import org.apache.cassandra.inject.Injections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The same with a table that is taken for a slow one, whose rows are read together.
 */
public class JsonIndexFewRowsInSSTablesSlowTest extends JsonIndexFewRowsInSSTablesTest
{
    private static long tasks;

    @BeforeClass
    public static void countTasks()
    {
        tasks = SlowRows.tasksOfOthers();
    }

    @AfterClass
    public static void checkTasks()
    {
        assertThat(SlowRows.tasksOfOthers()).isGreaterThan(tasks);
    }

    @Before
    public void takeTablesForSlowOnes() throws Throwable
    {
        SlowRows.inject();
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }
}
