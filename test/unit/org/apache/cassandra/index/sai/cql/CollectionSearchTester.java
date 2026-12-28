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

package org.apache.cassandra.index.sai.cql;

import org.junit.After;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;

/**
 * Runs the checks of a test on the data in the memtable, in SSTables with indexes of the formats GA and JA, and in all of
 * them.
 */
public abstract class CollectionSearchTester extends SAITester
{
    @After
    public void restoreFormat()
    {
        SAIUtil.resetCurrentVersion();
    }

    /**
     * Runs the given setup, that creates the table, and the checks with each format.
     */
    protected void withFormats(CheckedFunction setup, CheckedFunction checks) throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            setup.apply();
            runThenFlushThenCompact(checks);
        }
    }

    /**
     * Runs the given inserts, each in an SSTable with the index format GA or JA, in turn, but the last one, which stays
     * in the memtable, and then the checks.
     */
    protected void withMixedFormats(CheckedFunction checks, String... inserts) throws Throwable
    {
        disableCompaction();
        for (int i = 0; i < inserts.length; i++)
        {
            SAIUtil.setCurrentVersion(i % 2 == 0 ? Version.GA : Version.JA);
            execute(inserts[i]);
            if (i < inserts.length - 1)
                flush();
        }
        runThenFlushThenCompact(checks);
    }

    /**
     * Checks the rows that a query with the given conditions returns, and those that its replica does, as the coordinator
     * filters again the rows that it gets.
     */
    protected void assertMatches(String where, Integer... keys) throws Throwable
    {
        Object[][] rows = new Object[keys.length][];
        for (int i = 0; i < keys.length; i++)
            rows[i] = row(keys[i]);
        String query = "SELECT k FROM %s WHERE " + where;
        assertRowsIgnoringOrder(where, execute(query), rows);
        assertRowsIgnoringOrder(where + " on the replica", executeInternal(query), rows);
    }
}
