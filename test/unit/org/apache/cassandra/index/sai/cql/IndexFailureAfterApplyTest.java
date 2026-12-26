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

import org.junit.Test;

import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class IndexFailureAfterApplyTest extends SAITester
{
    /** A rebuild indexes a row that the index missed because its indexer failed on a trie memtable. */
    @Test
    public void testRebuildRepairsTheFailedWriteInTheMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 1)");

        Injection failure = newFailureOnEntry("sai_insert_fails",
                                              Class.forName("org.apache.cassandra.index.sai.StorageAttachedIndex$UpdateIndexer"),
                                              "insertRow",
                                              RuntimeException.class);
        Injections.inject(failure);
        assertThatThrownBy(() -> execute("INSERT INTO %s (pk, ck, v) VALUES (1, 0, 1)")).isInstanceOf(WriteFailureException.class);
        failure.disable();

        // the write is applied, and the index missed it
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s"), row(0), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE v = 1"), row(0));

        rebuildIndexes(index);
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v = 1"), row(0), row(1));
    }
}
