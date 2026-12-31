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

import org.junit.After;
import org.junit.BeforeClass;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Tests of JSON indexes, which can't be created in the default storage_compatibility_mode of the tests.
 */
public abstract class JsonCQLTester extends CQLTester implements InternalSearch
{
    static void startNetwork()
    {
        requireNetwork();
    }

    @BeforeClass
    public static void setUpClass()
    {
        setUpClass(StorageCompatibilityMode.NONE);
    }

    /** Start some random runs with documents that a new index has to read from the table. */
    protected JsonTableModel createTableForRandomQueries(boolean hasDocuments)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        JsonTableModel model = new JsonTableModel();
        if (hasDocuments)
        {
            String start = "x".repeat(160);
            String[] documents = {
                "{\"price\": 1e400, \"title\": \"shoe shoes\"}",
                "{\"price\": \"" + start + "b\", \"title\": \"shoe\"}",
                "{\"price\": \"" + start + "a\", \"title\": \"shoe\"}",
                "{\"" + "p".repeat(1100) + "\": 1, \"price\": 3, \"title\": \"running\"}"
            };
            for (int i = 0; i < documents.length; i++)
            {
                JsonTableModel.Write write = JsonTableModel.Write.updateDoc("before" + i, documents[i], i + 1);
                execute(write.cql, write.values);
                model.apply(write);
            }
        }
        return model;
    }

    @After
    public void checkNoChunksAreInUse()
    {
        ChunksInUse.assertNone();
    }

    protected static void setUpClass(StorageCompatibilityMode mode)
    {
        setMode(mode);
        CQLTester.setUpClass();
    }

    static void setMode(StorageCompatibilityMode mode)
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }
}
