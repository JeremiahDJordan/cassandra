/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.cql;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.net.MessagingService;

/**
 * A node that is pinned to an older messaging version refuses the features that this version doesn't support, also with
 * new_feature_peer_version_check: none.
 */
public class PinnedMessagingVersionTest extends SAITester
{
    private static Config.NewFeaturePeerVersionCheck check;

    @BeforeClass
    public static void setUpClass()
    {
        CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION.setInt(MessagingService.VERSION_DS_11);
        CQLTester.setUpClass();
        check = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
    }

    @AfterClass
    public static void restoreCheck()
    {
        DatabaseDescriptor.setNewFeaturePeerVersionCheck(check);
    }

    @Before
    public void disablePeerCheck()
    {
        DatabaseDescriptor.setNewFeaturePeerVersionCheck(Config.NewFeaturePeerVersionCheck.none);
    }

    @Test
    public void testReads()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, t text, m map<int, int>)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v, t, m) VALUES (1, 0, 'abc', {1 : 4})");

        assertInvalidMessage("LIKE restriction on column t",
                             "SELECT k FROM %s WHERE t LIKE 'a%%' ALLOW FILTERING");
        assertInvalidMessage("SAI optimizer options",
                             "SELECT k FROM %s WHERE v = 0 WITH optimizer_options = {'intersection_clause_limit': '3'}");
        assertInvalidMessage(RowFilter.MAP_ENTRY_RANGE_WITH_EQUALITY,
                             "SELECT k FROM %s WHERE v = 0 AND (m CONTAINS 3 OR m[1] > 3) ALLOW FILTERING");

        assertRows(execute("SELECT k FROM %s WHERE v = 0"), row(1));
    }

    @Test
    public void testBlobIndex()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob)");
        assertInvalidMessage("Cannot create a storage-attached index on the blob values of column b",
                             "CREATE INDEX ON %s(b) USING 'sai'");
    }
}
