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

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.gms.FakePeer;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node of an older release doesn't have the class of the index, and closes the connection when it gets one of the
 * messages of a search.
 */
public class JsonIndexPeersTest extends JsonCQLTester
{
    /** Of Apache Cassandra, DS Converged Cassandra 4.0, earlier and later DataStax releases and DSE 6.8. */
    private static final int[] WITHOUT_JSON_INDEX = { MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_20,
                                                      MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30, MessagingService.VERSION_DSE_68 };
    private static final String[] SEARCHES = { "{\"query\":{\"bool\":{\"filter\":{\"match\":{\"title\":\"red\"}}}}}", "{\"sort\": {\"price\": 1}}", "{\"query\":{\"match\":{\"title\":\"red\"}}}" };

    private String create()
    {
        return "CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}";
    }

    private void assertCreationRefused(FakePeer peer)
    {
        assertThatThrownBy(() -> executeNet(create())).isInstanceOf(InvalidQueryException.class).hasMessageContaining("Cannot create a JSON index").hasMessageContaining(peer.toString());
        assertThat(currentTableMetadata().indexes.isEmpty()).isTrue();
    }

    @Test
    public void testCreation() throws Exception
    {
        // the start of the gossiper and the first connection take so long that a peer that says nothing is removed
        sessionNet();
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        for (boolean isAlive : new boolean[]{ true, false })
        {
            try (FakePeer peer = new FakePeer("127.0.0.2").alive(isAlive))
            {
                // one that is down gets the schema when it comes back
                assertCreationRefused(peer);
            }
            for (int version : WITHOUT_JSON_INDEX)
            {
                try (FakePeer peer = new FakePeer("127.0.0.2").messagingVersion(version).alive(isAlive))
                {
                    assertCreationRefused(peer);
                }
            }
        }
        try (FakePeer peer = new FakePeer("127.0.0.2").messagingVersion(MessagingService.VERSION_DS_24).alive(false))
        {
            createIndex(create());
        }
    }

    /**
     * The older release of a node that goes back doesn't have the class either, whatever the peers are.
     */
    @Test
    public void testCreationByCompatibilityMode() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        Config.NewFeaturePeerVersionCheck check = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
        try
        {
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(Config.NewFeaturePeerVersionCheck.none);
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                if (mode == StorageCompatibilityMode.UPGRADING || mode == StorageCompatibilityMode.NONE)
                {
                    String real = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
                    if (mode == StorageCompatibilityMode.UPGRADING)
                    {
                        execute("INSERT INTO %s (id, doc) VALUES ('k', '{\"price\": 1, \"title\": \"red\"}')");
                        flush();
                        for (String search : SEARCHES)
                            assertThat(executeNet("SELECT id FROM %s WHERE expr(" + real + ", '" + search + "') LIMIT 10").all()).hasSize(1);
                    }
                    dropIndex("DROP INDEX %s." + real);
                    continue;
                }
                assertThatThrownBy(() -> AbstractJsonIndex.validateSupportedByAllNodes(currentTableMetadata()))
                    .hasMessage("Cannot create a JSON index while storage_compatibility_mode is " + mode + "; set storage_compatibility_mode to UPGRADING or NONE");
            }
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            assertThatThrownBy(() -> executeNet(create())).isInstanceOf(InvalidQueryException.class).hasMessageContaining("storage_compatibility_mode is HCD_1");
            assertThat(currentTableMetadata().indexes.isEmpty()).isTrue();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(check);
        }
    }

    /**
     * An index that is there already is opened with its table and serves searches.
     */
    @Test
    public void testExistingIndexByCompatibilityMode() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        String index = createIndex(create());
        execute("INSERT INTO %s (id, doc) VALUES ('k', '{\"price\": 1, \"title\": \"red\"}')");
        flush();
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        try
        {
            TableMetadataRef metadata = Schema.instance.getTableMetadataRef(KEYSPACE, currentTable());
            ColumnFamilyStore loaded = ColumnFamilyStore.createColumnFamilyStore(Keyspace.open(KEYSPACE), currentTable(), metadata, new Directories(metadata.get()), true, false, true);
            try
            {
                loaded.awaitInitialIndexBuilds(60, TimeUnit.SECONDS);
                assertThat(loaded.indexManager.isIndexQueryable(loaded.indexManager.getIndexByName(index))).isTrue();
            }
            finally
            {
                loaded.unloadCf();
            }
            for (String search : SEARCHES)
                assertThat(executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + search + "') LIMIT 10").all()).hasSize(1);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    @Test
    public void testSearches() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        String index = createIndex(create());
        execute("INSERT INTO %s (id, doc) VALUES ('k', '{\"price\": 1, \"title\": \"red\"}')");
        for (String search : SEARCHES)
        {
            String query = "SELECT id FROM %s WHERE expr(" + index + ", '" + search + "') LIMIT 10";
            assertThat(executeNet(query).all()).hasSize(1);
            ReadCommand command = parseReadCommand(query);
            try (FakePeer peer = new FakePeer("127.0.0.2"))
            {
                for (int version : WITHOUT_JSON_INDEX)
                {
                    peer.messagingVersion(version);
                    assertThatThrownBy(() -> executeNet(query)).as(search).isInstanceOf(InvalidQueryException.class)
                                                               .hasMessageContaining("Cannot search a JSON index").hasMessageContaining(peer.toString());
                    // for a node whose version isn't known until then; none is on a later one than this node
                    if (version < MessagingService.current_version)
                        assertThatThrownBy(() -> serialize(command, version)).as(search).isInstanceOf(IncompatibleMessagingVersionException.class);
                    // other queries aren't affected
                    RowFilter.none().validateForPeers(KEYSPACE, ConsistencyLevel.QUORUM, false);
                }
                peer.messagingVersion(MessagingService.VERSION_DS_24);
                command.rowFilter().validateForPeers(KEYSPACE, ConsistencyLevel.QUORUM, false);
                serialize(command, MessagingService.VERSION_DS_24);
            }
        }
    }

    /**
     * The peers are asked again after each change of a node, which other queries don't have to pay for.
     */
    @Test
    public void testOnlySearchesAskThePeers() throws Throwable
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        String index = createIndex(create());
        Injections.Counter asked = Injections.newCounter("asked_for_json_indexes")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(DataStaxFeatureSupport.class).onMethod("nodesWithoutJsonIndexForRead"))
                                             .build();
        Injections.inject(asked);
        try
        {
            for (String condition : new String[]{ "note = 'x'", "note = 'x' OR doc = 'y'", "id IN ('a', 'b') AND note = 'x'" })
                executeNet("SELECT id FROM %s WHERE " + condition + " ALLOW FILTERING");
            assertThat(asked.get()).isZero();
            for (String search : SEARCHES)
            {
                asked.reset();
                executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + search + "') LIMIT 10");
                assertThat(asked.get()).as(search).isPositive();
            }
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    private static void serialize(ReadCommand command, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, version);
        }
    }

    @Test
    public void testWithoutTheCheck() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        Config.NewFeaturePeerVersionCheck check = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
        DatabaseDescriptor.setNewFeaturePeerVersionCheck(Config.NewFeaturePeerVersionCheck.none);
        try (FakePeer peer = new FakePeer("127.0.0.2").messagingVersion(MessagingService.VERSION_DS_22))
        {
            createIndex(create());
        }
        finally
        {
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(check);
        }
    }
}
