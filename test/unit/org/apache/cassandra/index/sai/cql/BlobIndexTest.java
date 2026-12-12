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

import java.nio.ByteBuffer;
import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.AlterSchema;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.utils.CassandraVersion;

import static org.apache.cassandra.utils.ByteBufferUtil.EMPTY_BYTE_BUFFER;
import static org.apache.cassandra.utils.ByteBufferUtil.hexToBytes;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;

/**
 * Tests SAI indexes on blob values, beyond the generic type tests of
 * {@link org.apache.cassandra.index.sai.cql.types.BlobTest} and the collection ones.
 */
public class BlobIndexTest extends SAITester
{
    private static final ByteBuffer B00 = hexToBytes("00");
    private static final ByteBuffer B0001 = hexToBytes("0001");
    private static final ByteBuffer B01 = hexToBytes("01");
    private static final ByteBuffer BFF = hexToBytes("ff");
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.2");

    @Test
    public void testOperators() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob)");
        createIndex("CREATE INDEX ON %s(b) USING 'sai'");

        execute("INSERT INTO %s (k, b) VALUES (0, ?)", B00);
        execute("INSERT INTO %s (k, b) VALUES (1, ?)", B0001);
        execute("INSERT INTO %s (k, b) VALUES (2, ?)", B01);
        execute("INSERT INTO %s (k, b) VALUES (3, ?)", BFF);
        execute("INSERT INTO %s (k, b) VALUES (4, ?)", EMPTY_BYTE_BUFFER);
        execute("INSERT INTO %s (k) VALUES (5)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE b = 0x00"), row(0));
            assertRows(execute("SELECT k FROM %s WHERE b = ?", BFF), row(3));
            assertRows(execute("SELECT k FROM %s WHERE b = 0x02"));
            // empty blobs are indexed, as empty strings are
            assertRows(execute("SELECT k FROM %s WHERE b = 0x"), row(4));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE b IN (0x00, 0x01, 0x02)"), row(0), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE b = 0x00 OR b = 0xff"), row(0), row(3));

            // the index serves only equality: other operators are filtered, comparing unsigned bytes
            assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, "b"),
                                 "SELECT k FROM %s WHERE b > 0x00");
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE b > 0x00 ALLOW FILTERING"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE b >= 0x01 AND b < 0xff ALLOW FILTERING"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE b != 0x00 ALLOW FILTERING"), row(1), row(2), row(3), row(4));

            // LIKE isn't supported on blobs, with or without filtering
            assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_LIKE_MESSAGE, "b"),
                                 "SELECT k FROM %s WHERE b LIKE ? ALLOW FILTERING", B00);

            // ORDER BY sorts unsigned bytes
            assertRows(execute("SELECT k FROM %s ORDER BY b ASC LIMIT 10"), row(4), row(0), row(1), row(2), row(3));
            assertRows(execute("SELECT k FROM %s ORDER BY b DESC LIMIT 10"), row(3), row(2), row(1), row(0), row(4));
        });
    }

    @Test
    public void testPrimaryKeyAndStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 blob, c1 blob, c2 blob, s blob static, v int, " +
                    "PRIMARY KEY ((k1, k2), c1, c2)) WITH CLUSTERING ORDER BY (c1 ASC, c2 DESC)");
        createIndex("CREATE INDEX ON %s(k2) USING 'sai'");
        createIndex("CREATE INDEX ON %s(c1) USING 'sai'");
        createIndex("CREATE INDEX ON %s(c2) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");

        execute("INSERT INTO %s (k1, k2, c1, c2, s, v) VALUES (0, 0x00, 0x00, 0x01, 0x0a, 0)");
        execute("INSERT INTO %s (k1, k2, c1, c2, s, v) VALUES (0, 0x00, 0x01, 0x00, 0x0a, 1)");
        execute("INSERT INTO %s (k1, k2, c1, c2, s, v) VALUES (1, 0xff, 0x00, 0x00, 0x0b, 2)");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE k2 = 0x00"), row(0), row(1));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE c1 = 0x00"), row(0), row(2));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE c2 = 0x00"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE s = 0x0b"), row(2));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE c1 = 0x00 AND c2 = 0x01"), row(0));
        });
    }

    @Test
    public void testCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, l list<blob>, s set<blob>, m map<blob, blob>, f frozen<list<blob>>)");
        createIndex("CREATE INDEX ON %s(l) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        createIndex("CREATE INDEX ON %s(KEYS(m)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(VALUES(m)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ENTRIES(m)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(FULL(f)) USING 'sai'");

        execute("INSERT INTO %s (k, l, s, m, f) VALUES (0, [0x00, 0x01], {0x00}, {0x00: 0x01}, [0x00])");
        execute("INSERT INTO %s (k, l, s, m, f) VALUES (1, [0x02], {0x01, 0xff}, {0x01: 0x00}, [0x00, 0x01])");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE l CONTAINS 0x01"), row(0));
            assertRows(execute("SELECT k FROM %s WHERE s CONTAINS 0xff"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE m CONTAINS KEY 0x01"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE m CONTAINS 0x01"), row(0));
            assertRows(execute("SELECT k FROM %s WHERE m[0x00] = 0x01"), row(0));
            assertRows(execute("SELECT k FROM %s WHERE f = [0x00, 0x01]"), row(1));
        });
    }

    @Test
    public void testAnalyzerOptionsRejected()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob, l list<blob>, mk map<blob, text>, mv map<text, blob>)");
        for (String target : new String[]{ "b", "l", "ENTRIES(mk)", "ENTRIES(mv)" })
        {
            for (String option : new String[]{ "'case_sensitive': 'false'", "'normalize': 'true'", "'ascii': 'true'",
                                               "'index_analyzer': 'standard'", "'query_analyzer': 'standard'" })
            {
                assertThatThrownBy(() -> createIndex("CREATE INDEX ON %s(" + target + ") USING 'sai' WITH OPTIONS = {" + option + '}'))
                        .isInstanceOf(InvalidRequestException.class)
                        .hasMessage("CQL type blob cannot be analyzed.");
            }
        }
    }

    /**
     * Indexes on blob values are only created once all the nodes support them: the nodes on Apache Cassandra or
     * DataStax 6.0, as their metadata versions say, and the others whose messaging versions say so, whatever their
     * release versions.
     */
    @Test
    public void testCreationRequiresSupportingNodes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob, l list<blob>, m map<int, blob>, " +
                    "f frozen<list<blob>>, t text)");

        try
        {
            // a node not on 6.0 whose messaging version isn't known isn't trusted, even if it's down
            setPeerVersion(new NodeVersion(new CassandraVersion("5.0.10.0"), Version.OLD));
            assertCreationRejected("b", "b");

            // Apache Cassandra, DS Converged Cassandra 4.0, DSE 6.8 and earlier DataStax 5.0 messaging versions
            for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50,
                                          MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_20,
                                          MessagingService.VERSION_DSE_68 })
            {
                MessagingService.instance().versions.set(PEER, version);
                assertCreationRejected("b", "b");
                assertCreationRejected("l", "l");
                assertCreationRejected("VALUES(m)", "m");
                assertCreationRejected("ENTRIES(m)", "m");
            }

            // indexes that don't index blob values aren't affected: frozen collections were already supported
            createIndex("CREATE INDEX ON %s(KEYS(m)) USING 'sai'");
            createIndex("CREATE INDEX ON %s(FULL(f)) USING 'sai'");
            createIndex("CREATE INDEX ON %s(t) USING 'sai'");

            // a node on 6.0 supports them whatever its messaging version
            setPeerVersion(NodeVersion.CURRENT);
            MessagingService.instance().versions.reset(PEER);
            createIndex("CREATE INDEX blob_idx ON %s(b) USING 'sai'");
            dropIndex("DROP INDEX %s.blob_idx");

            MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_21);
            setPeerVersion(new NodeVersion(new CassandraVersion("5.0.7.0"), Version.OLD));
            createIndex("CREATE INDEX ON %s(b) USING 'sai'");
            createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
            createIndex("CREATE INDEX ON %s(ENTRIES(m)) USING 'sai'");
        }
        finally
        {
            removePeer();
        }
    }

    /**
     * A committed index on blob values is applied whatever this node knows of the other nodes, e.g. when it replays
     * an entry committed while every node supported it, or by an Apache Cassandra node, which doesn't check them.
     */
    @Test
    public void testCommittedCreationAppliedWithUnsupportingNodes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob)");
        execute("INSERT INTO %s (k, b) VALUES (0, 0x00)");

        try
        {
            setPeerVersion(new NodeVersion(new CassandraVersion("5.0.9.0"), Version.OLD));
            assertCreationRejected("b", "b");

            String cql = formatQuery("CREATE CUSTOM INDEX blob_idx ON %s (b) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'");
            SchemaTransformation transformation = (SchemaTransformation) QueryProcessor.getStatement(cql, ClientState.forInternalCalls(KEYSPACE));
            assertTrue(new AlterSchema(transformation).execute(ClusterMetadata.current()).isSuccess());

            ClusterMetadataService.instance().commit(new AlterSchema(transformation));
            waitForIndexQueryable("blob_idx");
            assertRows(execute("SELECT k FROM %s WHERE b = 0x00"), row(0));
        }
        finally
        {
            removePeer();
        }
    }

    /**
     * new_feature_peer_version_check applies to the creation of blob indexes too: none skips the check, e.g. for a
     * deployment whose nodes never learn their peers' versions.
     */
    @Test
    public void testCreationWithNewFeaturePeerVersionCheck() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob)");

        Config.NewFeaturePeerVersionCheck check = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
        try
        {
            // a node not on 6.0 that messaging doesn't know
            setPeerVersion(new NodeVersion(new CassandraVersion("5.0.10.0"), Version.OLD));
            assertCheckRejects("messaging");
            assertCreationAccepted("none");

            // a DataStax 5.0 node before 5.0.10, and an Apache Cassandra 5.0 node
            for (int version : new int[]{ MessagingService.VERSION_DS_20, MessagingService.VERSION_50 })
            {
                MessagingService.instance().versions.set(PEER, version);
                assertCheckRejects("messaging");
                assertCreationAccepted("none");
            }
        }
        finally
        {
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(check);
            removePeer();
        }
    }

    private void assertCheckRejects(String check)
    {
        StorageService.instance.setNewFeaturePeerVersionCheck(check);
        assertCreationRejected("b", "b");
    }

    private void assertCreationAccepted(String check)
    {
        StorageService.instance.setNewFeaturePeerVersionCheck(check);
        createIndex("CREATE INDEX blob_idx ON %s(b) USING 'sai'");
        dropIndex("DROP INDEX %s.blob_idx");
    }

    private void assertCreationRejected(String target, String column)
    {
        assertThatThrownBy(() -> execute("CREATE INDEX ON %s(" + target + ") USING 'sai'"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(StorageAttachedIndex.BLOB_INDEX_UNSUPPORTED_BY_NODES_MESSAGE,
                                          column, Collections.singleton(PEER)));
    }

    /**
     * Registers {@link #PEER} in the cluster metadata with the given version, or changes its version.
     */
    private static void setPeerVersion(NodeVersion version)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId peer = metadata.directory.peerId(PEER);
        Directory directory = peer == null
                              ? metadata.directory.with(new NodeAddresses(PEER), new Location("dc1", "rack1"), version)
                              : metadata.directory.withNodeVersion(peer, version);
        ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
    }

    private static void removePeer()
    {
        MessagingService.instance().versions.reset(PEER);
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId peer = metadata.directory.peerId(PEER);
        if (peer != null)
        {
            Directory directory = metadata.directory.without(metadata.nextEpoch(), peer);
            ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
        }
    }

    /**
     * An index on a DESC blob clustering column returns the same rows as filtering.
     */
    @Test
    public void testDescClusteringColumn() throws Throwable
    {
        String indexed = createTable("CREATE TABLE %s (k int, c blob, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        createIndex("CREATE INDEX ON %s(c) USING 'sai'");
        String unindexed = createTable("CREATE TABLE %s (k int, c blob, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");

        for (String table : new String[]{ indexed, unindexed })
        {
            for (int k = 0; k < 2; k++)
            {
                for (String c : new String[]{ "0x", "0x00", "0x0001", "0x80", "0xff", "0xff00" })
                    execute(String.format("INSERT INTO %s.%s (k, c) VALUES (%d, %s)", KEYSPACE, table, k, c));
            }
        }

        for (int pass = 0; pass < 2; pass++)
        {
            for (String where : new String[]{ "c = 0x", "c = 0x00", "c IN (0x, 0xff)", "k = 0 AND c = 0x" })
            {
                assertRowsIgnoringOrder(execute(String.format("SELECT k, c FROM %s.%s WHERE %s", KEYSPACE, indexed, where)),
                                        rows(unindexed, where));
            }

            // != and ranges aren't served by the index: they're filtered, with the same rows as without the index
            assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, "c"),
                                 String.format("SELECT k, c FROM %s.%s WHERE c != 0x00", KEYSPACE, indexed));
            for (String where : new String[]{ "c != 0x00", "c != 0x", "c > 0x00", "c < 0x01" })
            {
                assertRowsIgnoringOrder(execute(String.format("SELECT k, c FROM %s.%s WHERE %s ALLOW FILTERING", KEYSPACE, indexed, where)),
                                        rows(unindexed, where));
            }

            flush(KEYSPACE, indexed, unindexed);
        }
    }

    private Object[][] rows(String table, String where)
    {
        return getRows(execute(String.format("SELECT k, c FROM %s.%s WHERE %s ALLOW FILTERING", KEYSPACE, table, where)));
    }
}
