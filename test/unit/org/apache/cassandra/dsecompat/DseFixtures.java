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

package org.apache.cassandra.dsecompat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableMap;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Access to the files real DataStax Enterprise 6.8.65 and 6.9.26 nodes wrote: node metadata files, sstables with SAI
 * components, a {@code system_schema} and {@code system_auth.role_permissions} data directory, and
 * {@code system.paxos} rows and sstables. The files live under {@code test/data/dse-compat}; the README there says
 * where each comes from.
 */
public final class DseFixtures
{
    public static final Path ROOT = Paths.get("test", "data", "dse-compat");

    /** The two DSE versions the fixtures were produced with. */
    public enum DseVersion
    {
        DSE_6_8_65("dse-6.8.65"),
        DSE_6_9_26("dse-6.9.26");

        /** Directory name under the fixture root. */
        public final String dir;

        DseVersion(String dir)
        {
            this.dir = dir;
        }
    }

    private DseFixtures()
    {
    }

    /** {@code nodes/local} of a node of the given version (a msgpack map). */
    public static Path nodesLocal(DseVersion version)
    {
        return existing(ROOT.resolve("nodes").resolve(version.dir).resolve("local"));
    }

    /** {@code nodes/peers} of a node of the given version with at least one peer (a msgpack array). */
    public static Path nodesPeers(DseVersion version)
    {
        return existing(ROOT.resolve("nodes").resolve(version.dir).resolve("peers"));
    }

    /**
     * {@code nodes/peers} as DSE 6.9.26 writes it on a single node: an empty msgpack map. The file is
     * version-independent: {@link #installNodesDirectory} uses it for either version.
     */
    public static Path nodesPeersEmpty()
    {
        return existing(ROOT.resolve("nodes").resolve(DseVersion.DSE_6_9_26.dir).resolve("peers-empty"));
    }

    /** {@code nodes/local} of DSE 6.9.26 after a {@code TRUNCATE}: carries one truncation record. */
    public static Path nodesLocalAfterTruncate()
    {
        return existing(ROOT.resolve("nodes").resolve(DseVersion.DSE_6_9_26.dir).resolve("local-after-truncate"));
    }

    /**
     * Copies the node files of a version into {@code <metadataDir>/nodes/} as a DSE node leaves them,
     * so that a reader can be pointed at {@code metadataDir}. With {@code emptyPeers} the peers file is
     * {@link #nodesPeersEmpty()}, the same version-independent empty map whatever the version.
     */
    public static Path installNodesDirectory(Path metadataDir, DseVersion version, boolean emptyPeers) throws IOException
    {
        Path nodes = Files.createDirectories(metadataDir.resolve("nodes"));
        Files.copy(nodesLocal(version), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        Files.copy(emptyPeers ? nodesPeersEmpty() : nodesPeers(version), nodes.resolve("peers"), StandardCopyOption.REPLACE_EXISTING);
        return nodes;
    }

    /**
     * Directory holding one complete trie ({@code bb}) sstable of the collection table {@code test_ks.t} with an SAI
     * index on {@code v}, written by the given version (README, {@code sstables/}).
     */
    public static Path sstableDirectory(DseVersion version)
    {
        return existing(ROOT.resolve("sstables").resolve(version.dir + "-t"));
    }

    /** Every component file of {@link #sstableDirectory(DseVersion)}. */
    public static List<Path> sstableComponents(DseVersion version) throws IOException
    {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> s = Files.list(sstableDirectory(version)))
        {
            s.filter(p -> p.getFileName().toString().startsWith("bb-1-bti-")).sorted().forEach(files::add);
        }
        assertTrue("expected the 8 sstable components and the SAI ones under " + sstableDirectory(version) + ", found " + files,
                   files.size() > 8);
        return files;
    }

    /**
     * A data directory of a DSE 6.8.65 node holding only its {@code system_auth/role_permissions} sstables, copied from
     * the second node of the three-node test cluster {@code dse-lab} on 2026-10-02, while nodes 1 and 2 ran DSE and
     * node 3 already ran this software: the grants DSE and the test setup made.
     */
    public static Path schemaDataDirectory()
    {
        return existing(ROOT.resolve("schema").resolve(DseVersion.DSE_6_8_65.dir).resolve("sstables"));
    }

    /**
     * The single DSE nodes, of cluster {@code dse_fixture}, DC {@code dc1}, rack {@code rack1} and one token, whose
     * files {@link #nodeDirectory} holds, with the schema version each gossiped and kept in {@code nodes/local}, or
     * {@code system.local} on DSE 5.1, when it was drained.
     */
    public enum DseNode
    {
        DSE_6_8_66("dse-6.8.66", "3f0179e5-7392-3511-b750-42d27289ad9a", "-6861081860080457808"),
        DSE_6_9_26("dse-6.9.26", "3da32da5-2169-3944-a3b5-3d6fe59047a7", "7474621833036052821"),
        DSE_5_1_51("dse-5.1.51", "c316bafa-02ec-375c-ad58-849458c03c6c", "-9000000000000000000"),
        // of cluster Test Cluster, which ran Analytics and Graph: see the README
        DSE_5_1_51_FEATURES("dse-5.1.51-features", "734fb5a2-7e7a-393c-95e6-ba9d328b9989", "0");

        public final String dir;
        public final UUID schemaVersion;
        public final String token;

        DseNode(String dir, String schemaVersion, String token)
        {
            this.dir = dir;
            this.schemaVersion = UUID.fromString(schemaVersion);
            this.token = token;
        }
    }

    /**
     * What a single DSE node left after a drain: the data directories of its {@code system_schema},
     * {@code system_auth} and of the test keyspace {@code ks}, and {@code nodes/local} of its metadata directory. The
     * schema has no view and no DSE Graph keyspace. DSE 5.1.51's also has the keyspaces {@code ks_nts} and {@code v},
     * with legacy views, and the {@code system} tables {@code local}, {@code peers}, {@code built_views},
     * {@code views_builds_in_progress} and {@code IndexInfo}, and no {@code nodes} directory.
     */
    public static Path nodeDirectory(DseNode node)
    {
        return existing(ROOT.resolve("node").resolve(node.dir));
    }

    /** The data directory of a keyspace in {@link #nodeDirectory}. */
    public static Path nodeKeyspaceDirectory(DseNode node, String keyspace)
    {
        return existing(nodeDirectory(node).resolve(keyspace));
    }

    /**
     * Single DSE nodes with materialized views in keyspace {@code v}, of cluster {@code dse_fixture}, DC {@code dc1},
     * rack {@code rack1} and one token, whose files {@link #viewsNodeDirectory} holds, with the schema version each
     * gossiped when it was drained: those of directory {@code views}, and those of {@code views-filtered}, whose legacy
     * views filter on columns outside their primary key.
     */
    public enum DseViewsNode
    {
        DSE_6_8_66("views", "dse-6.8.66", "b2461fb3-d724-3d98-a7c8-15c87e4d7687", "1340326297122284446"),
        DSE_6_9_26("views", "dse-6.9.26", "72d6cd33-3d0a-3de8-987c-bd8abaf8ec84", "1054942250772450058"),
        FILTERED_DSE_6_8_66("views-filtered", "dse-6.8.66", "c391bbdd-978a-3356-a3c4-e69d672d0f73", "1198511599491486965"),
        FILTERED_DSE_6_9_26("views-filtered", "dse-6.9.26", "c167a0ab-4341-3d86-abf2-e69c4f9fde12", "1521647563984483274"),
        ANALYZED_DSE_6_8_66("views-analyzed", "dse-6.8.66", "54ca3d66-1c0f-305f-9cf3-8551af1ce0be", "-4029876375561503780"),
        ANALYZED_DSE_6_9_26("views-analyzed", "dse-6.9.26", "cd44ea66-5548-381f-b834-5377c4d80315", "-8081376001022851187");

        public final String fixture;
        public final String dir;
        public final UUID schemaVersion;
        public final String token;

        DseViewsNode(String fixture, String dir, String schemaVersion, String token)
        {
            this.fixture = fixture;
            this.dir = dir;
            this.schemaVersion = UUID.fromString(schemaVersion);
            this.token = token;
        }
    }

    /**
     * What a single DSE node with views left after a drain: the data directories of its {@code system_schema} and of
     * keyspace {@code v}, those of {@code system.built_views} and {@code system.view_builds_in_progress}, and
     * {@code nodes/local} of its metadata directory.
     */
    public static Path viewsNodeDirectory(DseViewsNode node)
    {
        return existing(ROOT.resolve(node.fixture).resolve(node.dir));
    }

    /**
     * The writes the DSE nodes with views made to {@code v.t1} and {@code v.lt}, as statements on {@code table}:
     * a {@code -- flush} line flushes keyspace {@code v}, a {@code -- sleep <seconds>} line waits.
     */
    public static List<String> viewsWrites(String table) throws IOException
    {
        return writes(ROOT.resolve("views").resolve("writes.cql"), "v.t1 ", table);
    }

    /**
     * The writes the DSE nodes with filtered legacy views made to {@code v.f}, as statements on {@code table}, as
     * {@link #viewsWrites} gives them.
     */
    public static List<String> filteredViewsWrites(String table) throws IOException
    {
        return writes(ROOT.resolve("views-filtered").resolve("writes.cql"), "v.f ", table);
    }

    private static List<String> writes(Path file, String base, String table) throws IOException
    {
        List<String> lines = new ArrayList<>();
        for (String line : Files.readAllLines(existing(file)))
        {
            if (line.equals("-- flush") || line.startsWith("-- sleep "))
                lines.add(line);
            else if (!line.isEmpty() && !line.startsWith("--"))
                lines.add(line.replace(base, "v." + table + ' '));
        }
        return lines;
    }

    /**
     * Gives {@code system_auth.role_permissions} the columns DSE's has, {@code restricted} and {@code grantables}, as
     * on a node that loaded DSE's schema.
     */
    public static void addDseRolePermissionsColumns()
    {
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        if (table.getColumn(ColumnIdentifier.getInterned("grantables", true)) != null)
            return;
        TableMetadata dse = table.unbuild()
                                 .addRegularColumn("restricted", SetType.getInstance(UTF8Type.instance, true))
                                 .addRegularColumn("grantables", SetType.getInstance(UTF8Type.instance, true))
                                 .build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(SchemaConstants.AUTH_KEYSPACE_NAME);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(dse)));
        });
    }

    /**
     * The releases of {@link #copyKilledNodeFiles} and the mode of each: node 1 of a two-node DSE cluster killed holding
     * writes it had not flushed and hints for node 2, which was down (README, {@code killed/}).
     */
    public static final Map<String, StorageCompatibilityMode> KILLED_NODE_RELEASES =
        ImmutableMap.of("dse-6.8.66", StorageCompatibilityMode.DSE_6_8, "dse-6.9.26", StorageCompatibilityMode.DSE_6_9,
                        "dse-5.1.51", StorageCompatibilityMode.DSE_5_1);

    /** Copies the {@code commitlog} or {@code hints} files node 1 of a release of {@link #KILLED_NODE_RELEASES} left. */
    public static void copyKilledNodeFiles(String release, String files, Path directory) throws IOException
    {
        try (Stream<Path> s = Files.list(existing(ROOT.resolve("killed").resolve(release).resolve(files))))
        {
            for (Path file : (Iterable<Path>) s::iterator)
                Files.copy(file, directory.resolve(file.getFileName()));
        }
    }

    /** The id of {@code clh.t} in the files of {@link #copyKilledNodeFiles}. */
    public static final UUID KILLED_NODE_TABLE_ID = UUID.fromString("5a1e0000-0000-4000-8000-000000000001");

    /**
     * Removes {@code system_auth.resource_role_permissons_index}, which DSE doesn't have, as on a node that loaded DSE's
     * schema and doesn't run in NONE yet.
     */
    public static void dropResourceRoleIndex()
    {
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(SchemaConstants.AUTH_KEYSPACE_NAME);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.without(AuthKeyspace.RESOURCE_ROLE_INDEX)));
        });
    }

    /** {@code system_auth.role_permissions}, in {@link #schemaDataDirectory()}. */
    public static final UUID ROLE_PERMISSIONS_TABLE_ID = UUID.fromString("3afbe79f-2194-31a7-add7-f5ab90d8ec9c");

    /** The id of {@code lab.lwt} ({@code id int PRIMARY KEY, v int}) on the DSE 6.8.65 test cluster of {@link #paxosRows()}. */
    public static final UUID PAXOS_LWT_TABLE_ID = UUID.fromString("a77c0571-b80b-11f1-acb3-9d12a1a4d70a");

    /** The id of {@code bbtest.t} (the collection table) on the DSE 6.8.65 test cluster of {@link #paxosRows()}. */
    public static final UUID PAXOS_COLLECTION_TABLE_ID = UUID.fromString("9f201230-b811-11f1-acb3-9d12a1a4d70a");

    /**
     * The TTL DSE wrote the rows of {@link #paxosRows()} and of {@link #dse6926PaxosSSTableDirectory()} with: the
     * gc_grace_seconds of their tables on the two test clusters.
     */
    public static final int PAXOS_DSE_TTL_SECONDS = 864000;

    /**
     * The id of {@code lab.lwt} ({@code id int PRIMARY KEY, v int}) on the DSE 6.9.26 test cluster of
     * {@link #dse6926PaxosSSTableDirectory()}, another cluster than the one of {@link #paxosRows()}: not
     * {@link #PAXOS_LWT_TABLE_ID}.
     */
    public static final UUID PAXOS_DSE_6_9_26_LWT_TABLE_ID = UUID.fromString("1fab9c81-bb0f-11f1-91d0-b3b5fc586fca");

    /** The messaging version DSE 6.9.26 stores in {@code proposal_version} and {@code most_recent_commit_version}. */
    public static final int PAXOS_DSE_6_9_26_VERSION = 1536;

    /**
     * The rows of the sstable of {@link #dse6926PaxosSSTableDirectory()}: 100 left by the test data set, 3 by later
     * lightweight transactions through the same node (ids 9001 to 9003).
     */
    public static final int PAXOS_DSE_6_9_26_ROWS = 103;

    /**
     * Directory holding the {@code system.paxos} sstable DSE 6.9.26 left on the first node of its test cluster (README,
     * {@code paxos/dse-6.9.26/}), as DSE wrote it: trie {@code bb}, generation 4, {@link #PAXOS_DSE_6_9_26_ROWS}
     * committed rows of {@link #PAXOS_DSE_6_9_26_LWT_TABLE_ID} tagged {@link #PAXOS_DSE_6_9_26_VERSION}, every cell with
     * the TTL {@link #PAXOS_DSE_TTL_SECONDS} from the second of its ballot (or the next).
     */
    public static Path dse6926PaxosSSTableDirectory()
    {
        return existing(ROOT.resolve("paxos").resolve(DseVersion.DSE_6_9_26.dir));
    }

    /** Every component file of {@link #dse6926PaxosSSTableDirectory()}. */
    public static List<Path> dse6926PaxosSSTableComponents() throws IOException
    {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> s = Files.list(dse6926PaxosSSTableDirectory()))
        {
            s.filter(p -> p.getFileName().toString().startsWith("bb-4-bti-")).sorted().forEach(files::add);
        }
        assertEquals("components under " + dse6926PaxosSSTableDirectory() + ": " + files, 8, files.size());
        return files;
    }

    /**
     * The CQL creating the two tables of {@link #paxosRows()} with their ids on the DSE 6.8.65 test cluster, keyspaces
     * {@code lab} and {@code bbtest} with {@code SimpleStrategy} and the given replication factor.
     */
    public static List<String> paxosSchema(int replicationFactor)
    {
        String replication = " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}';
        return Arrays.asList("CREATE KEYSPACE lab" + replication,
                             "CREATE TABLE lab.lwt (id int PRIMARY KEY, v int) WITH ID = " + PAXOS_LWT_TABLE_ID,
                             "CREATE KEYSPACE bbtest" + replication,
                             "CREATE TYPE bbtest.addr (street text, zip int)",
                             "CREATE TABLE bbtest.t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, " +
                             "n bigint, s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck)) WITH ID = " +
                             PAXOS_COLLECTION_TABLE_ID);
    }

    /** A CQL statement and its bound values. */
    public static final class Statement
    {
        public final String cql;
        public final Object[] values;

        private Statement(String cql, Object... values)
        {
            this.cql = cql;
            this.values = values;
        }
    }

    /** A row of DSE 6.8.65's {@code system.paxos}; a null field is a column DSE left null. */
    public static final class PaxosRow
    {
        public final ByteBuffer rowKey;
        public final UUID cfId;
        public final UUID inProgressBallot;
        public final UUID proposalBallot;
        public final ByteBuffer proposal;
        public final Integer proposalVersion;
        public final UUID mostRecentCommitAt;
        public final ByteBuffer mostRecentCommit;
        public final Integer mostRecentCommitVersion;

        private PaxosRow(String[] f)
        {
            rowKey = ByteBuffer.wrap(hex(f[0]));
            cfId = UUID.fromString(f[1]);
            inProgressBallot = uuidOrNull(f[2]);
            proposalBallot = uuidOrNull(f[3]);
            proposal = blobOrNull(f[4]);
            proposalVersion = "null".equals(f[5]) ? null : Integer.valueOf(f[5]);
            mostRecentCommitAt = uuidOrNull(f[6]);
            mostRecentCommit = blobOrNull(f[7]);
            mostRecentCommitVersion = "null".equals(f[8]) ? null : Integer.valueOf(f[8]);
        }

        private PaxosRow(PaxosRow row, UUID inProgressBallot, UUID proposalBallot, ByteBuffer proposal, UUID mostRecentCommitAt,
                         ByteBuffer mostRecentCommit)
        {
            rowKey = row.rowKey;
            cfId = row.cfId;
            this.inProgressBallot = inProgressBallot;
            this.proposalBallot = proposalBallot;
            this.proposal = proposal;
            proposalVersion = row.proposalVersion;
            this.mostRecentCommitAt = mostRecentCommitAt;
            this.mostRecentCommit = mostRecentCommit;
            mostRecentCommitVersion = row.mostRecentCommitVersion;
        }

        private static UUID uuidOrNull(String s)
        {
            return "null".equals(s) ? null : UUID.fromString(s);
        }

        private static ByteBuffer blobOrNull(String s)
        {
            return "null".equals(s) ? null : ByteBuffer.wrap(hex(s));
        }

        /**
         * This row with its updates as DSE 6.0 serializes them (WRITES version OSS_30): without the maximum timestamp
         * that follows the table id from DSE 6.8 on.
         */
        public PaxosRow withoutMaxTimestamp()
        {
            return new PaxosRow(this, inProgressBallot, proposalBallot, withoutMaxTimestamp(proposal), mostRecentCommitAt,
                                withoutMaxTimestamp(mostRecentCommit));
        }

        private static ByteBuffer withoutMaxTimestamp(ByteBuffer update)
        {
            if (update == null)
                return null;
            byte[] bytes = new byte[update.remaining()];
            update.duplicate().get(bytes);
            assertTrue("an update of " + bytes.length + " bytes, shorter than its table id and maximum timestamp", bytes.length >= 24);
            byte[] stripped = new byte[bytes.length - 8];
            System.arraycopy(bytes, 0, stripped, 0, 16);
            System.arraycopy(bytes, 24, stripped, 16, bytes.length - 24);
            return ByteBuffer.wrap(stripped);
        }

        /**
         * This row with its ballots moved by {@code micros}, keeping their flag and their unique part: the update bytes do
         * not depend on the ballots, and a test that runs the Paxos of this software over the row needs ballots within the
         * gc_grace_seconds of the table, since older state is purged.
         */
        public PaxosRow withBallotsShiftedBy(long micros)
        {
            return new PaxosRow(this, shift(inProgressBallot, micros), shift(proposalBallot, micros), proposal,
                                shift(mostRecentCommitAt, micros), mostRecentCommit);
        }

        private static UUID shift(UUID ballot, long micros)
        {
            if (ballot == null)
                return null;
            Ballot b = Ballot.fromUuid(ballot);
            return Ballot.atUnixMicrosWithLsb(b.unixMicros() + micros, b.lsb(), b.flag()).asUUID();
        }

        /** The partition key of the row in the user table, an {@code int} in both tables. */
        public int key()
        {
            return rowKey.getInt(rowKey.position());
        }

        /**
         * The statements writing this row to {@code system.paxos} as DSE wrote it, its versions replaced by
         * {@code storedVersion}: each column with the timestamp of its ballot and the TTL {@link #PAXOS_DSE_TTL_SECONDS}.
         * DSE nulls the proposal at commit but leaves its version, written with the commit.
         */
        public List<Statement> saveStatements(int storedVersion)
        {
            String update = "UPDATE system.paxos USING TIMESTAMP ? AND TTL ? SET ";
            String where = " WHERE row_key = ? AND cf_id = ?";
            long commitMicros = Ballot.fromUuid(mostRecentCommitAt).unixMicros();
            List<Statement> statements = new ArrayList<>();
            statements.add(new Statement(update + "most_recent_commit_at = ?, most_recent_commit = ?, most_recent_commit_version = ?" + where,
                                         commitMicros, PAXOS_DSE_TTL_SECONDS, mostRecentCommitAt, mostRecentCommit, storedVersion, rowKey, cfId));
            if (inProgressBallot != null)
                statements.add(new Statement(update + "in_progress_ballot = ?" + where,
                                             Ballot.fromUuid(inProgressBallot).unixMicros(), PAXOS_DSE_TTL_SECONDS, inProgressBallot, rowKey, cfId));
            if (proposalBallot != null)
                statements.add(new Statement(update + "proposal_ballot = ?, proposal = ?, proposal_version = ?" + where,
                                             Ballot.fromUuid(proposalBallot).unixMicros(), PAXOS_DSE_TTL_SECONDS, proposalBallot, proposal,
                                             storedVersion, rowKey, cfId));
            else if (proposalVersion != null)
                statements.add(new Statement(update + "proposal_version = ?" + where,
                                             commitMicros, PAXOS_DSE_TTL_SECONDS, storedVersion, rowKey, cfId));
            return statements;
        }

        /**
         * The statement writing this row's committed update to {@code system.paxos} as a proposal DSE accepted but did not
         * commit, at its commit ballot, with no commit: DSE nulls the proposal at commit, so the fixture has none.
         */
        public Statement saveCommitAsAcceptedProposal(int storedVersion)
        {
            return new Statement("UPDATE system.paxos USING TIMESTAMP ? AND TTL ? SET in_progress_ballot = ?, proposal_ballot = ?, " +
                                 "proposal = ?, proposal_version = ? WHERE row_key = ? AND cf_id = ?",
                                 Ballot.fromUuid(mostRecentCommitAt).unixMicros(), PAXOS_DSE_TTL_SECONDS, mostRecentCommitAt,
                                 mostRecentCommitAt, mostRecentCommit, storedVersion, rowKey, cfId);
        }
    }

    /**
     * Rows tagged with DSE 6.8.65's messaging version 1024 in {@code system.paxos} of the first node of the DSE 6.8.65
     * test cluster after its upgrade to this software, as {@code cqlsh} printed them (README, {@code paxos/}): one of
     * {@code lab.lwt} and two of {@code bbtest.t}.
     */
    public static List<PaxosRow> paxosRows() throws IOException
    {
        Path file = existing(ROOT.resolve("paxos").resolve(DseVersion.DSE_6_8_65.dir).resolve("system-paxos.tsv"));
        List<String> lines = Files.readAllLines(file);
        assertFalse("empty " + file, lines.isEmpty());
        assertEquals("row_key\tcf_id\tin_progress_ballot\tproposal_ballot\tproposal\tproposal_version\t" +
                     "most_recent_commit_at\tmost_recent_commit\tmost_recent_commit_version", lines.get(0));
        List<PaxosRow> rows = new ArrayList<>();
        for (String line : lines.subList(1, lines.size()))
        {
            String[] f = line.split("\t");
            assertEquals("expected 9 columns in " + line, 9, f.length);
            rows.add(new PaxosRow(f));
        }
        return rows;
    }

    private static Path existing(Path path)
    {
        assertTrue("missing fixture " + path.toAbsolutePath(), Files.exists(path));
        return path;
    }

    private static byte[] hex(String s)
    {
        assertTrue("not an even number of hex digits: " + s, s.matches("([0-9a-fA-F]{2})+"));
        return Hex.hexToBytes(s);
    }
}
