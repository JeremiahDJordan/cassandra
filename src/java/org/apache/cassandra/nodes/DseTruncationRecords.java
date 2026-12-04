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

package org.apache.cassandra.nodes;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.UUID;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.SyncUtil;
import org.msgpack.jackson.dataformat.MessagePackFactory;

/**
 * Copies this node's truncation records into the {@code truncated_at} map of DSE's {@code nodes/local} file in
 * {@link StorageCompatibilityMode#DSE_6_8} and {@link StorageCompatibilityMode#DSE_6_9}. DSE reads its truncation
 * records only from that file, which {@link CC4UpgradeNodesPersistence} keeps in these modes, and skips the commit log
 * writes, hints, stored batches and Paxos commits from before them; so after a node goes back to DSE, those from before
 * a truncation made on this release don't bring the truncated data back.
 * <p>
 * DSE's entry of a table is {@code [truncatedAt, segment id, position]} under the table id as a string. DSE replays the
 * commit log segments of these modes after going back, and skips the writes to the table up to that position. An entry
 * is replaced only by a later truncation, and records this node removes (of a dropped table, or by a point-in-time
 * restore) stay in the file. Every other key keeps the value and encoding DSE wrote, the gossip generation included, so
 * the file isn't imported again. The file is written to {@code local.txn}, forced to disk and renamed over {@code local}.
 */
public final class DseTruncationRecords
{
    private static final Logger logger = LoggerFactory.getLogger(DseTruncationRecords.class);

    private static final String TRUNCATED_AT = "truncated_at";

    private DseTruncationRecords()
    {
    }

    /**
     * In {@link StorageCompatibilityMode#DSE_6_8} and {@link StorageCompatibilityMode#DSE_6_9}, adds the truncation
     * records of this node that DSE's {@code nodes/local} file lacks or has from an earlier truncation; nothing if the
     * node has no such file.
     */
    public static void mirror()
    {
        if (!StorageCompatibilityMode.current().isDse())
            return;

        Path nodesDirectory = CC4NodesFileReader.getCC4NodesDirectory();
        if (nodesDirectory != null)
            mirror(nodesDirectory, Nodes.local().get().getTruncationRecords());
    }

    /**
     * @return whether {@code nodesDirectory}'s {@code local} file was written
     */
    @VisibleForTesting
    static synchronized boolean mirror(Path nodesDirectory, Map<UUID, TruncationRecord> records)
    {
        Path local = nodesDirectory.resolve("local");
        Path temp = nodesDirectory.resolve("local.txn");
        CC4NodesFileReader.maybeRecoverTransaction(local, nodesDirectory.resolve("local.old"), temp);
        if (Files.notExists(local))
            return false;

        ObjectMapper mapper = mapper();
        JsonNode tree;
        try (InputStream in = Files.newInputStream(local))
        {
            tree = mapper.readTree(in);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, local);
        }

        if (!merge(tree, records, local))
            return false;

        try
        {
            ByteBuffer bytes = ByteBuffer.wrap(mapper.writeValueAsBytes(tree));
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.CREATE, StandardOpenOption.WRITE))
            {
                while (bytes.hasRemaining())
                    channel.write(bytes);
                SyncUtil.force(channel, true);
            }
            Files.move(temp, local, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            SyncUtil.trySyncDir(new File(nodesDirectory));
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, local);
        }
        logger.info("Wrote the truncation records into {}", local);
        return true;
    }

    /**
     * Puts each of {@code records} into the {@code truncated_at} map of {@code tree} unless the map has the table at a
     * later time, or at the same time and the same or a later position.
     *
     * @return whether {@code tree} changed
     */
    private static boolean merge(JsonNode tree, Map<UUID, TruncationRecord> records, Path local)
    {
        JsonNode truncatedAt = tree instanceof ObjectNode ? tree.get(TRUNCATED_AT) : null;
        if (!(tree instanceof ObjectNode) || (truncatedAt != null && !truncatedAt.isObject()))
            throw new IllegalStateException("Unexpected layout of " + local + ": a map with a map " + TRUNCATED_AT + " was expected");
        if (records.isEmpty())
            return false;
        if (truncatedAt == null)
            truncatedAt = ((ObjectNode) tree).putObject(TRUNCATED_AT);

        boolean changed = false;
        for (Map.Entry<UUID, TruncationRecord> entry : records.entrySet())
        {
            String table = entry.getKey().toString();
            TruncationRecord record = entry.getValue();
            JsonNode current = truncatedAt.get(table);
            if (current != null && compare(current, record) >= 0)
                continue;

            ArrayNode value = ((ObjectNode) truncatedAt).putArray(table);
            value.add(record.truncatedAt).add(record.position.segmentId).add(record.position.position);
            changed = true;
        }
        return changed;
    }

    private static int compare(JsonNode entry, TruncationRecord record)
    {
        int byTime = Long.compare(entry.path(0).asLong(), record.truncatedAt);
        if (byTime != 0)
            return byTime;
        return new CommitLogPosition(entry.path(1).asLong(), entry.path(2).asInt()).compareTo(record.position);
    }

    private static ObjectMapper mapper()
    {
        MessagePackFactory factory = new MessagePackFactory();
        factory.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
        return new ObjectMapper(factory); // checkstyle: permit this instantiation
    }
}
