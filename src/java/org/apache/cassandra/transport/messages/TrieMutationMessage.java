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

package org.apache.cassandra.transport.messages;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import javax.annotation.Nullable;

import io.netty.buffer.ByteBuf;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.commitlog.CommitLogSegment;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdateValidator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.PreparedQueryNotFoundException;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.disk.usage.DiskUsageBroadcaster;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

/// Native-protocol request message (`TRIE_MUTATION`, opcode 17) allowing `TRIE_FORMAT=1` clients to submit one or
/// more pre-encoded `TriePartitionUpdate` payloads for prepared write templates directly to the coordinator without
/// row-by-row deserialization or re-serialization.
public class TrieMutationMessage extends Message.Request
{
    public static final int FLAG_HAS_CLIENT_TIMESTAMP = 1 << 0;
    public static final int FLAG_HAS_NOW_IN_SEC = 1 << 1;
    public static final int FLAG_HAS_SERIAL_CONSISTENCY = 1 << 2;
    public static final int FLAG_LOGGED_BATCH = 1 << 3;

    @SuppressWarnings("unchecked")
    private static final EnumSet<ConsistencyLevel>[] SINGLE_CL_SETS = buildSingleClSets();

    @SuppressWarnings("unchecked")
    private static EnumSet<ConsistencyLevel>[] buildSingleClSets()
    {
        ConsistencyLevel[] values = ConsistencyLevel.values();
        EnumSet<ConsistencyLevel>[] sets = new EnumSet[values.length];
        for (int i = 0; i < values.length; i++)
            sets[i] = EnumSet.of(values[i]);
        return sets;
    }

    private static final int KNOWN_FLAGS_MASK = FLAG_HAS_CLIENT_TIMESTAMP
                                                | FLAG_HAS_NOW_IN_SEC
                                                | FLAG_HAS_SERIAL_CONSISTENCY
                                                | FLAG_LOGGED_BATCH;

    public static final class Entry
    {
        private static final AtomicIntegerFieldUpdater<Entry> PREFIX_CLAIMED_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Entry.class, "prefixClaimed");

        public final MD5Digest statementId;
        public final long templateSchemaFingerprint;
        public final UUID tableId;
        /// Holds the entry's `TriePartitionUpdateSerializer` bytes at [#payloadOffset]. With [#hasMutationPrefix],
        /// they follow the `Mutation` envelope of a single update of the table and fill the rest of the array.
        public final byte[] rawFramedBytes;
        public final int payloadOffset;
        public final int payloadLength;
        public final boolean hasMutationPrefix;
        private volatile int prefixClaimed;

        public Entry(MD5Digest statementId,
                     long templateSchemaFingerprint,
                     UUID tableId,
                     byte[] triePartitionUpdateBytes)
        {
            this(statementId, templateSchemaFingerprint, tableId, triePartitionUpdateBytes, 0, triePartitionUpdateBytes.length, false);
        }

        public Entry(MD5Digest statementId,
                     long templateSchemaFingerprint,
                     UUID tableId,
                     byte[] rawFramedBytes,
                     int payloadOffset,
                     int payloadLength,
                     boolean hasMutationPrefix)
        {
            this.statementId = statementId;
            this.templateSchemaFingerprint = templateSchemaFingerprint;
            this.tableId = tableId;
            this.rawFramedBytes = rawFramedBytes;
            this.payloadOffset = payloadOffset;
            this.payloadLength = payloadLength;
            this.hasMutationPrefix = hasMutationPrefix;
        }

        /// Claims exclusive permission to patch [#rawFramedBytes] in place for a single-entry mutation.
        /// Returns `true` at most once when [#hasMutationPrefix] is set; subsequent callers fall back to copying.
        public boolean claimMutationPrefix()
        {
            return hasMutationPrefix && PREFIX_CLAIMED_UPDATER.compareAndSet(this, 0, 1);
        }
    }

    public static final Message.Codec<TrieMutationMessage> codec = new Message.Codec<TrieMutationMessage>()
    {
        @Override
        public TrieMutationMessage decode(ByteBuf body, ProtocolVersion version)
        {
            if (!version.isGreaterOrEqualTo(ProtocolVersion.V5))
                throw new ProtocolException("TRIE_MUTATION requires protocol version V5 or higher");

            ConsistencyLevel cl = CBUtil.readConsistencyLevel(body);
            int flags = body.readInt();
            if ((flags & ~KNOWN_FLAGS_MASK) != 0)
                throw new ProtocolException("Unknown TRIE_MUTATION flags: 0x" + Integer.toHexString(flags));

            long defaultTs = (flags & FLAG_HAS_CLIENT_TIMESTAMP) != 0 ? body.readLong() : Long.MIN_VALUE;
            long nowInSec = (flags & FLAG_HAS_NOW_IN_SEC) != 0 ? body.readLong() : -1L;
            ConsistencyLevel serialCl = (flags & FLAG_HAS_SERIAL_CONSISTENCY) != 0 ? CBUtil.readConsistencyLevel(body) : null;

            int entryCount = TrieLayoutDescriptor.readUnsignedVInt32(body);
            if (entryCount <= 0 || entryCount > 65535)
                throw new ProtocolException("Invalid TRIE_MUTATION entryCount: " + entryCount);

            List<Entry> entries = new ArrayList<>(entryCount);
            for (int i = 0; i < entryCount; i++)
            {
                MD5Digest stmtId = MD5Digest.wrap(CBUtil.readBytes(body));
                long fingerprint = body.readLong();
                long msb = body.readLong();
                long lsb = body.readLong();
                UUID tableId = new UUID(msb, lsb);
                int updateLen = TrieLayoutDescriptor.readUnsignedVInt32(body);
                if (updateLen <= 0 || body.readableBytes() < updateLen)
                    throw new ProtocolException("Invalid or truncated triePartitionUpdateBytes length: " + updateLen);
                int prefixLength = TriePartitionUpdateValidator.SINGLE_UPDATE_MUTATION_PREFIX_LENGTH;
                byte[] framedBytes = new byte[prefixLength + updateLen];
                TriePartitionUpdateValidator.writeSingleUpdateMutationPrefix(framedBytes, tableId);
                body.readBytes(framedBytes, prefixLength, updateLen);
                entries.add(new Entry(stmtId, fingerprint, tableId, framedBytes, prefixLength, updateLen, true));
            }
            return new TrieMutationMessage(cl, flags, defaultTs, nowInSec, serialCl, entries);
        }

        @Override
        public void encode(TrieMutationMessage msg, ByteBuf dest, ProtocolVersion version)
        {
            CBUtil.writeConsistencyLevel(msg.consistency, dest);
            dest.writeInt(msg.flags);
            if (msg.hasClientTimestamp())
                dest.writeLong(msg.defaultTimestamp);
            if (msg.hasClientNowInSec())
                dest.writeLong(msg.nowInSec);
            if (msg.hasSerialConsistency())
                CBUtil.writeConsistencyLevel(msg.serialConsistency, dest);

            TrieLayoutDescriptor.writeUnsignedVInt32(msg.entries.size(), dest);
            for (int i = 0; i < msg.entries.size(); i++)
            {
                Entry e = msg.entries.get(i);
                CBUtil.writeBytes(e.statementId.bytes, dest);
                dest.writeLong(e.templateSchemaFingerprint);
                dest.writeLong(e.tableId.getMostSignificantBits());
                dest.writeLong(e.tableId.getLeastSignificantBits());
                TrieLayoutDescriptor.writeUnsignedVInt32(e.payloadLength, dest);
                dest.writeBytes(e.rawFramedBytes, e.payloadOffset, e.payloadLength);
            }
        }

        @Override
        public int encodedSize(TrieMutationMessage msg, ProtocolVersion version)
        {
            int size = CBUtil.sizeOfConsistencyLevel(msg.consistency) + 4;
            if (msg.hasClientTimestamp())
                size += 8;
            if (msg.hasClientNowInSec())
                size += 8;
            if (msg.hasSerialConsistency())
                size += CBUtil.sizeOfConsistencyLevel(msg.serialConsistency);

            size += TrieLayoutDescriptor.sizeOfUnsignedVInt(msg.entries.size());
            for (int i = 0; i < msg.entries.size(); i++)
            {
                Entry e = msg.entries.get(i);
                size += CBUtil.sizeOfBytes(e.statementId.bytes)
                        + 8
                        + 16
                        + TrieLayoutDescriptor.sizeOfUnsignedVInt(e.payloadLength)
                        + e.payloadLength;
            }
            return size;
        }
    };

    public final ConsistencyLevel consistency;
    public final int flags;
    public final long defaultTimestamp;
    public final long nowInSec;
    public final ConsistencyLevel serialConsistency;
    public final List<Entry> entries;

    public TrieMutationMessage(ConsistencyLevel consistency,
                               int flags,
                               long defaultTimestamp,
                               long nowInSec,
                               ConsistencyLevel serialConsistency,
                               List<Entry> entries)
    {
        super(Message.Type.TRIE_MUTATION);
        this.consistency = consistency;
        this.flags = flags;
        this.defaultTimestamp = defaultTimestamp;
        this.nowInSec = nowInSec;
        this.serialConsistency = serialConsistency;
        this.entries = Collections.unmodifiableList(new ArrayList<>(entries));
    }

    public boolean hasClientTimestamp()
    {
        return (flags & FLAG_HAS_CLIENT_TIMESTAMP) != 0;
    }

    public boolean hasClientNowInSec()
    {
        return (flags & FLAG_HAS_NOW_IN_SEC) != 0;
    }

    public boolean hasSerialConsistency()
    {
        return (flags & FLAG_HAS_SERIAL_CONSISTENCY) != 0;
    }

    public boolean isLoggedBatch()
    {
        return (flags & FLAG_LOGGED_BATCH) != 0;
    }

    @Override
    protected boolean isTraceable()
    {
        return true;
    }

    @Override
    protected Future<Response> maybeExecuteAsync(QueryState state, Dispatcher.RequestTime requestTime, boolean traceRequest)
    {
        return ImmediateFuture.success(executeSync(state, requestTime, traceRequest));
    }

    private Response executeSync(QueryState state, Dispatcher.RequestTime requestTime, boolean traceRequest)
    {
        ClientState clientState = state.getClientState();
        if (!clientState.isTrieFormatEnabled())
            throw new ProtocolException("TRIE_MUTATION requires TRIE_FORMAT=1 negotiation");
        if (!DatabaseDescriptor.isTrieNativeProtocolEnabled())
            throw new PreparedQueryNotFoundException(entries.get(0).statementId);

        if (hasSerialConsistency())
            throw new InvalidRequestException("TRIE_MUTATION does not support conditional/LWT writes");

        boolean isBatch = entries.size() > 1 || isLoggedBatch();
        boolean hasListeners = QueryEvents.instance.hasListeners();
        QueryHandler queryHandler = ClientState.getCQLQueryHandler();
        long queryTime = hasListeners ? Clock.Global.currentTimeMillis() : 0L;
        long serverTs = hasClientTimestamp() ? defaultTimestamp : ClientState.getTimestamp();
        long serverNowInSec = hasClientNowInSec() ? nowInSec : FBUtilities.nowInSeconds();

        List<QueryHandler.Prepared> resolvedPrepared = hasListeners ? new ArrayList<>(entries.size()) : null;
        List<CQLStatement> resolvedStatements = hasListeners ? new ArrayList<>(entries.size()) : null;
        List<String> resolvedQueries = hasListeners ? new ArrayList<>(entries.size()) : null;
        QueryOptions auditOptions = hasListeners
            ? QueryOptions.create(consistency,
                                  Collections.emptyList(),
                                  false,
                                  PageSize.NONE,
                                  null,
                                  null,
                                  ProtocolVersion.V5,
                                  null)
            : null;

        try
        {
            if (isLoggedBatch())
                Guardrails.loggedBatchEnabled.ensureEnabled(clientState);
            if (hasClientTimestamp())
                Guardrails.userTimestampsEnabled.ensureEnabled(clientState);

            int commitLogVersion = StorageCompatibilityMode.current().commitLogMessagingVersion();
            boolean checkDiskUsage = Guardrails.replicaDiskUsage.enabled(clientState)
                                     && DiskUsageBroadcaster.instance.hasStuffedOrFullNode();
            List<Mutation> mutations;

            if (entries.size() == 1)
            {
                TriePartitionUpdateValidator.ValidatedEntry validated =
                    validateEntry(entries.get(0),
                                  queryHandler,
                                  clientState,
                                  null,
                                  serverTs,
                                  serverNowInSec,
                                  hasListeners,
                                  resolvedPrepared,
                                  resolvedStatements,
                                  resolvedQueries);

                Mutation m = TriePartitionUpdateValidator.buildPreSerializedMutation(validated.metadata.keyspace, validated.key, validated);
                m.validateIndexedColumns(clientState);
                m.validateSize(commitLogVersion, CommitLogSegment.ENTRY_OVERHEAD_SIZE);
                if (checkDiskUsage)
                {
                    Keyspace keyspace = Keyspace.open(m.getKeyspaceName());
                    for (Replica replica : ReplicaLayout.forTokenWriteLiveAndDown(keyspace, m.key().getToken()).all())
                        Guardrails.replicaDiskUsage.guard(replica.endpoint(), clientState);
                }
                mutations = Collections.singletonList(m);
            }
            else
            {
                // Validate every entry, check permissions, guardrails, and template fingerprints, reject duplicate
                // (tableId, pk), and group by (keyspace, partitionKey) for multi-table batching.
                Set<TablePkKey> seenTablePks = new HashSet<>(entries.size());
                Set<String> validatedKeyspaces = new HashSet<>(2);
                Map<KeyspacePkKey, List<TriePartitionUpdateValidator.ValidatedEntry>> grouped = new LinkedHashMap<>();

                for (int i = 0; i < entries.size(); i++)
                {
                    TriePartitionUpdateValidator.ValidatedEntry validated =
                        validateEntry(entries.get(i),
                                      queryHandler,
                                      clientState,
                                      validatedKeyspaces,
                                      serverTs,
                                      serverNowInSec,
                                      hasListeners,
                                      resolvedPrepared,
                                      resolvedStatements,
                                      resolvedQueries);

                    if (!seenTablePks.add(new TablePkKey(validated.metadata.id, validated.key.getKey())))
                        throw new InvalidRequestException("Duplicate (table, partitionKey) entry in single TRIE_MUTATION batch");

                    KeyspacePkKey groupKey = new KeyspacePkKey(validated.metadata.keyspace, validated.key);
                    grouped.computeIfAbsent(groupKey, k -> new ArrayList<>(2)).add(validated);
                }

                mutations = new ArrayList<>(grouped.size());
                for (Map.Entry<KeyspacePkKey, List<TriePartitionUpdateValidator.ValidatedEntry>> groupEntry : grouped.entrySet())
                {
                    Mutation m = TriePartitionUpdateValidator.buildPreSerializedMutation(groupEntry.getKey().keyspace,
                                                                                         groupEntry.getKey().key,
                                                                                         groupEntry.getValue());
                    m.validateIndexedColumns(clientState);
                    m.validateSize(commitLogVersion, CommitLogSegment.ENTRY_OVERHEAD_SIZE);
                    if (checkDiskUsage)
                    {
                        Keyspace keyspace = Keyspace.open(m.getKeyspaceName());
                        for (Replica replica : ReplicaLayout.forTokenWriteLiveAndDown(keyspace, m.key().getToken()).all())
                            Guardrails.replicaDiskUsage.guard(replica.endpoint(), clientState);
                    }
                    mutations.add(m);
                }
            }

            if (isBatch)
                verifyBatchGuardrails(mutations, isLoggedBatch(), clientState);

            boolean mutateAtomically = isLoggedBatch() && mutations.size() > 1;
            String firstKeyspace = mutations.get(0).getKeyspaceName();
            ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(firstKeyspace);
            long startNanos = Clock.Global.nanoTime();
            try
            {
                StorageProxy.mutateWithTriggers(mutations, consistency, mutateAtomically, requestTime, clientState);
            }
            finally
            {
                long elapsed = Clock.Global.nanoTime() - startNanos;
                metrics.writeMetrics.executionTimeMetrics.addNano(elapsed);
                metrics.writeMetricsForLevel(consistency).executionTimeMetrics.addNano(elapsed);
            }

            ClientRequestSizeMetrics.recordRowAndColumnCountMetrics(mutations);
            ResultMessage.Void response = new ResultMessage.Void();
            if (hasListeners)
            {
                if (isBatch)
                {
                    BatchStatement.Type batchType = isLoggedBatch() ? BatchStatement.Type.LOGGED : BatchStatement.Type.UNLOGGED;
                    List<List<ByteBuffer>> emptyVals = Collections.nCopies(resolvedStatements.size(), Collections.emptyList());
                    QueryEvents.instance.notifyBatchSuccess(batchType, resolvedStatements, resolvedQueries, emptyVals, auditOptions, state, queryTime, response);
                }
                else
                {
                    QueryEvents.instance.notifyExecuteSuccess(resolvedStatements.get(0), auditOptions, state, queryTime, response);
                }
            }
            return response;
        }
        catch (Exception e)
        {
            if (hasListeners)
            {
                if (isBatch)
                {
                    BatchStatement.Type batchType = isLoggedBatch() ? BatchStatement.Type.LOGGED : BatchStatement.Type.UNLOGGED;
                    List<Object> ids = new ArrayList<>(entries.size());
                    for (int i = 0; i < entries.size(); i++)
                        ids.add(entries.get(i).statementId);
                    List<List<ByteBuffer>> emptyVals = Collections.nCopies(entries.size(), Collections.emptyList());
                    QueryEvents.instance.notifyBatchFailure(resolvedPrepared, batchType, ids, emptyVals, auditOptions, state, e);
                }
                else
                {
                    QueryHandler.Prepared firstPrepared = resolvedPrepared.isEmpty() ? null : resolvedPrepared.get(0);
                    QueryEvents.instance.notifyExecuteFailure(firstPrepared, auditOptions, state, e);
                }
            }
            throw e;
        }
    }

    private TriePartitionUpdateValidator.ValidatedEntry validateEntry(Entry entry,
                                                                      QueryHandler queryHandler,
                                                                      ClientState clientState,
                                                                      @Nullable Set<String> validatedKeyspaces,
                                                                      long serverTs,
                                                                      long serverNowInSec,
                                                                      boolean hasListeners,
                                                                      @Nullable List<QueryHandler.Prepared> resolvedPrepared,
                                                                      @Nullable List<CQLStatement> resolvedStatements,
                                                                      @Nullable List<String> resolvedQueries)
    {
        QueryHandler.Prepared prepared = queryHandler.getPrepared(entry.statementId);
        if (prepared == null)
            throw new PreparedQueryNotFoundException(entry.statementId);
        if (hasListeners)
        {
            resolvedPrepared.add(prepared);
            resolvedStatements.add(prepared.statement);
            resolvedQueries.add(prepared.statement.getRawCQLStatement());
        }

        TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromUUID(entry.tableId));
        if (metadata == null)
            throw new PreparedQueryNotFoundException(entry.statementId);

        if (validatedKeyspaces == null || validatedKeyspaces.add(metadata.keyspace))
        {
            consistency.validateForWrite(metadata.keyspace, clientState);
            if (SchemaConstants.isUserKeyspace(metadata.keyspace))
                Guardrails.writeConsistencyLevels.guard(SINGLE_CL_SETS[consistency.ordinal()], clientState);
        }

        long currentFingerprint = TrieWriteTemplate.computeSchemaFingerprint(metadata);
        if (currentFingerprint != entry.templateSchemaFingerprint)
            throw new PreparedQueryNotFoundException(entry.statementId);

        TrieWriteTemplate template = prepared.getOrBuildTrieWriteTemplate();
        if (template == null || !template.tableId.equals(entry.tableId))
            throw new PreparedQueryNotFoundException(entry.statementId);

        if (template.timestampBindIndex >= 0)
            Guardrails.userTimestampsEnabled.ensureEnabled(clientState);

        clientState.ensureTablePermission(metadata, Permission.MODIFY);

        return TriePartitionUpdateValidator.validateAndRelocate(entry.rawFramedBytes,
                                                                entry.payloadOffset,
                                                                entry.payloadLength,
                                                                entry.claimMutationPrefix(),
                                                                metadata,
                                                                template,
                                                                clientState,
                                                                serverTs,
                                                                serverNowInSec,
                                                                hasClientTimestamp(),
                                                                hasClientNowInSec());
    }

    private static void verifyBatchGuardrails(List<Mutation> mutations, boolean logged, ClientState clientState)
    {
        if (mutations.size() <= 1)
            return;

        long size = IMutation.dataSize(mutations);
        if (Guardrails.batchSize.triggersOn(size, clientState))
        {
            Set<String> tableNames = new HashSet<>();
            for (int i = 0; i < mutations.size(); i++)
            {
                for (PartitionUpdate update : mutations.get(i).getPartitionUpdates())
                    tableNames.add(update.metadata().toString());
            }
            Guardrails.batchSize.guard(size, tableNames.toString(), false, clientState);
        }

        if (!logged)
        {
            Set<DecoratedKey> keySet = new HashSet<>();
            Set<String> tableNames = new HashSet<>();
            for (int i = 0; i < mutations.size(); i++)
            {
                for (PartitionUpdate update : mutations.get(i).getPartitionUpdates())
                {
                    keySet.add(update.partitionKey());
                    tableNames.add(update.metadata().toString());
                }
            }
            if (Guardrails.unloggedBatchAcrossPartitions.triggersOn(keySet.size(), clientState))
                Guardrails.unloggedBatchAcrossPartitions.guard(keySet.size(), tableNames.toString(), false, clientState);
        }
    }

    @Override
    public String toString(Redaction redaction)
    {
        return "TRIE_MUTATION (cl=" + consistency + ", entries=" + entries.size() + ", logged=" + isLoggedBatch() + ")";
    }

    private static final class TablePkKey
    {
        final TableId tableId;
        final ByteBuffer pk;

        TablePkKey(TableId tableId, ByteBuffer pk)
        {
            this.tableId = tableId;
            this.pk = pk;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof TablePkKey))
                return false;
            TablePkKey that = (TablePkKey) o;
            return tableId.equals(that.tableId) && pk.equals(that.pk);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(tableId, pk);
        }
    }

    private static final class KeyspacePkKey
    {
        final String keyspace;
        final DecoratedKey key;

        KeyspacePkKey(String keyspace, DecoratedKey key)
        {
            this.keyspace = keyspace;
            this.key = key;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof KeyspacePkKey))
                return false;
            KeyspacePkKey that = (KeyspacePkKey) o;
            return keyspace.equals(that.keyspace) && key.equals(that.key);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(keyspace, key);
        }
    }
}
