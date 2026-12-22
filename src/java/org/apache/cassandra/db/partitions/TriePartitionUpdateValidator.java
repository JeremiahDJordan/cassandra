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

package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.collect.ImmutableMap;
import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.ExpirationDateOverflowHandling;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIteratorSerializer;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskTrieValidator;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputBufferFixed;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.messages.TrieWriteTemplate;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Iterative coordinator validator and timestamp/TTL relocator for client-supplied `TRIE_MUTATION` payloads.
///
/// Validates raw `TriePartitionUpdateSerializer` bytes against the table schema and referenced [TrieWriteTemplate]
/// strictly iteratively (O(N), zero recursion), relocates `EncodingStats` (`minTimestamp` / `minLocalDeletionTime`)
/// without rewriting `trieBytes`, enforces permissions/guardrails/canonical `OSS50` keys/value types/non-shadowing,
/// and assembles an owned pre-serialized [Mutation] whose [OnDiskDeletionAwareTrie] opens directly over the owned
/// buffer slice with zero row reconstruction or re-serialization.
public final class TriePartitionUpdateValidator
{
    private static final int MAX_CLUSTERING_BYTES = FBUtilities.MAX_UNSIGNED_SHORT;
    private static final int MAX_TRIE_DEPTH = MAX_CLUSTERING_BYTES + 1024;

    /// Length of the `Mutation` envelope written before the partition update of a single-update mutation: the update
    /// count (1), the table id and the partition update format byte (1 = TRIE).
    public static final int SINGLE_UPDATE_MUTATION_PREFIX_LENGTH = 1 + 16 + 1;

    /// Upper bound of the serialized flags, row and tombstone counts, data size and `EncodingStats` of a header.
    private static final int MAX_PATCHED_HEADER_LENGTH = 1 + 3 * 5 + 9 + 2 * 9;

    private static final Cache<TableMetadata, CachedMetadataColumns> METADATA_COLUMNS_CACHE = Caffeine.newBuilder()
                                                                                                      .weakKeys()
                                                                                                      .build();

    private static final Cache<TrieWriteTemplate, CachedTemplateMasks> TEMPLATE_MASKS_CACHE = Caffeine.newBuilder()
                                                                                                      .weakKeys()
                                                                                                      .build();

    private static final class CachedMetadataColumns
    {
        final String tableName;
        final Object2IntHashMap<ColumnIdentifier> staticIds;
        final Object2IntHashMap<ColumnIdentifier> regularIds;
        final ColumnMetadata[] staticsByIdx;
        final ColumnMetadata[] regularsByIdx;

        CachedMetadataColumns(TableMetadata metadata)
        {
            this.tableName = metadata.toString();
            this.staticIds = TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().statics);
            this.regularIds = TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().regulars);
            this.staticsByIdx = toColumnArray(metadata.regularAndStaticColumns().statics);
            this.regularsByIdx = toColumnArray(metadata.regularAndStaticColumns().regulars);
        }
    }

    private static final class CachedTemplateMasks
    {
        final BitSet allowedStaticCols;
        final BitSet allowedRegularCols;
        final BitSet allowedStaticDelCols;
        final BitSet allowedRegularDelCols;
        final BitSet overwriteStaticComplexCols;
        final BitSet overwriteRegularComplexCols;
        final int maxStaticColId;
        final int maxRegularColId;
        final boolean hasNegativeStaticColId;
        final boolean hasNegativeRegularColId;
        final boolean hasStaticComplex;
        final boolean hasRegularComplex;

        CachedTemplateMasks(TrieWriteTemplate template)
        {
            BitSet aStatic = new BitSet();
            BitSet aRegular = new BitSet();
            BitSet aStaticDel = new BitSet();
            BitSet aRegularDel = new BitSet();
            BitSet oStaticComplex = new BitSet();
            BitSet oRegularComplex = new BitSet();
            int maxStatic = -1;
            int maxRegular = -1;
            boolean negStatic = false;
            boolean negRegular = false;
            boolean staticComplex = false;
            boolean regularComplex = false;

            for (int i = 0; i < template.columnBindings.size(); i++)
            {
                TrieWriteTemplate.ColumnBinding cb = template.columnBindings.get(i);
                if (cb.isStatic)
                {
                    if (cb.trieColId < 0)
                    {
                        negStatic = true;
                        continue;
                    }
                    if (cb.trieColId > maxStatic)
                        maxStatic = cb.trieColId;
                    aStatic.set(cb.trieColId);
                    if (cb.isDeletion || cb.isComplex())
                        aStaticDel.set(cb.trieColId);
                    if (cb.isComplex())
                    {
                        staticComplex = true;
                        if (!cb.isDeletion)
                            oStaticComplex.set(cb.trieColId);
                    }
                }
                else
                {
                    if (cb.trieColId < 0)
                    {
                        negRegular = true;
                        continue;
                    }
                    if (cb.trieColId > maxRegular)
                        maxRegular = cb.trieColId;
                    aRegular.set(cb.trieColId);
                    if (cb.isDeletion || cb.isComplex())
                        aRegularDel.set(cb.trieColId);
                    if (cb.isComplex())
                    {
                        regularComplex = true;
                        if (!cb.isDeletion)
                            oRegularComplex.set(cb.trieColId);
                    }
                }
            }
            this.allowedStaticCols = aStatic;
            this.allowedRegularCols = aRegular;
            this.allowedStaticDelCols = aStaticDel;
            this.allowedRegularDelCols = aRegularDel;
            this.overwriteStaticComplexCols = oStaticComplex;
            this.overwriteRegularComplexCols = oRegularComplex;
            this.maxStaticColId = maxStatic;
            this.maxRegularColId = maxRegular;
            this.hasNegativeStaticColId = negStatic;
            this.hasNegativeRegularColId = negRegular;
            this.hasStaticComplex = staticComplex;
            this.hasRegularComplex = regularComplex;
        }
    }

    private static CachedMetadataColumns cachedMetadataColumns(TableMetadata metadata)
    {
        CachedMetadataColumns cached = METADATA_COLUMNS_CACHE.getIfPresent(metadata);
        if (cached != null)
            return cached;
        CachedMetadataColumns built = new CachedMetadataColumns(metadata);
        METADATA_COLUMNS_CACHE.put(metadata, built);
        return built;
    }

    private static CachedTemplateMasks cachedTemplateMasks(TrieWriteTemplate template)
    {
        CachedTemplateMasks cached = TEMPLATE_MASKS_CACHE.getIfPresent(template);
        if (cached != null)
            return cached;
        CachedTemplateMasks built = new CachedTemplateMasks(template);
        TEMPLATE_MASKS_CACHE.put(template, built);
        return built;
    }

    private TriePartitionUpdateValidator()
    {
    }

    public static final class ValidatedEntry
    {
        public final TableMetadata metadata;
        public final DecoratedKey key;
        public final RegularAndStaticColumns columns;
        public final EncodingStats relocatedStats;
        public final boolean isEmpty;
        public final int rowCountIncludingStatic;
        public final int tombstoneCount;
        public final int dataSize;
        public final DeletionTime partitionLevelDeletion;
        public final boolean hasStaticRow;
        public final int affectedColumnCount;
        public final byte[] rawSourceBytes;
        public final int payloadOffset;
        public final boolean hasMutationPrefix;
        public final int patchOffset;
        public final int patchLength;
        private static final AtomicIntegerFieldUpdater<ValidatedEntry> IN_PLACE_CONSUMED_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(ValidatedEntry.class, "inPlaceConsumed");

        public final int trieOffset;
        public final int trieLength;
        private volatile int inPlaceConsumed;

        ValidatedEntry(TableMetadata metadata,
                       DecoratedKey key,
                       RegularAndStaticColumns columns,
                       EncodingStats relocatedStats,
                       boolean isEmpty,
                       int rowCountIncludingStatic,
                       int tombstoneCount,
                       int dataSize,
                       DeletionTime partitionLevelDeletion,
                       boolean hasStaticRow,
                       int affectedColumnCount,
                       byte[] rawSourceBytes,
                       int payloadOffset,
                       boolean hasMutationPrefix,
                       int patchOffset,
                       int patchLength,
                       int trieOffset,
                       int trieLength)
        {
            this.metadata = metadata;
            this.key = key;
            this.columns = columns;
            this.relocatedStats = relocatedStats;
            this.isEmpty = isEmpty;
            this.rowCountIncludingStatic = rowCountIncludingStatic;
            this.tombstoneCount = tombstoneCount;
            this.dataSize = dataSize;
            this.partitionLevelDeletion = partitionLevelDeletion;
            this.hasStaticRow = hasStaticRow;
            this.affectedColumnCount = affectedColumnCount;
            this.rawSourceBytes = rawSourceBytes;
            this.payloadOffset = payloadOffset;
            this.hasMutationPrefix = hasMutationPrefix;
            this.patchOffset = patchOffset;
            this.patchLength = patchLength;
            this.trieOffset = trieOffset;
            this.trieLength = trieLength;
        }

        boolean claimInPlacePatch()
        {
            return hasMutationPrefix && IN_PLACE_CONSUMED_UPDATER.compareAndSet(this, 0, 1);
        }
    }

    /// Validates a single `TRIE_MUTATION` entry's raw `TriePartitionUpdateSerializer` bytes against `metadata` and
    /// `template`, relocating `minTimestamp` and/or `minLocalDeletionTime` when not explicitly supplied by the client.
    public static ValidatedEntry validateAndRelocate(byte[] rawUpdateBytes,
                                                     TableMetadata metadata,
                                                     TrieWriteTemplate template,
                                                     ClientState clientState,
                                                     long serverTs,
                                                     long serverNowInSec,
                                                     boolean hasClientTimestamp,
                                                     boolean hasClientNowInSec)
    {
        if (rawUpdateBytes == null || rawUpdateBytes.length == 0)
            throw new InvalidRequestException("Empty trie partition update payload");
        return validateAndRelocate(rawUpdateBytes, 0, rawUpdateBytes.length, false, metadata, template, clientState,
                                   serverTs, serverNowInSec, hasClientTimestamp, hasClientNowInSec);
    }

    /// As [#validateAndRelocate(byte[], TableMetadata, TrieWriteTemplate, ClientState, long, long, boolean, boolean)],
    /// for an update stored at `payloadOffset` in `rawSourceBytes`. With `hasMutationPrefix`, the update fills the rest
    /// of `rawSourceBytes` and follows a single-update `Mutation` envelope for `metadata` (see
    /// [#writeSingleUpdateMutationPrefix]), so that [#buildPreSerializedMutation] can use the array as the mutation's
    /// serialization.
    public static ValidatedEntry validateAndRelocate(byte[] rawSourceBytes,
                                                     int payloadOffset,
                                                     int payloadLength,
                                                     boolean hasMutationPrefix,
                                                     TableMetadata metadata,
                                                     TrieWriteTemplate template,
                                                     ClientState clientState,
                                                     long serverTs,
                                                     long serverNowInSec,
                                                     boolean hasClientTimestamp,
                                                     boolean hasClientNowInSec)
    {
        if (rawSourceBytes == null || payloadLength <= 0)
            throw new InvalidRequestException("Empty trie partition update payload");
        if (payloadOffset < 0 || payloadOffset > rawSourceBytes.length || payloadLength > rawSourceBytes.length - payloadOffset)
            throw new IllegalArgumentException("Payload [" + payloadOffset + ", " + payloadLength + ") outside of " + rawSourceBytes.length + " bytes");
        if (hasMutationPrefix && (payloadOffset != SINGLE_UPDATE_MUTATION_PREFIX_LENGTH || payloadOffset + payloadLength != rawSourceBytes.length))
            throw new IllegalArgumentException("Payload of a prefixed update must follow the prefix and fill the array");
        if (serverTs == Long.MIN_VALUE || serverTs == LivenessInfo.NO_TIMESTAMP)
            throw new InvalidRequestException("Invalid sentinel client timestamp: " + serverTs);

        ByteBuffer pkBytes;
        SerializationHeader rawHeader;
        int[] staticIndexes;
        int[] regularIndexes;
        int patchOffset;
        int patchLength;
        int trieOffset;
        int trieLength;

        int payloadEnd = payloadOffset + payloadLength;
        try (DataInputBuffer in = new DataInputBuffer(rawSourceBytes, payloadOffset, payloadLength))
        {
            pkBytes = readBoundedBytes(in, "partition key");
            // Flags, counts and stats are recomputed from the verified contents.
            patchOffset = payloadEnd - in.available();
            in.readUnsignedByte();
            int clientRows = in.readUnsignedVInt32();
            int clientTombstones = in.readUnsignedVInt32();
            int clientDataSize = in.readUnsignedVInt32();
            if (clientRows < 0 || clientTombstones < 0 || clientDataSize < 0)
                throw new InvalidRequestException("Negative counts in trie partition update header");

            EncodingStats stats = EncodingStats.serializer.deserialize(in);
            patchLength = payloadEnd - in.available() - patchOffset;
            rawHeader = deserializeBoundedHeader(in, metadata, stats);
            staticIndexes = TriePartitionUpdateSerializer.deserializeColumnIndexes(in, rawHeader.columns().statics);
            regularIndexes = TriePartitionUpdateSerializer.deserializeColumnIndexes(in, rawHeader.columns().regulars);

            trieLength = in.readUnsignedVInt32();
            if (trieLength <= 0 || trieLength > in.available())
                throw new InvalidRequestException("Invalid or truncated trie bytes length: " + trieLength);
            trieOffset = payloadEnd - in.available();
            if (in.available() != trieLength)
                throw new InvalidRequestException("Trailing bytes (" + (in.available() - trieLength) + ") after trie partition update payload");
        }
        catch (InvalidRequestException e)
        {
            throw e;
        }
        catch (Exception e)
        {
            throw new InvalidRequestException("Malformed trie partition update header: " + e.getMessage());
        }

        // 1. Validate partition key and exact local column-index numbering.
        validatePartitionKey(metadata, pkBytes);
        DecoratedKey dk = metadata.partitioner.decorateKey(pkBytes);

        CachedMetadataColumns metaCols = cachedMetadataColumns(metadata);
        ColumnMetadata[] localStaticsByIdx = metaCols.staticsByIdx;
        ColumnMetadata[] localRegularsByIdx = metaCols.regularsByIdx;

        verifyColumnIndexes(rawHeader.columns().statics, staticIndexes, metaCols.staticIds, "static");
        verifyColumnIndexes(rawHeader.columns().regulars, regularIndexes, metaCols.regularIds, "regular");

        // Validate cached template-allowed column lookup tables against this table metadata.
        CachedTemplateMasks masks = cachedTemplateMasks(template);
        if (masks.hasNegativeStaticColId || masks.maxStaticColId >= localStaticsByIdx.length)
            throw new InvalidRequestException("Template static column index out of bounds: " + masks.maxStaticColId);
        if (masks.hasNegativeRegularColId || masks.maxRegularColId >= localRegularsByIdx.length)
            throw new InvalidRequestException("Template regular column index out of bounds: " + masks.maxRegularColId);

        // 2+3. Single-pass iterative structural check + live/deletion validation directly over rawSourceBytes slice.
        ByteBuffer trieSlice = ByteBuffer.wrap(rawSourceBytes, trieOffset, trieLength).slice();
        EncodingStats rawStats = rawHeader.stats();
        DeserializationHelper desHelper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
        TriePartitionUpdateSerializer.ContentSerDe contentSerDe =
            new TriePartitionUpdateSerializer.ContentSerDe(rawHeader, desHelper, false, true);

        ValidationWalker walker = new ValidationWalker(metadata,
                                                       template,
                                                       clientState,
                                                       rawHeader,
                                                       trieSlice,
                                                       contentSerDe,
                                                       localStaticsByIdx,
                                                       localRegularsByIdx,
                                                       masks);
        try
        {
            OnDiskTrieValidator.validateDeletionAwareAndWalkLive(trieSlice.duplicate(),
                                                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                 MAX_TRIE_DEPTH,
                                                                 contentSerDe,
                                                                 walker::validateDeletionBranch,
                                                                 walker);
        }
        catch (InvalidRequestException e)
        {
            throw e;
        }
        catch (Exception e)
        {
            throw new InvalidRequestException("Invalid on-disk trie structure: " + e.getMessage());
        }

        walker.finish();

        boolean hasOtherTs = walker.hasOtherTs;
        long minOtherTs = walker.minOtherTs;
        long maxOtherTs = walker.maxOtherTs;
        boolean hasComplexDelTs = walker.hasComplexDelTs;
        long minComplexDelTs = walker.minComplexDelTs;
        long maxComplexDelTs = walker.maxComplexDelTs;
        long minDelLdt = walker.minDelLdt;
        long maxDelLdt = walker.maxDelLdt;
        long minExpLdt = walker.minExpLdt;
        long maxExpLdt = walker.maxExpLdt;
        int minSeenTtl = walker.minSeenTtl;
        int maxSeenTtl = walker.maxSeenTtl;
        boolean sawPartitionDel = walker.sawPartitionDel;
        boolean sawComplexDel = walker.sawComplexDel;
        boolean sawAnyComplex = walker.sawAnyComplex;
        boolean sawAnyDeletion = walker.sawAnyDeletion;
        boolean sawAnyExpiring = walker.sawAnyExpiring;
        boolean sawNonExpiringLive = walker.sawNonExpiringLive;
        boolean seenStaticRow = walker.seenStaticRow || walker.seenStaticDeletion;
        int recomputedRows = walker.recomputedRows;
        int recomputedTombstones = walker.recomputedTombstones;
        int recomputedSimpleCells = walker.recomputedSimpleCells;
        long recomputedDataSize = walker.recomputedDataSize;
        boolean hasAnyContent = walker.hasAnyContent;

        // 4. Validate exact EncodingStats minimality and relocate minTimestamp/minLocalDeletionTime without touching trieBytes.
        boolean hasAnyTs = hasOtherTs || hasComplexDelTs;
        long minSeenTs = hasOtherTs && hasComplexDelTs ? Math.min(minOtherTs, minComplexDelTs)
                                                       : (hasOtherTs ? minOtherTs : minComplexDelTs);
        long maxSeenTs = hasOtherTs && hasComplexDelTs ? Math.max(maxOtherTs, maxComplexDelTs)
                                                       : (hasOtherTs ? maxOtherTs : maxComplexDelTs);

        long relocatedMinTs = rawStats.minTimestamp;
        long relocatedMinLdt = rawStats.minLocalDeletionTime;
        int relocatedMinTtl = rawStats.minTTL;

        if (hasAnyTs)
        {
            if (rawStats.minTimestamp != minSeenTs || (maxSeenTs - rawStats.minTimestamp) < 0)
                throw new InvalidRequestException("Non-minimal or overflowing timestamp EncodingStats in trie update");

            if (hasOtherTs && minOtherTs != maxOtherTs)
                throw new InvalidRequestException("Mixed timestamps across cells/deletions in single TRIE_MUTATION entry");
            if (hasComplexDelTs && minComplexDelTs != maxComplexDelTs)
                throw new InvalidRequestException("Mixed complex deletion timestamps in single TRIE_MUTATION entry");
            if (hasOtherTs && hasComplexDelTs && minComplexDelTs != minOtherTs - 1L)
                throw new InvalidRequestException("Complex overwrite deletion timestamp must equal write timestamp - 1");

            if (template.timestampBindIndex >= 0)
            {
                // Explicit USING TIMESTAMP ? bound inside statement: keep exact client timestamps without relocation.
            }
            else if (hasClientTimestamp)
            {
                if (hasOtherTs && minOtherTs != serverTs)
                    throw new InvalidRequestException("Trie mutation timestamp does not match header client timestamp");
                if (hasComplexDelTs && minComplexDelTs != serverTs - 1L)
                    throw new InvalidRequestException("Complex overwrite deletion timestamp does not match header client timestamp - 1");
            }
            else
            {
                long shift = hasComplexDelTs ? (serverTs - 1L) - minComplexDelTs : serverTs - minOtherTs;
                relocatedMinTs = rawStats.minTimestamp + shift;
                minSeenTs += shift;
                maxSeenTs += shift;
            }

            if (Guardrails.minimumAllowableTimestamp.enabled(clientState))
                Guardrails.minimumAllowableTimestamp.guard(minSeenTs, metaCols.tableName, false, clientState);
            if (Guardrails.maximumAllowableTimestamp.enabled(clientState))
                Guardrails.maximumAllowableTimestamp.guard(maxSeenTs, metaCols.tableName, false, clientState);
        }
        else if (rawStats.minTimestamp != EncodingStats.TIMESTAMP_EPOCH)
        {
            throw new InvalidRequestException("Empty trie mutation must carry default minTimestamp EncodingStats");
        }

        if (sawAnyExpiring && sawNonExpiringLive)
            throw new InvalidRequestException("Mixed expiring and non-expiring live entries in single TRIE_MUTATION entry");
        if (sawAnyExpiring && minSeenTtl != maxSeenTtl)
            throw new InvalidRequestException("Mixed TTL values in single TRIE_MUTATION entry");

        if (template.ttlBindIndex < 0 && template.statementKind != TrieWriteTemplate.KIND_DELETE)
        {
            int defaultTtl = metadata.params.defaultTimeToLive;
            if (defaultTtl > 0)
            {
                if (sawNonExpiringLive)
                    throw new InvalidRequestException("Table default_time_to_live=" + defaultTtl + " requires expiring cells");
                if (sawAnyExpiring && minSeenTtl != defaultTtl)
                    throw new InvalidRequestException("Template without USING TTL requires table default_time_to_live=" + defaultTtl);
            }
            else if (sawAnyExpiring)
            {
                throw new InvalidRequestException("Expiring cells require USING TTL or table default_time_to_live");
            }
        }

        if (sawAnyDeletion || sawAnyExpiring)
        {
            long minSeenLdt = Math.min(minDelLdt, minExpLdt);
            long maxSeenLdt = Math.max(maxDelLdt, maxExpLdt);
            if (rawStats.minLocalDeletionTime != minSeenLdt || (maxSeenLdt - rawStats.minLocalDeletionTime) > Integer.MAX_VALUE)
                throw new InvalidRequestException("Non-minimal or overflowing localDeletionTime EncodingStats in trie update");

            if (sawAnyDeletion && minDelLdt != maxDelLdt)
                throw new InvalidRequestException("Mixed local deletion times in TRIE_MUTATION");
            if (sawAnyExpiring && minExpLdt != maxExpLdt)
                throw new InvalidRequestException("Mixed local expiration times in TRIE_MUTATION");

            long expectedDelLdt = serverNowInSec;
            validateDeletionTime(expectedDelLdt);
            long expectedExpLdt = sawAnyExpiring
                                  ? ExpirationDateOverflowHandling.computeLocalExpirationTime(serverNowInSec, minSeenTtl)
                                  : 0L;
            if (sawAnyExpiring)
                validateDeletionTime(expectedExpLdt);

            if (hasClientNowInSec)
            {
                if (sawAnyDeletion && minDelLdt != expectedDelLdt)
                    throw new InvalidRequestException("Deletion localDeletionTime does not match header nowInSec");
                if (sawAnyExpiring && minExpLdt != expectedExpLdt)
                    throw new InvalidRequestException("Expiring localExpirationTime does not match header nowInSec + TTL");
            }
            else
            {
                long ldtShift;
                if (sawAnyDeletion && sawAnyExpiring)
                {
                    if ((minExpLdt - minDelLdt) != (expectedExpLdt - expectedDelLdt))
                        throw new InvalidRequestException("Non-relocatable deletion/expiration delta in TRIE_MUTATION");
                    ldtShift = expectedDelLdt - minDelLdt;
                }
                else if (sawAnyExpiring)
                {
                    ldtShift = expectedExpLdt - minExpLdt;
                }
                else
                {
                    ldtShift = expectedDelLdt - minDelLdt;
                }
                relocatedMinLdt = rawStats.minLocalDeletionTime + ldtShift;
                validateDeletionTime(relocatedMinLdt);
            }
        }
        else if (rawStats.minLocalDeletionTime != EncodingStats.NO_STATS.minLocalDeletionTime)
        {
            throw new InvalidRequestException("Trie mutation without deletions or TTL must carry default minLocalDeletionTime EncodingStats");
        }

        if (sawAnyExpiring)
        {
            if (rawStats.minTTL != minSeenTtl)
                throw new InvalidRequestException("Non-minimal TTL EncodingStats in trie update");
        }
        else if (rawStats.minTTL != EncodingStats.NO_STATS.minTTL)
        {
            throw new InvalidRequestException("Trie mutation without TTL must carry default minTTL EncodingStats");
        }

        EncodingStats relocatedStats = new EncodingStats(relocatedMinTs, relocatedMinLdt, relocatedMinTtl);

        // 5. Reject non-empty updates whose relocated timestamps could hold dropped-column data.
        long latestDropTime = TriePartitionUpdateSerializer.latestDropTime(rawHeader.columns(), metadata);
        if (hasAnyContent && latestDropTime != Long.MIN_VALUE
            && (relocatedStats.minTimestamp == EncodingStats.TIMESTAMP_EPOCH || relocatedStats.minTimestamp <= latestDropTime))
        {
            throw new InvalidRequestException("Trie mutation timestamp does not exceed dropped-column timestamp");
        }

        int finalDataSize = (int) Math.min(Integer.MAX_VALUE, Math.max(0L, recomputedDataSize));
        DeletionTime partitionLevelDeletion = sawPartitionDel
                                              ? DeletionTime.build(minSeenTs, relocatedMinLdt)
                                              : DeletionTime.LIVE;
        int cachedAffectedCols = (!sawAnyComplex && !sawComplexDel) ? recomputedSimpleCells : -1;
        return new ValidatedEntry(metadata,
                                  dk,
                                  rawHeader.columns(),
                                  relocatedStats,
                                  !hasAnyContent,
                                  recomputedRows,
                                  recomputedTombstones,
                                  finalDataSize,
                                  partitionLevelDeletion,
                                  seenStaticRow,
                                  cachedAffectedCols,
                                  rawSourceBytes,
                                  payloadOffset,
                                  hasMutationPrefix,
                                  patchOffset,
                                  patchLength,
                                  trieOffset,
                                  trieLength);
    }

    /// Writes the `Mutation` envelope of a single-update mutation of table `tableId` into the first
    /// [#SINGLE_UPDATE_MUTATION_PREFIX_LENGTH] bytes of `dest`.
    public static void writeSingleUpdateMutationPrefix(byte[] dest, UUID tableId)
    {
        ByteBuffer.wrap(dest, 0, SINGLE_UPDATE_MUTATION_PREFIX_LENGTH)
                  .put((byte) 1)
                  .putLong(tableId.getMostSignificantBits())
                  .putLong(tableId.getLeastSignificantBits())
                  .put((byte) 1);
    }

    /// Assembles a complete [Mutation] for one `(keyspace, partitionKey)` group from one or more validated entries,
    /// serializing the `Mutation` wire envelope (`VERSION_DS_21..VERSION_DS_23`) ONCE into an owned `byte[]`,
    /// opening each entry's [OnDiskDeletionAwareTrie] in place over its exact slice in that owned `byte[]`, and
    /// attaching the owned `byte[]` via [Mutation#withPreSerializedTrieBytes].
    ///
    /// A single entry validated with its `Mutation` envelope already in place has its recomputed flags, counts and
    /// stats written over the client's in its source array, which then serves as the mutation's serialization,
    /// provided the rewritten fields take the client's bytes exactly and the rest of the client's header is
    /// serialized as this node would serialize it.
    public static Mutation buildPreSerializedMutation(String keyspace, DecoratedKey key, ValidatedEntry entry)
    {
        if (entry.hasMutationPrefix && entry.claimInPlacePatch() && patchHeaderInPlace(entry))
        {
            Mutation mutation = new Mutation(keyspace, key, ImmutableMap.of(entry.metadata.id, openValidatedUpdate(entry, entry.rawSourceBytes, entry.trieOffset)),
                                             MonotonicClock.Global.approxTime.now());
            mutation.withPreSerializedTrieBytes(entry.rawSourceBytes);
            return mutation;
        }
        return buildPreSerializedMutation(keyspace, key, Collections.singletonList(entry));
    }

    public static Mutation buildPreSerializedMutation(String keyspace, DecoratedKey key, List<ValidatedEntry> entries)
    {
        if (entries.isEmpty())
            throw new IllegalArgumentException("Cannot build mutation from zero validated entries");

        if (entries.size() == 1 && entries.get(0).hasMutationPrefix)
        {
            ValidatedEntry e = entries.get(0);
            if (e.claimInPlacePatch() && patchHeaderInPlace(e))
            {
                Mutation mutation = new Mutation(keyspace, key, ImmutableMap.of(e.metadata.id, openValidatedUpdate(e, e.rawSourceBytes, e.trieOffset)),
                                                 MonotonicClock.Global.approxTime.now());
                mutation.withPreSerializedTrieBytes(e.rawSourceBytes);
                return mutation;
            }
        }

        int[] trieOffsets = new int[entries.size()];
        byte[] ownedMutationBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(entries.size());
            for (int i = 0; i < entries.size(); i++)
            {
                ValidatedEntry e = entries.get(i);
                e.metadata.id.serialize(out);
                out.writeByte(1); // PartitionUpdate format byte: 1 = TRIE

                ByteBufferUtil.writeWithVIntLength(e.key.getKey(), out);
                out.writeByte(e.isEmpty ? UnfilteredRowIteratorSerializer.IS_EMPTY : 0);
                out.writeUnsignedVInt32(e.rowCountIncludingStatic);
                out.writeUnsignedVInt32(e.tombstoneCount);
                out.writeUnsignedVInt32(e.dataSize);

                SerializationHeader relocatedHeader = new SerializationHeader(false, e.metadata, e.columns, e.relocatedStats);
                SerializationHeader.serializer.serializeForMessaging(relocatedHeader, null, out, true);
                TriePartitionUpdateSerializer.serializeColumnIndexes(e.metadata, relocatedHeader.columns(), out);

                out.writeUnsignedVInt32(e.trieLength);
                trieOffsets[i] = out.getLength();
                out.write(e.rawSourceBytes, e.trieOffset, e.trieLength);
            }
            ownedMutationBytes = out.toByteArray();
        }
        catch (IOException e)
        {
            throw new InvalidRequestException("Failed assembling pre-serialized trie mutation: " + e.getMessage());
        }

        ImmutableMap.Builder<TableId, PartitionUpdate> modifications = ImmutableMap.builder();
        for (int i = 0; i < entries.size(); i++)
        {
            ValidatedEntry e = entries.get(i);
            modifications.put(e.metadata.id, openValidatedUpdate(e, ownedMutationBytes, trieOffsets[i]));
        }

        Mutation mutation = new Mutation(keyspace, key, modifications.build(), MonotonicClock.Global.approxTime.now());
        mutation.withPreSerializedTrieBytes(ownedMutationBytes);
        return mutation;
    }

    private static TriePartitionUpdate openValidatedUpdate(ValidatedEntry e, byte[] ownedMutationBytes, int trieOffset)
    {
        SerializationHeader relocatedHeader = new SerializationHeader(false, e.metadata, e.columns, e.relocatedStats);
        DeserializationHelper desHelper = new DeserializationHelper(e.metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
        ByteBuffer ownedTrieSlice = ByteBuffer.wrap(ownedMutationBytes, trieOffset, e.trieLength).slice();
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> inPlaceTrie =
            OnDiskDeletionAwareTrie.open(ownedTrieSlice,
                                         new TriePartitionUpdateSerializer.ContentSerDe(relocatedHeader, desHelper, false, false),
                                         new TriePartitionUpdateSerializer.MarkerSerDe(relocatedHeader),
                                         TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                         -1);
        return TriePartitionUpdate.fromValidatedTrie(e.metadata,
                                                     e.key,
                                                     e.columns,
                                                     e.relocatedStats,
                                                     e.rowCountIncludingStatic,
                                                     e.tombstoneCount,
                                                     e.dataSize,
                                                     e.partitionLevelDeletion,
                                                     e.hasStaticRow,
                                                     e.affectedColumnCount,
                                                     inPlaceTrie);
    }

    /// Writes `e`'s recomputed flags, counts and stats over the client's in `e.rawSourceBytes`, if they serialize to
    /// exactly as many bytes and the rest of the header is in the form this node writes, so that the array is what
    /// the fallback path of [#buildPreSerializedMutation] would serialize. Returns false, leaving the array unchanged,
    /// otherwise.
    private static boolean patchHeaderInPlace(ValidatedEntry e)
    {
        byte[] raw = e.rawSourceBytes;
        if (e.payloadOffset != SINGLE_UPDATE_MUTATION_PREFIX_LENGTH
            || e.trieOffset + e.trieLength != raw.length
            || raw[0] != 1
            || raw[SINGLE_UPDATE_MUTATION_PREFIX_LENGTH - 1] != 1
            || ByteBufferUtil.toLong(ByteBuffer.wrap(raw, 1, 8)) != e.metadata.id.asUUID().getMostSignificantBits()
            || ByteBufferUtil.toLong(ByteBuffer.wrap(raw, 9, 8)) != e.metadata.id.asUUID().getLeastSignificantBits())
        {
            return false;
        }

        // Every unsigned vint read from the client takes at least as many bytes as this node writes for its value, so
        // a header no longer than this node's has each of them in this node's form.
        long unpatchedLength = ByteBufferUtil.serializedSizeWithVIntLength(e.key.getKey())
                               + Columns.serializer.serializedSize(e.columns.statics)
                               + Columns.serializer.serializedSize(e.columns.regulars)
                               + TriePartitionUpdateSerializer.columnIndexesSerializedSize(e.metadata, e.columns)
                               + TypeSizes.sizeofUnsignedVInt(e.trieLength);
        if (e.trieOffset - e.payloadOffset - e.patchLength != unpatchedLength)
            return false;

        byte[] patch = new byte[MAX_PATCHED_HEADER_LENGTH];
        int patchLength;
        try (DataOutputBufferFixed out = new DataOutputBufferFixed(ByteBuffer.wrap(patch)))
        {
            out.writeByte(e.isEmpty ? UnfilteredRowIteratorSerializer.IS_EMPTY : 0);
            out.writeUnsignedVInt32(e.rowCountIncludingStatic);
            out.writeUnsignedVInt32(e.tombstoneCount);
            out.writeUnsignedVInt32(e.dataSize);
            EncodingStats.serializer.serialize(e.relocatedStats, out);
            patchLength = out.getLength();
        }
        catch (IOException ex)
        {
            throw new InvalidRequestException("Failed assembling pre-serialized trie mutation: " + ex.getMessage());
        }
        if (patchLength != e.patchLength)
            return false;

        System.arraycopy(patch, 0, raw, e.patchOffset, patchLength);
        return true;
    }

    private static SerializationHeader deserializeBoundedHeader(DataInputBuffer in, TableMetadata metadata, EncodingStats stats) throws IOException
    {
        RegularAndStaticColumns.Builder builder = RegularAndStaticColumns.builder();
        readBoundedColumns(in, metadata, true, builder);
        readBoundedColumns(in, metadata, false, builder);
        return new SerializationHeader(false, metadata, builder.build(), stats);
    }

    private static void readBoundedColumns(DataInputBuffer in,
                                           TableMetadata metadata,
                                           boolean isStatic,
                                           RegularAndStaticColumns.Builder builder) throws IOException
    {
        long packedCount = in.readUnsignedVInt();
        long syntheticCount = packedCount >>> 20;
        if (syntheticCount != 0)
            throw new InvalidRequestException("Synthetic columns are not permitted in TRIE_MUTATION");
        int count = (int) (packedCount & 0xFFFFFL);
        int maxCols = isStatic ? metadata.staticColumns().size() : metadata.regularColumns().size();
        if (count < 0 || count > maxCols || count > in.available())
            throw new InvalidRequestException("Invalid column count in trie partition update header: " + count);

        ColumnMetadata prev = null;
        for (int i = 0; i < count; i++)
        {
            ByteBuffer name = readBoundedBytes(in, "column name");
            ColumnMetadata col = metadata.getColumn(name);
            if (col == null || col.isPrimaryKeyColumn() || col.isStatic() != isStatic)
                throw new InvalidRequestException("Unknown or mismatched column in trie partition update header");
            if (prev != null && prev.compareTo(col) >= 0)
                throw new InvalidRequestException("Unsorted or duplicate column in trie partition update header: " + col.name);
            prev = col;
            builder.add(col);
        }
    }

    private static ByteBuffer readBoundedBytes(DataInputBuffer in, String fieldName) throws IOException
    {
        int len = in.readUnsignedVInt32();
        if (len < 0 || len > in.available())
            throw new InvalidRequestException("Invalid or truncated " + fieldName + " length: " + len);
        byte[] bytes = new byte[len];
        in.readFully(bytes);
        return ByteBuffer.wrap(bytes);
    }

    private static void validatePartitionKey(TableMetadata metadata, ByteBuffer pkBytes)
    {
        QueryProcessor.validateKey(pkBytes);
        try
        {
            metadata.partitionKeyType.validate(pkBytes);
        }
        catch (MarshalException e)
        {
            throw new InvalidRequestException("Invalid partition key bytes: " + e.getMessage());
        }

        if (metadata.partitionKeyType instanceof CompositeType)
        {
            CompositeType ct = (CompositeType) metadata.partitionKeyType;
            List<AbstractType<?>> compTypes = ct.subTypes();
            int expectedCount = compTypes.size();
            ByteBuffer dup = pkBytes.duplicate();
            int seen = 0;
            while (dup.hasRemaining())
            {
                if (seen >= expectedCount)
                    throw new InvalidRequestException("Too many components in composite partition key");
                if (dup.remaining() < 2)
                    throw new InvalidRequestException("Truncated composite partition key component length");
                int compLen = dup.getShort() & 0xFFFF;
                if (compLen == 0xFFFF && seen == 0)
                    throw new InvalidRequestException("Static marker not allowed in composite partition key");
                if (dup.remaining() < compLen + 1)
                    throw new InvalidRequestException("Truncated composite partition key component");
                ByteBuffer comp = dup.slice();
                comp.limit(compLen);
                AbstractType<?> compType = compTypes.get(seen);
                if (compLen == 0 && compType.isEmptyValueMeaningless())
                    throw new InvalidRequestException("Empty value not allowed for partition key component " + seen);
                try
                {
                    compType.validate(comp);
                }
                catch (MarshalException e)
                {
                    throw new InvalidRequestException("Invalid composite partition key component " + seen + ": " + e.getMessage());
                }
                dup.position(dup.position() + compLen);
                byte eoc = dup.get();
                if (eoc != 0)
                    throw new InvalidRequestException("Non-zero EOC byte in composite partition key: " + eoc);
                seen++;
            }
            if (seen != expectedCount)
                throw new InvalidRequestException("Composite partition key expected " + expectedCount + " components, got " + seen);
        }
        else if (pkBytes.remaining() == 0 && metadata.partitionKeyType.isEmptyValueMeaningless())
        {
            throw new InvalidRequestException("Key may not be empty");
        }
    }

    private static final class ValidationWalker implements OnDiskTrieValidator.LiveEntryVisitor
    {
        private final TableMetadata metadata;
        private final TrieWriteTemplate template;
        private final ClientState clientState;
        private final SerializationHeader rawHeader;
        private final ByteBuffer trieSlice;
        private final TriePartitionUpdateSerializer.ContentSerDe contentSerDe;
        private final ColumnMetadata[] localStaticsByIdx;
        private final ColumnMetadata[] localRegularsByIdx;
        private final BitSet allowedStaticCols;
        private final BitSet allowedRegularCols;
        private final BitSet allowedStaticDelCols;
        private final BitSet allowedRegularDelCols;
        private final BitSet overwriteStaticComplexCols;
        private final BitSet overwriteRegularComplexCols;
        private final BitSet deletedStaticComplexCols;
        private final BitSet deletedRegularComplexCols;
        private final boolean checkColValueSize;
        private final boolean checkItemsPerCollection;
        private final boolean checkCollectionSize;
        private final int[] colEndScratch = new int[1];

        private RangeTrie<TrieTombstoneMarker> delBranch;
        boolean hasOtherTs;
        long minOtherTs = Long.MAX_VALUE;
        long maxOtherTs = Long.MIN_VALUE;
        boolean hasComplexDelTs;
        long minComplexDelTs = Long.MAX_VALUE;
        long maxComplexDelTs = Long.MIN_VALUE;
        long minDelLdt = Long.MAX_VALUE;
        long maxDelLdt = Long.MIN_VALUE;
        long minExpLdt = Long.MAX_VALUE;
        long maxExpLdt = Long.MIN_VALUE;
        int minSeenTtl = Integer.MAX_VALUE;
        int maxSeenTtl;
        boolean sawPartitionDel;
        boolean sawRowDel;
        boolean sawComplexDel;
        boolean sawAnyComplex;
        boolean sawAnyDeletion;
        boolean sawAnyExpiring;
        boolean sawNonExpiringLive;
        boolean sawRootMarker;
        boolean seenStaticRow;
        boolean seenStaticDeletion;
        boolean seenRegularRow;
        boolean sawRegularRowWithLiveness;
        int recomputedRows;
        int recomputedTombstones;
        int recomputedSimpleCells;
        long recomputedDataSize;
        boolean hasAnyContent;

        private byte[] singleRegularRowKey;
        private boolean currentRowIsStatic;
        private byte[] currentRowPrefix;
        private boolean currentRowHasLive;
        private byte[] currentComplexColPrefix;
        private ColumnMetadata currentComplexCol;
        private int currentComplexItems;
        private long currentComplexBytes;

        ValidationWalker(TableMetadata metadata,
                         TrieWriteTemplate template,
                         ClientState clientState,
                         SerializationHeader rawHeader,
                         ByteBuffer trieSlice,
                         TriePartitionUpdateSerializer.ContentSerDe contentSerDe,
                         ColumnMetadata[] localStaticsByIdx,
                         ColumnMetadata[] localRegularsByIdx,
                         CachedTemplateMasks masks)
        {
            this.metadata = metadata;
            this.template = template;
            this.clientState = clientState;
            this.rawHeader = rawHeader;
            this.trieSlice = trieSlice;
            this.contentSerDe = contentSerDe;
            this.localStaticsByIdx = localStaticsByIdx;
            this.localRegularsByIdx = localRegularsByIdx;
            this.allowedStaticCols = masks.allowedStaticCols;
            this.allowedRegularCols = masks.allowedRegularCols;
            this.allowedStaticDelCols = masks.allowedStaticDelCols;
            this.allowedRegularDelCols = masks.allowedRegularDelCols;
            this.overwriteStaticComplexCols = masks.overwriteStaticComplexCols;
            this.overwriteRegularComplexCols = masks.overwriteRegularComplexCols;
            this.deletedStaticComplexCols = masks.hasStaticComplex ? new BitSet(localStaticsByIdx.length) : null;
            this.deletedRegularComplexCols = masks.hasRegularComplex ? new BitSet(localRegularsByIdx.length) : null;
            this.checkColValueSize = Guardrails.columnValueSize.enabled(clientState);
            this.checkItemsPerCollection = Guardrails.itemsPerCollection.enabled(clientState);
            this.checkCollectionSize = Guardrails.collectionSize.enabled(clientState);
        }

        void validateDeletionBranch()
        {
            OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> rawTrie =
                OnDiskDeletionAwareTrie.open(trieSlice.duplicate(),
                                             contentSerDe,
                                             new TriePartitionUpdateSerializer.MarkerSerDe(rawHeader),
                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                             -1);
            delBranch = rawTrie.deletionBranchAtRoot();
            if (delBranch == null)
                return;

            TrieTombstoneMarker.Covering activeOpen = null;
            byte[] activeOpenPath = null;
            byte[] activeRowMarkerPath = null;
            boolean activeRowMarkerSawComplexDel = false;

            try (RangeCursor<TrieTombstoneMarker> cursor = delBranch.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    TrieTombstoneMarker marker = BasicCursor.content(cursor, pos);
                    if (marker != null)
                    {
                        boolean isReturn = Cursor.isOnReturnPath(pos);
                        byte[] keyBytes = Arrays.copyOf(path.keyBytes, path.keyPos);

                        if (marker.pointDeletion() != null)
                        {
                            if (isReturn)
                                throw new InvalidRequestException("Point deletion marker is not permitted on return path");
                            if (activeOpen != null || activeRowMarkerPath != null || marker.leftDeletion() != null || marker.rightDeletion() != null)
                                throw new InvalidRequestException("Nested or overlapping point deletion is not permitted");
                            TrieTombstoneMarker.Covering pt = marker.pointDeletion();
                            if (pt.deletionKind() != TrieTombstoneMarker.Kind.ROW)
                                throw new InvalidRequestException("Unsupported point deletion kind in client trie mutation: " + pt.deletionKind());
                            if (!template.isPointRowDelete() || sawRowDel)
                                throw new InvalidRequestException("Row deletion is not permitted by prepared template");
                            validateCanonicalClustering(metadata, keyBytes, keyBytes.length);
                            singleRegularRowKey = checkOrRecordRegularRowKey(singleRegularRowKey, keyBytes);
                            validateTimestampAndDeletionTime(pt.markedForDeleteAt(), pt.localDeletionTime());
                            hasOtherTs = true;
                            minOtherTs = Math.min(minOtherTs, pt.markedForDeleteAt());
                            maxOtherTs = Math.max(maxOtherTs, pt.markedForDeleteAt());
                            minDelLdt = Math.min(minDelLdt, pt.localDeletionTime());
                            maxDelLdt = Math.max(maxDelLdt, pt.localDeletionTime());
                            sawRowDel = true;
                            sawAnyDeletion = true;
                            hasAnyContent = true;
                            recomputedTombstones++;
                            recomputedDataSize += pt.dataSize();
                        }
                        else
                        {
                            TrieTombstoneMarker.Covering left = marker.leftDeletion();
                            TrieTombstoneMarker.Covering right = marker.rightDeletion();

                            if (left == null && right == null && marker.levelMarker() == TrieTombstoneMarker.LevelMarker.ROW)
                            {
                                if (activeOpen != null || template.isPartitionLevelDelete() || template.isPointRowDelete())
                                    throw new InvalidRequestException("ROW level marker is not permitted in this deletion context");
                                if (!isReturn)
                                {
                                    if (activeRowMarkerPath != null)
                                        throw new InvalidRequestException("Nested ROW level marker in trie deletion branch");
                                    if (TrieBackedPartition.isExactStaticClusteringPath(keyBytes, 0, keyBytes.length))
                                    {
                                        seenStaticDeletion = true;
                                    }
                                    else
                                    {
                                        validateCanonicalClustering(metadata, keyBytes, keyBytes.length);
                                        if (template.ckBindIndexes.length != metadata.clusteringColumns().size())
                                            throw new InvalidRequestException("Regular row deletion marker not permitted by prepared template");
                                        singleRegularRowKey = checkOrRecordRegularRowKey(singleRegularRowKey, keyBytes);
                                    }
                                    activeRowMarkerPath = keyBytes;
                                    activeRowMarkerSawComplexDel = false;
                                }
                                else
                                {
                                    if (activeRowMarkerPath == null || !Arrays.equals(keyBytes, activeRowMarkerPath))
                                        throw new InvalidRequestException("Mismatched ROW level marker closing boundary");
                                    if (!activeRowMarkerSawComplexDel)
                                        throw new InvalidRequestException("Empty ROW level marker without complex column deletion");
                                    activeRowMarkerPath = null;
                                    activeRowMarkerSawComplexDel = false;
                                }
                            }
                            else if (!isReturn)
                            {
                                if (activeOpen != null || left != null || right == null)
                                    throw new InvalidRequestException("Invalid or nested deletion opening boundary");

                                validateTimestampAndDeletionTime(right.markedForDeleteAt(), right.localDeletionTime());
                                TrieTombstoneMarker.Kind rk = right.deletionKind();
                                if (rk == TrieTombstoneMarker.Kind.PARTITION)
                                {
                                    if (activeRowMarkerPath != null || keyBytes.length != 0 || !template.isPartitionLevelDelete() || sawPartitionDel)
                                        throw new InvalidRequestException("Partition deletion is not permitted by prepared template");
                                    sawPartitionDel = true;
                                    recomputedTombstones++;
                                    recomputedDataSize += right.dataSize();
                                    hasOtherTs = true;
                                    minOtherTs = Math.min(minOtherTs, right.markedForDeleteAt());
                                    maxOtherTs = Math.max(maxOtherTs, right.markedForDeleteAt());
                                }
                                else if (rk == TrieTombstoneMarker.Kind.ROW)
                                {
                                    if (activeRowMarkerPath != null || !template.isPointRowDelete() || sawRowDel)
                                        throw new InvalidRequestException("Row deletion is not permitted by prepared template");
                                    validateCanonicalClustering(metadata, keyBytes, keyBytes.length);
                                    singleRegularRowKey = checkOrRecordRegularRowKey(singleRegularRowKey, keyBytes);
                                    sawRowDel = true;
                                    recomputedTombstones++;
                                    recomputedDataSize += right.dataSize();
                                    hasOtherTs = true;
                                    minOtherTs = Math.min(minOtherTs, right.markedForDeleteAt());
                                    maxOtherTs = Math.max(maxOtherTs, right.markedForDeleteAt());
                                }
                                else if (rk == TrieTombstoneMarker.Kind.COLUMN)
                                {
                                    if (template.isPartitionLevelDelete() || template.isPointRowDelete())
                                        throw new InvalidRequestException("Column deletion is not permitted by partition/row DELETE template");
                                    int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(keyBytes, keyBytes.length, metadata);
                                    if (rowEnd <= 0 || rowEnd >= keyBytes.length)
                                        throw new InvalidRequestException("Invalid complex column deletion path");
                                    if (activeRowMarkerPath == null
                                        || rowEnd != activeRowMarkerPath.length
                                        || !arraysPrefixEqual(keyBytes, keyBytes.length, activeRowMarkerPath))
                                    {
                                        throw new InvalidRequestException("Complex column deletion requires matching enclosing ROW level marker");
                                    }
                                    activeRowMarkerSawComplexDel = true;
                                    boolean isStatic = TrieBackedPartition.isExactStaticClusteringPath(keyBytes, 0, rowEnd);
                                    if (isStatic)
                                    {
                                        seenStaticDeletion = true;
                                    }
                                    else
                                    {
                                        byte[] rowPrefix = Arrays.copyOf(keyBytes, rowEnd);
                                        validateCanonicalClustering(metadata, rowPrefix, rowPrefix.length);
                                        singleRegularRowKey = checkOrRecordRegularRowKey(singleRegularRowKey, rowPrefix);
                                    }
                                    int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(keyBytes, rowEnd, keyBytes.length, colEndScratch);
                                    if (colEndScratch[0] != keyBytes.length)
                                        throw new InvalidRequestException("Trailing bytes on complex column deletion path");
                                    BitSet allowedDel = isStatic ? allowedStaticDelCols : allowedRegularDelCols;
                                    ColumnMetadata[] colsByIdx = isStatic ? localStaticsByIdx : localRegularsByIdx;
                                    if (colIdx < 0 || colIdx >= colsByIdx.length || !allowedDel.get(colIdx) || !colsByIdx[colIdx].isComplex())
                                        throw new InvalidRequestException("Complex column deletion not permitted by template for colIdx=" + colIdx);
                                    ColumnMetadata col = colsByIdx[colIdx];
                                    if (!rawHeader.columns().contains(col))
                                        throw new InvalidRequestException("Complex deletion column missing from SerializationHeader: " + col.name);
                                    BitSet deletedComplex = isStatic ? deletedStaticComplexCols : deletedRegularComplexCols;
                                    deletedComplex.set(colIdx);
                                    sawComplexDel = true;
                                    // Match TriePartitionUpdate: column deletions do not increment row-level tombstoneCount.
                                    recomputedDataSize += right.dataSize();
                                    if (template.statementKind == TrieWriteTemplate.KIND_DELETE)
                                    {
                                        hasOtherTs = true;
                                        minOtherTs = Math.min(minOtherTs, right.markedForDeleteAt());
                                        maxOtherTs = Math.max(maxOtherTs, right.markedForDeleteAt());
                                    }
                                    else
                                    {
                                        hasComplexDelTs = true;
                                        minComplexDelTs = Math.min(minComplexDelTs, right.markedForDeleteAt());
                                        maxComplexDelTs = Math.max(maxComplexDelTs, right.markedForDeleteAt());
                                    }
                                }
                                else
                                {
                                    throw new InvalidRequestException("Range deletions are not supported in TRIE_MUTATION");
                                }

                                minDelLdt = Math.min(minDelLdt, right.localDeletionTime());
                                maxDelLdt = Math.max(maxDelLdt, right.localDeletionTime());
                                sawAnyDeletion = true;
                                hasAnyContent = true;
                                activeOpen = right;
                                activeOpenPath = keyBytes;
                            }
                            else
                            {
                                if (activeOpen == null || left == null || activeOpen.deletionKind() != left.deletionKind()
                                    || !Objects.equals(activeOpen, left) || right != null
                                    || activeOpenPath == null || !Arrays.equals(keyBytes, activeOpenPath))
                                {
                                    throw new InvalidRequestException("Mismatched deletion closing boundary");
                                }
                                activeOpen = null;
                                activeOpenPath = null;
                            }
                        }
                    }

                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    advancePath(path, pos, next);
                    pos = next;
                }
            }
            catch (InvalidRequestException e)
            {
                throw e;
            }
            catch (Exception e)
            {
                throw new InvalidRequestException("Malformed trie deletion branch: " + e.getMessage());
            }

            if (activeOpen != null || activeRowMarkerPath != null)
                throw new InvalidRequestException("Unclosed deletion boundary in trie deletion branch");
        }

        @Override
        public void visit(byte[] keyBytes, int keyLen, Object content)
        {
            if (keyLen == 0)
            {
                if (content != TrieBackedPartition.PARTITION_MARKER)
                    throw new InvalidRequestException("Root node of trie partition update must hold PARTITION_MARKER");
                sawRootMarker = true;
                return;
            }

            if (content instanceof LivenessInfo)
            {
                guardFinishedComplex();
                currentComplexColPrefix = null;
                currentComplexCol = null;
                currentComplexItems = 0;
                currentComplexBytes = 0L;

                if (template.isPartitionLevelDelete() || template.isPointRowDelete())
                    throw new InvalidRequestException("Row data is not permitted by partition/row DELETE template");

                if (currentRowPrefix != null && currentRowHasLive)
                    recomputedRows++;
                byte[] rowKey = Arrays.copyOf(keyBytes, keyLen);
                currentRowPrefix = rowKey;
                currentRowIsStatic = TrieBackedPartition.isExactStaticClusteringPath(rowKey, 0, keyLen);
                currentRowHasLive = false;

                if (currentRowIsStatic)
                {
                    if (seenStaticRow)
                        throw new InvalidRequestException("Duplicate static row in trie partition update");
                    seenStaticRow = true;
                }
                else
                {
                    if (seenRegularRow)
                        throw new InvalidRequestException("Multiple regular rows in single TRIE_MUTATION entry");
                    seenRegularRow = true;
                    validateCanonicalClustering(metadata, rowKey, keyLen);
                    if (template.ckBindIndexes.length != metadata.clusteringColumns().size())
                        throw new InvalidRequestException("Regular row not permitted by prepared template");
                    singleRegularRowKey = checkOrRecordRegularRowKey(singleRegularRowKey, rowKey);
                }

                LivenessInfo li = (LivenessInfo) content;
                if (li != LivenessInfo.EMPTY)
                {
                    if (currentRowIsStatic)
                        throw new InvalidRequestException("Static row cannot carry non-empty primary key liveness");
                    if (template.statementKind != TrieWriteTemplate.KIND_INSERT)
                        throw new InvalidRequestException("Non-empty primary key liveness is only valid on INSERT templates");
                    validateTimestamp(li.timestamp());
                    if (delBranch != null)
                        checkNotShadowed(delBranch, rowKey, keyLen, li.timestamp());
                    hasOtherTs = true;
                    minOtherTs = Math.min(minOtherTs, li.timestamp());
                    maxOtherTs = Math.max(maxOtherTs, li.timestamp());
                    if (li.isExpiring())
                    {
                        validateTtl(li.ttl(), metadata, template.ttlBindIndex < 0);
                        validateDeletionTime(li.localExpirationTime());
                        minSeenTtl = Math.min(minSeenTtl, li.ttl());
                        maxSeenTtl = Math.max(maxSeenTtl, li.ttl());
                        minExpLdt = Math.min(minExpLdt, li.localExpirationTime());
                        maxExpLdt = Math.max(maxExpLdt, li.localExpirationTime());
                        sawAnyExpiring = true;
                    }
                    else
                    {
                        sawNonExpiringLive = true;
                    }
                    sawRegularRowWithLiveness = true;
                    currentRowHasLive = true;
                    hasAnyContent = true;
                    recomputedDataSize += li.dataSize();
                }
                return;
            }

            if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                guardFinishedComplex();
                currentComplexItems = 0;
                currentComplexBytes = 0L;

                if (currentRowPrefix == null || keyLen <= currentRowPrefix.length
                    || !arraysPrefixEqual(keyBytes, keyLen, currentRowPrefix))
                {
                    throw new InvalidRequestException("COMPLEX_COLUMN_MARKER outside row scope");
                }
                int rowEnd = currentRowPrefix.length;
                int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(keyBytes, rowEnd, keyLen, colEndScratch);
                if (colEndScratch[0] != keyLen)
                    throw new InvalidRequestException("Trailing bytes on COMPLEX_COLUMN_MARKER path");
                ColumnMetadata[] colsByIdx = currentRowIsStatic ? localStaticsByIdx : localRegularsByIdx;
                BitSet allowed = currentRowIsStatic ? allowedStaticCols : allowedRegularCols;
                if (colIdx < 0 || colIdx >= colsByIdx.length || !allowed.get(colIdx) || !colsByIdx[colIdx].isComplex())
                    throw new InvalidRequestException("Complex column not permitted by template: colIdx=" + colIdx);
                ColumnMetadata col = colsByIdx[colIdx];
                if (!rawHeader.columns().contains(col))
                    throw new InvalidRequestException("Complex column missing from SerializationHeader: " + col.name);
                BitSet overwriteComplex = currentRowIsStatic ? overwriteStaticComplexCols : overwriteRegularComplexCols;
                BitSet deletedComplex = currentRowIsStatic ? deletedStaticComplexCols : deletedRegularComplexCols;
                if (overwriteComplex.get(colIdx) && (deletedComplex == null || !deletedComplex.get(colIdx)))
                    throw new InvalidRequestException("Complex column overwrite missing required column deletion: " + col.name);
                sawAnyComplex = true;
                currentComplexColPrefix = Arrays.copyOf(keyBytes, keyLen);
                currentComplexCol = col;
                return;
            }

            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                if (currentRowPrefix == null || keyLen <= currentRowPrefix.length
                    || !arraysPrefixEqual(keyBytes, keyLen, currentRowPrefix))
                {
                    throw new InvalidRequestException("Cell outside row scope");
                }
                int rowEnd = currentRowPrefix.length;
                int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(keyBytes, rowEnd, keyLen, colEndScratch);
                ColumnMetadata[] colsByIdx = currentRowIsStatic ? localStaticsByIdx : localRegularsByIdx;
                BitSet allowed = currentRowIsStatic ? allowedStaticCols : allowedRegularCols;
                if (colIdx < 0 || colIdx >= colsByIdx.length || !allowed.get(colIdx))
                    throw new InvalidRequestException("Column not permitted by prepared template: colIdx=" + colIdx);

                ColumnMetadata col = colsByIdx[colIdx];
                if (!rawHeader.columns().contains(col))
                    throw new InvalidRequestException("Cell column missing from SerializationHeader: " + col.name);

                ByteBuffer valBuf = cell.buffer();
                if (col.isSimple())
                {
                    recomputedSimpleCells++;
                    guardFinishedComplex();
                    currentComplexColPrefix = null;
                    currentComplexCol = null;
                    currentComplexItems = 0;
                    currentComplexBytes = 0L;

                    if (colEndScratch[0] != keyLen)
                        throw new InvalidRequestException("Simple column cell cannot carry a cell path: " + col.name);
                    if (cell.isTombstone())
                    {
                        if (valBuf.hasRemaining())
                            throw new InvalidRequestException("Tombstone cell must have empty value");
                    }
                    else
                    {
                        if (template.statementKind == TrieWriteTemplate.KIND_DELETE)
                            throw new InvalidRequestException("Live cell not permitted by DELETE template");
                        validateCellValue(col.type, valBuf);
                        if (checkColValueSize)
                            Guardrails.columnValueSize.guard(valBuf.remaining(), col.name.toString(), false, clientState);
                        if (col.type.isCollection())
                        {
                            if (checkItemsPerCollection)
                            {
                                int itemCount = valBuf.remaining() >= 4 ? valBuf.getInt(valBuf.position()) : 0;
                                Guardrails.itemsPerCollection.guard(itemCount, col.name.toString(), false, clientState);
                            }
                            if (checkCollectionSize)
                                Guardrails.collectionSize.guard(cell.dataSize(), col.name.toString(), false, clientState);
                        }
                    }
                }
                else
                {
                    if (colEndScratch[0] >= keyLen)
                        throw new InvalidRequestException("Complex column cell missing cell path: " + col.name);
                    if (template.statementKind == TrieWriteTemplate.KIND_DELETE)
                        throw new InvalidRequestException("Complex element cell not permitted by DELETE template");
                    if (currentComplexColPrefix == null || currentComplexCol != col
                        || colEndScratch[0] != currentComplexColPrefix.length
                        || !arraysPrefixEqual(keyBytes, keyLen, currentComplexColPrefix))
                    {
                        throw new InvalidRequestException("Complex cell missing preceding COMPLEX_COLUMN_MARKER: " + col.name);
                    }
                    byte[] cellPathBytes = Arrays.copyOfRange(keyBytes, colEndScratch[0], keyLen);
                    CellPath validatedPath = validateComplexCell(col, cellPathBytes, cell, valBuf);
                    if (checkColValueSize)
                    {
                        Guardrails.columnValueSize.guard(validatedPath.dataSize(), col.name.toString(), false, clientState);
                        if (!cell.isTombstone())
                            Guardrails.columnValueSize.guard(valBuf.remaining(), col.name.toString(), false, clientState);
                    }
                    currentComplexItems++;
                    currentComplexBytes += cell.dataSize() + validatedPath.dataSize();
                }

                validateTimestamp(cell.timestamp());
                if (delBranch != null)
                    checkNotShadowed(delBranch, keyBytes, keyLen, cell.timestamp());
                hasOtherTs = true;
                minOtherTs = Math.min(minOtherTs, cell.timestamp());
                maxOtherTs = Math.max(maxOtherTs, cell.timestamp());
                if (cell.isTombstone())
                {
                    validateDeletionTime(cell.localDeletionTime());
                    minDelLdt = Math.min(minDelLdt, cell.localDeletionTime());
                    maxDelLdt = Math.max(maxDelLdt, cell.localDeletionTime());
                    sawAnyDeletion = true;
                }
                else if (cell.isExpiring())
                {
                    validateTtl(cell.ttl(), metadata, template.ttlBindIndex < 0);
                    validateDeletionTime(cell.localDeletionTime());
                    minSeenTtl = Math.min(minSeenTtl, cell.ttl());
                    maxSeenTtl = Math.max(maxSeenTtl, cell.ttl());
                    minExpLdt = Math.min(minExpLdt, cell.localDeletionTime());
                    maxExpLdt = Math.max(maxExpLdt, cell.localDeletionTime());
                    sawAnyExpiring = true;
                }
                else
                {
                    sawNonExpiringLive = true;
                }
                currentRowHasLive = true;
                hasAnyContent = true;
                recomputedDataSize += cell.dataSize();
                return;
            }

            throw new InvalidRequestException("Unexpected content type in trie partition update: " + content.getClass().getSimpleName());
        }

        void finish()
        {
            guardFinishedComplex();
            if (currentRowPrefix != null && currentRowHasLive)
                recomputedRows++;
            if (!sawRootMarker)
                throw new InvalidRequestException("Trie partition update missing root PARTITION_MARKER");

            // Statement-specific structural completeness checks.
            if (template.statementKind == TrieWriteTemplate.KIND_INSERT && !sawRegularRowWithLiveness)
                throw new InvalidRequestException("INSERT trie mutation requires a regular row with primary key liveness");
            if (template.isPartitionLevelDelete() && !sawPartitionDel)
                throw new InvalidRequestException("Partition DELETE template requires a partition deletion");
            if (template.isPointRowDelete() && !sawRowDel)
                throw new InvalidRequestException("Row DELETE template requires a row deletion");
        }

        private void guardFinishedComplex()
        {
            if (currentComplexCol != null && currentComplexItems > 0 && currentComplexCol.type.isCollection())
            {
                if (checkItemsPerCollection)
                    Guardrails.itemsPerCollection.guard(currentComplexItems, currentComplexCol.name.toString(), false, clientState);
                if (checkCollectionSize)
                    Guardrails.collectionSize.guard(currentComplexBytes, currentComplexCol.name.toString(), false, clientState);
            }
        }
    }

    private static byte[] checkOrRecordRegularRowKey(@Nullable byte[] existing, byte[] candidate)
    {
        if (existing == null)
            return candidate;
        if (!Arrays.equals(existing, candidate))
            throw new InvalidRequestException("TRIE_MUTATION entry targets multiple clustering keys");
        return existing;
    }

    private static void validateTimestamp(long ts)
    {
        if (ts == Long.MIN_VALUE || ts == LivenessInfo.NO_TIMESTAMP)
            throw new InvalidRequestException("Invalid sentinel timestamp in trie mutation: " + ts);
    }

    private static void validateDeletionTime(long ldt)
    {
        if (ldt < 0 || ldt > CellData.getVersionedMaxDeletiontionTime())
            throw new InvalidRequestException("localDeletionTime out of bounds: " + ldt);
    }

    private static void validateTimestampAndDeletionTime(long ts, long ldt)
    {
        validateTimestamp(ts);
        validateDeletionTime(ldt);
    }

    private static void verifyColumnIndexes(Columns headerCols,
                                            int[] indexes,
                                            Object2IntHashMap<ColumnIdentifier> localIds,
                                            String kind)
    {
        int i = 0;
        for (ColumnMetadata col : headerCols)
        {
            int expected = localIds.getValue(col.name);
            if (expected < 0 || expected != indexes[i++])
                throw new InvalidRequestException("Mismatched " + kind + " column index for " + col.name);
        }
    }

    private static ColumnMetadata[] toColumnArray(Columns cols)
    {
        ColumnMetadata[] arr = new ColumnMetadata[cols.size()];
        int i = 0;
        for (ColumnMetadata c : cols)
            arr[i++] = c;
        return arr;
    }

    private static void validateCanonicalClustering(TableMetadata metadata, byte[] ckBytes, int ckLen)
    {
        if (ckLen > MAX_CLUSTERING_BYTES)
            throw new InvalidRequestException("Clustering key exceeds 64 KiB limit: " + ckLen);
        if (metadata.comparator.size() == 0)
        {
            int emptyByte = ClusteringPrefix.Kind.CLUSTERING.asByteComparableValue(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            if (ckLen == 1 && (ckBytes[0] & 0xFF) == emptyByte)
                return;
            throw new InvalidRequestException("Non-empty clustering path on table without clustering columns");
        }
        Clustering<?> ck;
        try
        {
            ck = metadata.comparator.clusteringFromByteComparable(
                ByteBufferAccessor.instance,
                v -> ByteSource.preencoded(ckBytes, 0, ckLen),
                TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            metadata.comparator.validate(ck);
        }
        catch (Exception e)
        {
            throw new InvalidRequestException("Invalid clustering key encoding: " + e.getMessage());
        }
        if (ck.size() != metadata.comparator.size())
            throw new InvalidRequestException("Clustering key expected " + metadata.comparator.size() + " components, got " + ck.size());
        for (int i = 0; i < ck.size(); i++)
        {
            ByteBuffer comp = ck.bufferAt(i);
            if (comp == null)
                throw new InvalidRequestException("Null clustering component at index " + i);
            if (comp.remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
                throw new InvalidRequestException("Clustering component " + i + " exceeds 64 KiB limit");
            if (comp.remaining() == 0 && metadata.comparator.subtype(i).isEmptyValueMeaningless())
                throw new InvalidRequestException("Empty value not allowed for clustering component " + i);
        }
        if (!matchesOss50(metadata.comparator.asByteComparable(ck), ckBytes, ckLen))
            throw new InvalidRequestException("Non-canonical OSS50 clustering key encoding");
    }

    private static boolean matchesOss50(ByteComparable bc, byte[] expected, int expectedLen)
    {
        ByteSource bs = bc.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        int idx = 0;
        int b;
        while ((b = bs.next()) != ByteSource.END_OF_STREAM)
        {
            if (idx >= expectedLen || (expected[idx] & 0xFF) != b)
                return false;
            idx++;
        }
        return idx == expectedLen;
    }

    private static CellPath validateComplexCell(ColumnMetadata col, byte[] cellPathBytes, CellData<?, ?> cell, ByteBuffer valBuf)
    {
        CellPath cellPath;
        try
        {
            cellPath = TrieBackedRow.cellPath(col, ByteSource.peekable(ByteSource.preencoded(cellPathBytes, 0, cellPathBytes.length)));
            if (cellPath == null || cellPath.size() != 1)
                throw new InvalidRequestException("Complex cell path must have exactly 1 element for " + col.name);
            AbstractType<?> t = col.type;
            if (t instanceof MapType)
                ((MapType<?, ?>) t).getKeysType().validate(cellPath.get(0));
            else if (t instanceof SetType)
                ((SetType<?>) t).getElementsType().validate(cellPath.get(0));
            else if (t instanceof ListType)
                TimeUUIDType.instance.validate(cellPath.get(0));
            else if (t instanceof UserType)
                ShortType.instance.validate(cellPath.get(0));
            else
                throw new InvalidRequestException("Unsupported complex column type: " + t);
        }
        catch (InvalidRequestException e)
        {
            throw e;
        }
        catch (Exception e)
        {
            throw new InvalidRequestException("Invalid complex cell path for " + col.name + ": " + e.getMessage());
        }

        // Canonical OSS50 round-trip check on cellPath.
        if (!matchesOss50(v -> TrieBackedRow.cellPathKey(col, cellPath, v), cellPathBytes, cellPathBytes.length))
            throw new InvalidRequestException("Non-canonical OSS50 complex cell path for " + col.name);

        AbstractType<?> t = col.type;
        if (t instanceof SetType)
        {
            if (valBuf.hasRemaining())
                throw new InvalidRequestException("Set element cell must have empty value: " + col.name);
        }
        else if (t instanceof MapType)
        {
            if (!cell.isTombstone())
                validateCellValue(((MapType<?, ?>) t).getValuesType(), valBuf);
            else if (valBuf.hasRemaining())
                throw new InvalidRequestException("Map element tombstone must have empty value");
        }
        else if (t instanceof ListType)
        {
            TimeUUIDType.instance.validate(cellPath.get(0));
            if (!cell.isTombstone())
                validateCellValue(((ListType<?>) t).getElementsType(), valBuf);
            else if (valBuf.hasRemaining())
                throw new InvalidRequestException("List element tombstone must have empty value");
        }
        else if (t instanceof UserType)
        {
            UserType ut = (UserType) t;
            short fieldIdx = ByteBufferUtil.toShort(cellPath.get(0));
            if (fieldIdx < 0 || fieldIdx >= ut.size())
                throw new InvalidRequestException("UDT field index out of bounds: " + fieldIdx);
            if (!cell.isTombstone())
                validateCellValue(ut.fieldType(fieldIdx), valBuf);
            else if (valBuf.hasRemaining())
                throw new InvalidRequestException("UDT field tombstone must have empty value");
        }
        else
        {
            throw new InvalidRequestException("Unsupported complex column type: " + t);
        }
        return cellPath;
    }

    private static void validateCellValue(AbstractType<?> type, ByteBuffer valBuf)
    {
        try
        {
            type.validate(valBuf);
        }
        catch (MarshalException e)
        {
            throw new InvalidRequestException("Invalid cell value bytes for type " + type + ": " + e.getMessage());
        }
    }

    private static void validateTtl(int ttl, TableMetadata metadata, boolean isDefaultTtl)
    {
        if (ttl < 0 || ttl > Attributes.MAX_TTL)
            throw new InvalidRequestException("TTL out of bounds: " + ttl);
        if (ttl > 0)
            ExpirationDateOverflowHandling.maybeApplyExpirationDateOverflowPolicy(metadata, ttl, isDefaultTtl);
    }

    private static void checkNotShadowed(@Nullable RangeTrie<TrieTombstoneMarker> delBranch, byte[] keyBytes, int keyLen, long liveTs)
    {
        if (delBranch == null)
            return;
        TrieTombstoneMarker state = delBranch.applicableRange(v -> ByteSource.preencoded(keyBytes, 0, keyLen));
        TrieTombstoneMarker.Covering cov = state != null ? state.applicableToPointForward() : null;
        if (cov != null && cov.markedForDeleteAt() >= liveTs)
            throw new InvalidRequestException("Live entry at timestamp " + liveTs + " is shadowed by update's own deletion at " + cov.markedForDeleteAt());
    }

    private static boolean arraysPrefixEqual(byte[] full, int fullLen, byte[] prefix)
    {
        if (fullLen < prefix.length)
            return false;
        for (int i = 0; i < prefix.length; i++)
        {
            if (full[i] != prefix[i])
                return false;
        }
        return true;
    }

    private static void advancePath(TriePathReconstructor path, long prevPos, long nextPos)
    {
        int nextDepth = Cursor.depth(nextPos);
        if (nextDepth <= 0)
        {
            path.keyPos = 0;
            return;
        }
        int prevDepth = Cursor.depth(prevPos);
        if (nextDepth > prevDepth)
        {
            if (path.keyPos < nextDepth - 1)
                path.keyPos = nextDepth - 1;
            path.addPathByte(Cursor.incomingTransition(nextPos));
        }
        else
        {
            path.keyPos = nextDepth - 1;
            path.addPathByte(Cursor.incomingTransition(nextPos));
        }
    }
}
