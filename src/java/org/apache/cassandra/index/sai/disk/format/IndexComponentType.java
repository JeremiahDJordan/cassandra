/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.disk.format;

import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * This is a definitive list of all the on-disk components for all versions
 */
public enum IndexComponentType
{
    /**
     * Stores per-index metadata.
     *
     * V1
     */
    META("Meta"),
    /**
     * KDTree written by {@code BKDWriter} indexes mappings of term to one or more segment row IDs
     * (segment row ID = SSTable row ID - segment row ID offset).
     *
     * V1
     */
    KD_TREE("KDTree"),
    KD_TREE_POSTING_LISTS("KDTreePostingLists"),

    /**
     * Block balanced tree of the numeric indexes written by Apache Cassandra 5.0 (see
     * {@link org.apache.cassandra.index.sai.disk.apache.ApacheOnDiskFormat}). Its postings are in
     * {@link #POSTING_LISTS}. Read-only.
     */
    BALANCED_TREE("BalancedTree"),

    /**
     * Vector index components
     */
    VECTOR("Vector"),
    PQ("PQ"),

    /**
     * Term dictionary written by {@code TrieTermsDictionaryWriter} stores mappings of term and
     * file pointer to posting block on posting file.
     *
     * V1
     */
    TERMS_DATA("TermsData"),
    /**
     * Stores postings written by {@code PostingsWriter}
     *
     * V1
     */
    POSTING_LISTS("PostingLists"),
    /**
     * Stores optional LEB128 delta-encoded token positions for format JA external and multi-occurrence inline lists.
     * <p>
     * V10
     */
    POSTING_POSITIONS("PostingPositions"),
    /**
     * Stores per-4-KiB-page CRC32C checksums for format JA {@code TERMS_DATA}, {@code POSTING_LISTS},
     * and optional {@code POSTING_POSITIONS} and {@code DOC_LENGTHS}.
     * <p>
     * V10
     */
    PAGE_CHECKSUMS("PageChecksums"),

    /**
     * If present indicates that the column index build completed successfully
     *
     * V1
     */
    COLUMN_COMPLETION_MARKER("ColumnComplete"),

    // per-sstable components
    /**
     * Partition key token value for rows including row tombstone and static row. (access key is rowId)
     *
     * V1 V2
     */
    TOKEN_VALUES("TokenValues"),
    /**
     * Partition key offset in sstable data file for rows including row tombstone and static row. (access key is
     * rowId)
     *
     * V1
     */
    OFFSETS_VALUES("OffsetsValues"),
    /**
     * An on-disk trie containing the primary keys used for looking up the rowId from a partition key
     *
     * V2
     */
    PRIMARY_KEY_TRIE("PrimaryKeyTrie"),
    /**
     * Prefix-compressed blocks of primary keys used for rowId to partition key lookups
     *
     * V2
     */
    PRIMARY_KEY_BLOCKS("PrimaryKeyBlocks"),
    /**
     * Encoded sequence of offsets to primary key blocks
     *
     * V2
     */
    PRIMARY_KEY_BLOCK_OFFSETS("PrimaryKeyBlockOffsets"),
    /**
     * Stores per-sstable metadata.
     *
     * V1
     */
    GROUP_META("GroupMeta"),
    /**
     * Stores per-4-KiB-page CRC32C checksums of the other per-sstable components, except for {@link #GROUP_META}.
     * <p>
     * V10
     */
    GROUP_PAGE_CHECKSUMS("GroupPageChecksums"),
    /**
     * If present indicates that the per-sstable index build completed successfully
     *
     * V1 V2
     */
    GROUP_COMPLETION_MARKER("GroupComplete"),
    
    /**
     * Stores document length information for BM25 scoring
     */
    DOC_LENGTHS("DocLengths"),

    /**
     * An on-disk block packed index mapping rowIds to token values.
     * <p>
     * V9
     */
    ROW_TO_TOKEN("RowToToken"),

    /**
     * An on-disk block packed index mapping rowIds to partitionIds.
     * <p>
     * V9
     */
    ROW_TO_PARTITION("RowToPartition"),

    /**
     * An on-disk block packed index mapping partitionIds to the number of rows for the partition.
     * <p>
     * V9
     */
    PARTITION_TO_SIZE("PartitionToSize"),

    /**
     * An on-disk block packed index mapping partitionIds to token values.
     * <p>
     * V10
     */
    PARTITION_TO_TOKEN("PartitionToToken"),

    /**
     * An on-disk monotonic block packed index mapping partitionIds to their first rowId.
     * <p>
     * V10
     */
    PARTITION_TO_START_ROW("PartitionToStartRow"),

    /**
     * Prefix-compressed blocks of partition keys used for rowId to partition key lookups
     * <p>
     * V9
     */
    PARTITION_KEY_BLOCKS("PKBlocks"),
    /**
     * Encoded sequence of offsets to partition key blocks
     * <p>
     * V9
     */
    PARTITION_KEY_BLOCK_OFFSETS("PKBlockOffsets"),
    /**
     * Prefix-compressed blocks of clustering keys used for rowId to clustering key lookups
     * <p>
     * V9
     */
    CLUSTERING_KEY_BLOCKS("CKBlocks"),
    /**
     * Encoded sequence of offsets to clustering key blocks
     * <p>
     * V9
     */
    CLUSTERING_KEY_BLOCK_OFFSETS("CKBlockOffsets"),

    // per-index components of a JSON index, which also has COLUMN_COMPLETION_MARKER
    /**
     * Blocks of keys with their rows, or where these are.
     */
    JSON_KEYS("Keys"),
    /**
     * The longer lists of rows.
     */
    JSON_ROWS("Rows"),
    /**
     * For each path in most rows the rank of the value of each row, and for others where their values are.
     */
    JSON_RANKS("Ranks"),
    /**
     * The primary key of each row.
     */
    JSON_ROW_KEYS("RowKeys"),
    /**
     * Of the words of the analyzed paths: their rows.
     */
    JSON_TEXT_ROWS("TextRows"),
    /**
     * The positions of the words in the texts, if an analyzed path keeps them.
     */
    JSON_TEXT_POSITIONS("TextPositions"),
    JSON_TEXT_WORDS("TextWords"),
    JSON_TEXT_LENGTHS("TextLengths"),
    JSON_TEXT_STARTS("TextStarts"),
    JSON_TEXT_BITS("TextBits"),
    /**
     * What each search needs of the others, with a trie that is read here and there.
     */
    JSON_META("JsonMeta");

    public final String representation;

    IndexComponentType(String representation)
    {
        this.representation = representation;
    }

    static final Map<String, IndexComponentType> byRepresentation = new HashMap<>();
    static
    {
        for (IndexComponentType component : values())
            byRepresentation.put(component.representation, component);
    }

    public static @Nullable IndexComponentType fromRepresentation(String representation)
    {
        return byRepresentation.get(representation);
    }
}
