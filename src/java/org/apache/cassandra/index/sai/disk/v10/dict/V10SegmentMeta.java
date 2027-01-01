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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Segment-level structural metadata for SAI format JA stored inside {@code META}
 * ({@code SegmentMetadata.ComponentMetadata.attributes}) rather than a separate on-disk footer.
 */
public final class V10SegmentMeta
{
    private static final String ATTR_NUMERIC = "numeric";
    private static final String ATTR_FIXED_LEN = "fixed_len";
    private static final String ATTR_BLOCKS_END = "blocks_end";
    private static final String ATTR_LAST_BLOCK_START = "last_block_start";
    private static final String ATTR_TRIE_ROOT = "trie_root";
    private static final String ATTR_FILTER_START = "filter_start";
    private static final String ATTR_FILTER_BLOCKS = "filter_blocks";
    private static final String ATTR_AUX_DIR_START = "aux_dir_start";
    private static final String ATTR_NUM_BLOCKS = "num_blocks";
    private static final String ATTR_TERM_COUNT = "term_count";
    private static final String ATTR_POSTING_COUNT = "posting_count";
    public static final String ATTR_HAS_EXT_POSITIONS = "has_ext_positions";
    public static final String ATTR_TRUNC_PREFIX_BYTES = "trunc_prefix_bytes";
    private static final String ATTR_TRUNC_ROWS_START = "trunc_rows_start";
    private static final String ATTR_TRUNC_ROWS_FOOTER = "trunc_rows_footer";
    private static final String ATTR_TRUNC_ROWS_COUNT = "trunc_rows_count";
    private static final String ATTR_TRUNC_ROWS_DIR_LEN = "trunc_rows_dir_len";
    private static final String ATTR_TRUNC_ROWS_FREQS = "trunc_rows_freqs";
    private static final String ATTR_COMP_PREFIX = "comp.";

    public final boolean isNumeric;
    public final int fixedValueLength;
    public final long blocksStart;
    public final long blocksEnd;
    public final long lastBlockStart;
    public final long trieRoot;
    public final long filterStart;
    public final int filterBlockCount;
    public final long auxDirStart;
    public final long dataEnd;
    public final int numBlocks;
    public final long termCount;
    public final long postingCount;
    public final boolean hasExternalPositions;
    public final int truncatedPrefixBytes;
    public final long truncatedRowsStart;
    public final long truncatedRowsFooter;
    public final int truncatedRowsCount;
    public final int truncatedRowsDirLen;
    public final boolean truncatedRowsHasFreqs;
    @Nullable
    public final CompressionParams compression;

    public V10SegmentMeta(boolean isNumeric,
                          int fixedValueLength,
                          long blocksStart,
                          long blocksEnd,
                          long lastBlockStart,
                          long trieRoot,
                          long filterStart,
                          int filterBlockCount,
                          long auxDirStart,
                          long dataEnd,
                          int numBlocks,
                          long termCount,
                          long postingCount,
                          @Nullable CompressionParams compression)
    {
        this(isNumeric, fixedValueLength, blocksStart, blocksEnd, lastBlockStart, trieRoot,
             filterStart, filterBlockCount, auxDirStart, dataEnd, numBlocks, termCount,
             postingCount, false, compression);
    }

    public V10SegmentMeta(boolean isNumeric,
                          int fixedValueLength,
                          long blocksStart,
                          long blocksEnd,
                          long lastBlockStart,
                          long trieRoot,
                          long filterStart,
                          int filterBlockCount,
                          long auxDirStart,
                          long dataEnd,
                          int numBlocks,
                          long termCount,
                          long postingCount,
                          boolean hasExternalPositions,
                          @Nullable CompressionParams compression)
    {
        this(isNumeric, fixedValueLength, blocksStart, blocksEnd, lastBlockStart, trieRoot,
             filterStart, filterBlockCount, auxDirStart, dataEnd, numBlocks, termCount,
             postingCount, hasExternalPositions, 0, -1L, -1L, 0, 0, false, compression);
    }

    public V10SegmentMeta(boolean isNumeric,
                          int fixedValueLength,
                          long blocksStart,
                          long blocksEnd,
                          long lastBlockStart,
                          long trieRoot,
                          long filterStart,
                          int filterBlockCount,
                          long auxDirStart,
                          long dataEnd,
                          int numBlocks,
                          long termCount,
                          long postingCount,
                          boolean hasExternalPositions,
                          int truncatedPrefixBytes,
                          long truncatedRowsStart,
                          long truncatedRowsFooter,
                          int truncatedRowsCount,
                          int truncatedRowsDirLen,
                          boolean truncatedRowsHasFreqs,
                          @Nullable CompressionParams compression)
    {
        this.isNumeric = isNumeric;
        this.fixedValueLength = fixedValueLength;
        this.blocksStart = blocksStart;
        this.blocksEnd = blocksEnd;
        this.lastBlockStart = lastBlockStart;
        this.trieRoot = trieRoot;
        this.filterStart = filterStart;
        this.filterBlockCount = filterBlockCount;
        this.auxDirStart = auxDirStart;
        this.dataEnd = dataEnd;
        this.numBlocks = numBlocks;
        this.termCount = termCount;
        this.postingCount = postingCount;
        this.hasExternalPositions = hasExternalPositions;
        this.truncatedPrefixBytes = truncatedPrefixBytes;
        this.truncatedRowsStart = truncatedRowsStart;
        this.truncatedRowsFooter = truncatedRowsFooter;
        this.truncatedRowsCount = truncatedRowsCount;
        this.truncatedRowsDirLen = truncatedRowsDirLen;
        this.truncatedRowsHasFreqs = truncatedRowsHasFreqs;
        this.compression = compression;
    }

    /**
     * @return the number of terms of a segment, without its dictionary being opened
     */
    public static long termCount(SegmentMetadata.ComponentMetadata termsMeta)
    {
        return Long.parseLong(termsMeta.attributes.get(ATTR_TERM_COUNT));
    }

    /**
     * @return whether the segment contains prefix-truncated literal terms, without opening its dictionary
     */
    public static boolean hasTruncatedTerms(@Nullable SegmentMetadata.ComponentMetadata termsMeta)
    {
        return termsMeta != null && termsMeta.attributes != null && termsMeta.attributes.containsKey(ATTR_TRUNC_PREFIX_BYTES);
    }

    /**
     * @return the prefix cut length of a segment with truncated terms, or 0 if none, without opening its dictionary
     */
    public static int truncatedPrefixBytes(@Nullable SegmentMetadata.ComponentMetadata termsMeta)
    {
        if (termsMeta == null || termsMeta.attributes == null)
            return 0;
        String value = termsMeta.attributes.get(ATTR_TRUNC_PREFIX_BYTES);
        return value == null ? 0 : Integer.parseInt(value);
    }

    /**
     * @return the number of rows with truncated terms, without opening the dictionary of the segment
     */
    public static int truncatedRowsCount(@Nullable SegmentMetadata.ComponentMetadata termsMeta)
    {
        return hasTruncatedTerms(termsMeta) ? Integer.parseInt(termsMeta.attributes.get(ATTR_TRUNC_ROWS_COUNT)) : 0;
    }

    public boolean hasTruncatedTerms()
    {
        return truncatedPrefixBytes > 0;
    }

    public boolean hasAuxPyramid()
    {
        return auxDirStart > 0L;
    }

    public boolean hasFilter()
    {
        return filterStart > 0L && filterBlockCount > 0;
    }

    public boolean hasExternalPositions()
    {
        return hasExternalPositions;
    }

    public Map<String, String> toAttributes()
    {
        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put(SAICodecUtils.FOOTER_POINTER, Long.toString(dataEnd));
        if (isNumeric)
        {
            attrs.put(ATTR_NUMERIC, "1");
            attrs.put(ATTR_FIXED_LEN, Integer.toString(fixedValueLength));
        }
        attrs.put(ATTR_BLOCKS_END, Long.toString(blocksEnd));
        attrs.put(ATTR_LAST_BLOCK_START, Long.toString(lastBlockStart));
        if (trieRoot >= 0L)
            attrs.put(ATTR_TRIE_ROOT, Long.toString(trieRoot));
        if (filterStart > 0L && filterBlockCount > 0)
        {
            attrs.put(ATTR_FILTER_START, Long.toString(filterStart));
            attrs.put(ATTR_FILTER_BLOCKS, Integer.toString(filterBlockCount));
        }
        if (auxDirStart > 0L)
            attrs.put(ATTR_AUX_DIR_START, Long.toString(auxDirStart));
        attrs.put(ATTR_NUM_BLOCKS, Integer.toString(numBlocks));
        attrs.put(ATTR_TERM_COUNT, Long.toString(termCount));
        attrs.put(ATTR_POSTING_COUNT, Long.toString(postingCount));
        if (hasExternalPositions)
            attrs.put(ATTR_HAS_EXT_POSITIONS, "1");
        if (truncatedPrefixBytes > 0)
        {
            attrs.put(ATTR_TRUNC_PREFIX_BYTES, Integer.toString(truncatedPrefixBytes));
            attrs.put(ATTR_TRUNC_ROWS_START, Long.toString(truncatedRowsStart));
            attrs.put(ATTR_TRUNC_ROWS_FOOTER, Long.toString(truncatedRowsFooter));
            attrs.put(ATTR_TRUNC_ROWS_COUNT, Integer.toString(truncatedRowsCount));
            attrs.put(ATTR_TRUNC_ROWS_DIR_LEN, Integer.toString(truncatedRowsDirLen));
            if (truncatedRowsHasFreqs)
                attrs.put(ATTR_TRUNC_ROWS_FREQS, "1");
        }
        if (compression != null && compression.isEnabled())
        {
            for (Map.Entry<String, String> e : compression.asMap().entrySet())
                attrs.put(ATTR_COMP_PREFIX + e.getKey(), e.getValue());
        }
        return attrs;
    }

    public static V10SegmentMeta fromComponentMetadata(SegmentMetadata.ComponentMetadata termsMeta,
                                                       String keyspace,
                                                       String table,
                                                       long fileLength,
                                                       String filePath) throws IOException
    {
        Map<String, String> attrs = termsMeta.attributes;
        if (attrs == null || attrs.isEmpty())
            throw new CorruptIndexException("Missing JA segment metadata attributes", filePath);

        try
        {
            boolean isNumeric = "1".equals(attrs.get(ATTR_NUMERIC));
            int fixedLen = isNumeric ? parseIntAttr(attrs, ATTR_FIXED_LEN, 0) : 0;
            long blocksStart = termsMeta.root;
            long blocksEnd = parseLongAttr(attrs, ATTR_BLOCKS_END, -1L);
            long lastBlockStart = parseLongAttr(attrs, ATTR_LAST_BLOCK_START, -1L);
            long trieRoot = parseLongAttr(attrs, ATTR_TRIE_ROOT, -1L);
            long filterStart = parseLongAttr(attrs, ATTR_FILTER_START, 0L);
            int filterBlocks = parseIntAttr(attrs, ATTR_FILTER_BLOCKS, 0);
            long auxDirStart = parseLongAttr(attrs, ATTR_AUX_DIR_START, 0L);
            long dataEnd = parseLongAttr(attrs, SAICodecUtils.FOOTER_POINTER, -1L);
            int numBlocks = parseIntAttr(attrs, ATTR_NUM_BLOCKS, -1);
            long termCount = parseLongAttr(attrs, ATTR_TERM_COUNT, -1L);
            long postingCount = parseLongAttr(attrs, ATTR_POSTING_COUNT, -1L);
            boolean hasExternalPositions = "1".equals(attrs.get(ATTR_HAS_EXT_POSITIONS));
            int truncatedPrefixBytes = parseIntAttr(attrs, ATTR_TRUNC_PREFIX_BYTES, 0);
            long truncatedRowsStart = parseLongAttr(attrs, ATTR_TRUNC_ROWS_START, -1L);
            long truncatedRowsFooter = parseLongAttr(attrs, ATTR_TRUNC_ROWS_FOOTER, -1L);
            int truncatedRowsCount = parseIntAttr(attrs, ATTR_TRUNC_ROWS_COUNT, 0);
            int truncatedRowsDirLen = parseIntAttr(attrs, ATTR_TRUNC_ROWS_DIR_LEN, 0);
            boolean truncatedRowsHasFreqs = "1".equals(attrs.get(ATTR_TRUNC_ROWS_FREQS));

            if (numBlocks <= 0 || termCount < 0L || postingCount < 0L
                || dataEnd <= 0L || dataEnd > fileLength
                || blocksStart < 0L || blocksEnd <= blocksStart || blocksEnd > dataEnd
                || lastBlockStart < blocksStart || lastBlockStart >= blocksEnd
                || (isNumeric && fixedLen <= 0))
            {
                throw new CorruptIndexException("Invalid JA segment metadata bounds: blocks=[" + blocksStart
                                                + ", " + blocksEnd + "), last=" + lastBlockStart + ", dataEnd=" + dataEnd
                                                + ", numBlocks=" + numBlocks, filePath);
            }
            if (truncatedPrefixBytes < 0
                || (truncatedPrefixBytes > 0 && (truncatedPrefixBytes < IndexContext.MIN_LITERAL_PREFIX_BYTES
                                                 || truncatedRowsCount <= 0 || truncatedRowsStart < 0L
                                                 || truncatedRowsFooter <= truncatedRowsStart || truncatedRowsDirLen < 0)))
            {
                throw new CorruptIndexException("Invalid JA truncated rows metadata: prefixBytes=" + truncatedPrefixBytes
                                                + ", count=" + truncatedRowsCount + ", start=" + truncatedRowsStart
                                                + ", footer=" + truncatedRowsFooter + ", dirLen=" + truncatedRowsDirLen, filePath);
            }
            if (numBlocks > 1 && (trieRoot < blocksEnd || trieRoot >= dataEnd))
                throw new CorruptIndexException("Invalid JA upper trie root " + trieRoot, filePath);
            if (filterStart < 0L || filterBlocks < 0 || (filterStart > 0L && (filterBlocks == 0 || (filterBlocks & (filterBlocks - 1)) != 0)))
                throw new CorruptIndexException("Invalid JA filter metadata: start=" + filterStart + ", blocks=" + filterBlocks, filePath);
            if (filterStart > 0L)
            {
                long filterEnd = V10SegmentFilter.endOffset(filterStart, filterBlocks);
                if (filterStart < blocksEnd || filterEnd > dataEnd)
                    throw new CorruptIndexException("Invalid JA filter bounds: start=" + filterStart + ", end=" + filterEnd, filePath);
            }
            if (auxDirStart < 0L || (auxDirStart > 0L && (auxDirStart < blocksEnd || auxDirStart >= dataEnd)))
                throw new CorruptIndexException("Invalid JA aux directory offset " + auxDirStart, filePath);

            Map<String, String> compMap = null;
            for (Map.Entry<String, String> e : attrs.entrySet())
            {
                if (e.getKey().startsWith(ATTR_COMP_PREFIX))
                {
                    if (compMap == null)
                        compMap = new HashMap<>();
                    compMap.put(e.getKey().substring(ATTR_COMP_PREFIX.length()), e.getValue());
                }
            }
            CompressionParams compression = null;
            if (compMap != null)
            {
                CompressionParams parsed = CompressionParams.fromMap(compMap);
                if (parsed.isEnabled())
                    compression = parsed;
            }

            return new V10SegmentMeta(isNumeric, fixedLen, blocksStart, blocksEnd, lastBlockStart, trieRoot,
                                      filterStart, filterBlocks, auxDirStart, dataEnd, numBlocks, termCount,
                                      postingCount, hasExternalPositions, truncatedPrefixBytes, truncatedRowsStart,
                                      truncatedRowsFooter, truncatedRowsCount, truncatedRowsDirLen,
                                      truncatedRowsHasFreqs, compression);
        }
        catch (CorruptIndexException e)
        {
            throw e;
        }
        catch (RuntimeException e)
        {
            throw new CorruptIndexException("Malformed JA segment metadata for " + keyspace + '.' + table + ": " + e.getMessage(), filePath, e);
        }
    }

    private static int parseIntAttr(Map<String, String> attrs, String key, int defaultValue)
    {
        String v = attrs.get(key);
        return v == null ? defaultValue : Integer.parseInt(v);
    }

    private static long parseLongAttr(Map<String, String> attrs, String key, long defaultValue)
    {
        String v = attrs.get(key);
        return v == null ? defaultValue : Long.parseLong(v);
    }
}
