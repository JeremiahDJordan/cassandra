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

package org.apache.cassandra.index.sai.disk.apache;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * Searches a segment of a literal index written by Apache Cassandra 5.0: a trie terms dictionary of Apache's
 * byte-comparable terms (see {@link ApacheTermType}), with Apache's postings. Ranges, {@code LIKE} and ordering work on
 * the values decoded from the terms.
 */
public class ApacheLiteralIndexSearcher extends IndexSearcher
{
    private final TermsReader reader;
    private final ApacheTermType termType;
    private final QueryEventListener.TrieIndexEventListener perColumnEventListener;

    ApacheLiteralIndexSearcher(SSTableContext sstableContext,
                               PerIndexFiles perIndexFiles,
                               SegmentMetadata segmentMetadata,
                               IndexContext indexContext) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.termType = ApacheTermType.of(indexContext.getValidator());
        this.perColumnEventListener = (QueryEventListener.TrieIndexEventListener) indexContext.getColumnQueryMetrics();

        SegmentMetadata.ComponentMetadata termsMetadata = segmentMetadata.componentMetadatas.get(IndexComponentType.TERMS_DATA);
        Map<String, String> attributes = termsMetadata.attributes;
        String footerPointer = attributes.get(SAICodecUtils.FOOTER_POINTER);
        this.reader = new TermsReader(indexContext,
                                      perIndexFiles.termsData(),
                                      ApacheTermType.VERSION,
                                      perIndexFiles.postingLists(),
                                      termsMetadata.root,
                                      footerPointer == null ? -1 : Long.parseLong(footerPointer),
                                      Version.APACHE_AA);
    }

    @Override
    public long indexFileCacheSize()
    {
        return 0;
    }

    @Override
    public KeyRangeIterator search(Expression expression, AbstractBounds<PartitionPosition> keyRange, QueryContext context, boolean defer) throws IOException
    {
        return toPrimaryKeyIterator(searchPostings(expression, keyRange, context), context);
    }

    private PostingList searchPostings(Expression expression, AbstractBounds<PartitionPosition> keyRange, QueryContext context)
    {
        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        switch (expression.getOp())
        {
            case EQ:
            case MATCH:
            case CONTAINS_KEY:
            case CONTAINS_VALUE:
                return reader.exactMatch(termType.asComparableBytes(expression.lower.value.encoded), listener, context);
            case RANGE:
            {
                // The terms of strings are ordered like the values, so the scan can be bounded by the terms of the
                // bounds (the filter applies their inclusiveness). Other terms are filtered from all of them.
                boolean bounded = termType.isOrderedString();
                ByteComparable lower = bounded && expression.lower != null ? termType.asComparableBytes(expression.lower.value.encoded) : null;
                ByteComparable upper = bounded && expression.upper != null ? termType.asComparableBytes(expression.upper.value.encoded) : null;
                return reader.filteredRangeMatch(decoding(expression::isSatisfiedBy), lower, upper, listener, context, new SegmentRows(keyRange));
            }
            case PREFIX:
            {
                byte[] prefix = ByteBufferUtil.getArray(expression.lower.value.encoded);
                return patternMatch(prefix, value -> startsWith(value, prefix), keyRange, listener, context);
            }
            case AUTOMATON:
            {
                byte[] prefix = expression.getAutomatonCommonPrefix();
                return patternMatch(prefix, value -> startsWith(value, prefix) && LikePatterns.accepts(expression.getAutomaton(), value), keyRange, listener, context);
            }
            default:
                throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression: " + expression));
        }
    }

    /**
     * The postings of the terms whose value starts with the provided prefix and is accepted by the provided filter.
     */
    private PostingList patternMatch(byte[] prefix, Predicate<ByteBuffer> filter, AbstractBounds<PartitionPosition> keyRange,
                                     QueryEventListener.TrieIndexEventListener listener, QueryContext context)
    {
        ByteComparable lower = null, upper = null;
        if (termType.isOrderedString() && prefix.length > 0)
        {
            // All the values starting with the prefix are in [prefix, nextOf(prefix)), and so are their terms.
            lower = termType.asComparableBytes(ByteBuffer.wrap(prefix));
            byte[] upperBytes = AutomatonQueries.prefixUpperBound(prefix);
            upper = upperBytes == null ? null : termType.asComparableBytes(ByteBuffer.wrap(upperBytes));
        }
        return reader.filteredRangeMatch(decoding(filter), lower, upper, listener, context, new SegmentRows(keyRange));
    }

    private Predicate<byte[]> decoding(Predicate<ByteBuffer> valueFilter)
    {
        return term -> valueFilter.test(termType.decodeLiteral(term));
    }

    private static boolean startsWith(ByteBuffer value, byte[] prefix)
    {
        return value.remaining() >= prefix.length
               && ByteBufferUtil.compareSubArrays(value, value.position(), ByteBuffer.wrap(prefix), 0, prefix.length) == 0;
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext context, int limit) throws IOException
    {
        if (orderer.isBM25())
            throw new FeatureNeedsIndexRebuildException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25, indexContext.getIndexName()));

        Predicate<ByteBuffer> filter = null;
        ByteComparable lower = null, upper = null;
        if (slice != null && slice.getOp() == Expression.Op.PREFIX)
        {
            byte[] prefix = ByteBufferUtil.getArray(slice.lower.value.encoded);
            filter = value -> startsWith(value, prefix);
        }
        else if (slice != null && slice.getOp() == Expression.Op.AUTOMATON)
        {
            filter = value -> LikePatterns.accepts(slice.getAutomaton(), value);
        }
        else if (slice != null && slice.isLiteralTermRange())
        {
            // as for a search, the scan of the terms of strings is bounded by the terms of the bounds
            filter = slice::isSatisfiedBy;
            if (termType.isOrderedString())
            {
                lower = slice.lower == null ? null : termType.asComparableBytes(slice.lower.value.encoded);
                upper = slice.upper == null ? null : termType.asComparableBytes(slice.upper.value.encoded);
            }
        }

        // The terms must come in the order of the raw bytes of the values (how our terms, and those of memtables,
        // compare, see IndexSearcher#encode). Apache's terms are in that order (strings and frozen values are
        // escaped, booleans are a single byte), except that a reversed type stores them in reverse.
        boolean ascendingTerms = orderer.isAscending() != termType.isReversed();
        int resumeRow = resumeRow(orderer);
        if (termType.isReversed())
        {
            TermsIterator terms = reversedTerms(orderer, filter, ascendingTerms, context);
            return toMetaSortedIterator(new InvertedIndexSearcher.RowIdWithTermsIterator(terms, orderer, resumeRow), context);
        }

        TermsIterator scan;
        if (orderer.resumeValue != null)
            scan = reader.resumeTerms(lower, upper, true, null, termType.asComparableBytes(orderer.resumeValue), ascendingTerms);
        else
            scan = lower == null && upper == null ? reader.allTerms(ascendingTerms)
                                                  : reader.rangeTerms(lower, upper, ascendingTerms);
        if (scan == null)
            return CloseableIterator.emptyIterator();
        TermsIterator terms = new DecodedTerms(scan, termType, filter);
        return toMetaSortedIterator(new InvertedIndexSearcher.RowIdWithTermsIterator(terms, orderer, resumeRow), context);
    }

    /**
     * The terms of a reversed type in the order of the values. The term of an empty value isn't reversed, so it is the
     * first one in the terms dictionary, as if it were the greatest value. It is read apart from the others.
     */
    private TermsIterator reversedTerms(Orderer orderer, @Nullable Predicate<ByteBuffer> filter, boolean ascendingTerms, QueryContext context)
    {
        ByteBuffer resumeValue = orderer.resumeValue;
        boolean resumesFromEmpty = resumeValue != null && !resumeValue.hasRemaining();
        TermsIterator scan = null;
        if (resumeValue == null || (resumesFromEmpty && orderer.isAscending()))
            scan = reader.allTerms(ascendingTerms);
        else if (!resumesFromEmpty)
            scan = reader.resumeTerms(null, null, true, null, termType.asComparableBytes(resumeValue), ascendingTerms);
        TermsIterator terms = scan == null
                              ? null
                              : new DecodedTerms(scan, termType, value -> value.hasRemaining() && (filter == null || filter.test(value)));

        PostingList emptyValueRows = null;
        if ((resumeValue == null || resumesFromEmpty || !orderer.isAscending())
            && (filter == null || filter.test(ByteBufferUtil.EMPTY_BYTE_BUFFER)))
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            try
            {
                emptyValueRows = reader.exactMatch(termType.asComparableBytes(ByteBufferUtil.EMPTY_BYTE_BUFFER), listener, context);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(terms);
                throw t;
            }
        }
        return new TermsWithEmptyValue(terms, emptyValueRows, orderer.isAscending());
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader reader, QueryContext context, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (orderer.isBM25())
            throw new InvalidRequestException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25, indexContext.getIndexName()));
        return super.orderResultsBy(reader, context, keys, orderer, limit);
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this).add("indexContext", indexContext).toString();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(reader);
    }

    /**
     * Adds the empty value before or after the given non-empty ones, if any.
     */
    private static class TermsWithEmptyValue implements TermsIterator
    {
        @Nullable
        private final TermsIterator terms;
        private final boolean emptyValueFirst;
        // null if no row has the empty value, or once they are returned
        @Nullable
        private PostingList emptyValueRows;
        private boolean isEmptyValue;

        TermsWithEmptyValue(@Nullable TermsIterator terms, @Nullable PostingList emptyValueRows, boolean emptyValueFirst)
        {
            this.terms = terms;
            this.emptyValueRows = emptyValueRows;
            this.emptyValueFirst = emptyValueFirst;
        }

        @Override
        public boolean hasNext()
        {
            return emptyValueRows != null || (terms != null && terms.hasNext());
        }

        @Override
        public ByteComparable next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            isEmptyValue = emptyValueRows != null && (emptyValueFirst || terms == null || !terms.hasNext());
            return isEmptyValue ? v -> ByteSource.EMPTY : terms.next();
        }

        @Override
        public PostingList postings() throws IOException
        {
            if (!isEmptyValue)
                return terms.postings();
            PostingList rows = emptyValueRows;
            emptyValueRows = null;
            return rows;
        }

        @Override
        public ByteBuffer getMinTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer getMaxTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(terms, emptyValueRows);
        }
    }

    /**
     * The terms of a terms dictionary, with the value of each term in place of the term (encoded like
     * {@code IndexSearcher#encode} does), and only those accepted by a filter, if any.
     */
    private static class DecodedTerms implements TermsIterator
    {
        private final TermsIterator terms;
        private final ApacheTermType termType;
        @Nullable
        private final Predicate<ByteBuffer> filter;
        private ByteComparable next;

        DecodedTerms(TermsIterator terms, ApacheTermType termType, @Nullable Predicate<ByteBuffer> filter)
        {
            this.terms = terms;
            this.termType = termType;
            this.filter = filter;
        }

        @Override
        public boolean hasNext()
        {
            while (next == null && terms.hasNext())
            {
                ByteBuffer value = termType.decodeLiteral(ByteSourceInverse.readBytes(terms.next().asComparableBytes(ApacheTermType.VERSION)));
                if (filter == null || filter.test(value))
                    next = v -> ByteSource.preencoded(value);
            }
            return next != null;
        }

        @Override
        public ByteComparable next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            ByteComparable term = next;
            next = null;
            return term;
        }

        @Override
        public PostingList postings() throws IOException
        {
            return terms.postings();
        }

        @Override
        public ByteBuffer getMinTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer getMaxTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() throws IOException
        {
            terms.close();
        }
    }
}
