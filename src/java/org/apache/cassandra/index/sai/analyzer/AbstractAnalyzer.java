/*
 * All changes to the original code are Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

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

package org.apache.cassandra.index.sai.analyzer;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;

import org.slf4j.Logger;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.Pair;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.util.UnicodeUtil;

public abstract class AbstractAnalyzer implements Iterator<ByteBuffer>
{
    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(AbstractAnalyzer.class);

    public static final Set<AbstractType<?>> ANALYZABLE_TYPES = ImmutableSet.of(UTF8Type.instance, AsciiType.instance);

    protected ByteBuffer next = null;
    String nextLiteral = null;

    /**
     * @return true if index value is transformed, eg. normalized or lower-cased or tokenized.
     */
    public abstract boolean transformValue();

    public int positionIncrement()
    {
        return 1;
    }

    public int startOffset()
    {
        return -1;
    }

    public int endOffset()
    {
        return -1;
    }

    /** Normalize a pattern literal without tokenizing it. */
    public String normalize(String literal)
    {
        return literal;
    }

    /**
     * As {@link #next()}, but without the changes of token filters that don't only normalize characters, such as stemming.
     */
    public ByteBuffer nextNormalized()
    {
        return next();
    }

    /**
     * Call when tokenization is finished.  Used by the LuceneAnalyzer.
     */
    public void end()
    {
    }

    /**
     * Note: This method does not advance, as we rely on {@link #hasNext()} to buffer the next value.
     *
     * @return the raw value currently buffered by this iterator
     */
    @Override
    public ByteBuffer next()
    {
        if (next == null)
            throw new NoSuchElementException();
        return next;
    }

    @Override
    public void remove()
    {
        throw new UnsupportedOperationException();
    }

    protected abstract void resetInternal(ByteBuffer input);

    public void reset(ByteBuffer input)
    {
        this.next = null;
        this.nextLiteral = null;

        resetInternal(input);
    }

    public static boolean hasQueryAnalyzer(Map<String, String> options)
    {
       return options.containsKey(LuceneAnalyzer.QUERY_ANALYZER);
    }

    public interface AnalyzerFactory extends Closeable
    {
        AbstractAnalyzer create();

        /**
         * @return true if the analyzer supports EQ queries (see {@link AnalyzerEqOperatorSupport})
         */
        default boolean supportsEquals()
        {
            return true;
        }

        /**
         * @return {@link true} if this analyzer configuration has a n-gram tokenizer or any of its filters is n-gram.
         */
        default boolean isNGram()
        {
            return false;
        }

        /**
         * @return an upper bound on the total size in bytes of the terms of a value of the given size, so also on the
         * size of each of them, or -1 if this analyzer has no known bound
         */
        default long maxTermsSize(int valueSize)
        {
            return -1;
        }

        /**
         * @return an upper bound on the size in bytes of each term of a value of the given size, at most
         * {@link #maxTermsSize(int)}, or -1 if this analyzer has no known bound
         */
        default long maxTermSize(int valueSize)
        {
            return maxTermsSize(valueSize);
        }

        /**
         * @return the factory of the analyzers of the values of map entries, if this one makes analyzers of map
         * entries (see {@link MapEntryAnalyzer}), or this factory
         */
        default AnalyzerFactory forValues()
        {
            return this;
        }

        @Override
        default void close()
        {
        }
    }

    /**
     * Whether the given type of an index is that of the entries of a map with values that can be analyzed.
     */
    public static boolean isAnalyzableMapEntry(AbstractType<?> type)
    {
        return type instanceof CompositeType && TypeUtil.isIn(type.subTypes().get(1), ANALYZABLE_TYPES);
    }

    /**
     * Builds the analyzers of an index with the given options to check that they are valid.
     *
     * @return whether the index has an ngram analyzer that also analyzes the queried values
     * @throws InvalidRequestException if they aren't valid
     */
    public static boolean validateOptions(String target, AbstractType<?> type, Map<String, String> options)
    {
        try (AnalyzerFactory analyzerFactory = fromOptions(target, type, options))
        {
            if (!hasQueryAnalyzer(options))
                return analyzerFactory.isNGram();

            fromOptionsQueryAnalyzer(type, options).close();
            return false;
        }
    }

    public static AnalyzerFactory fromOptionsQueryAnalyzer(final AbstractType<?> type, final Map<String, String> options)
    {
        if (isAnalyzableMapEntry(type))
            return new MapEntryAnalyzer.Factory(fromOptionsQueryAnalyzer(type.subTypes().get(1), options));

        final String json = options.get(LuceneAnalyzer.QUERY_ANALYZER);
        return toAnalyzerFactory(json, type, options);
    }

    public static AnalyzerFactory toAnalyzerFactory(String json, final AbstractType<?> type, final Map<String, String> options) //throws Exception
    {
        if (!TypeUtil.isIn(type, ANALYZABLE_TYPES))
        {
            logger.warn("CQL type {} cannot be analyzed options={}; using NoOpAnalyzer", type.asCQL3Type(), options);
            return NoOpAnalyzer::new;
        }

        try
        {
            Pair<Analyzer, LuceneCustomAnalyzerConfig> analyzerAndConfig = JSONAnalyzerParser.parse(json);
            final Analyzer analyzer = analyzerAndConfig.left;
            final boolean isNGram = analyzerAndConfig.right != null && analyzerAndConfig.right.isNGram();
            final int maxTokenLength = LuceneAnalyzer.maxTokenLength(analyzer);

            return new AnalyzerFactory()
            {
                @Override
                public void close()
                {
                    analyzer.close();
                }

                @Override
                public AbstractAnalyzer create()
                {
                    return new LuceneAnalyzer(type, analyzer, options);
                }

                @Override
                public boolean isNGram()
                {
                    return isNGram;
                }

                @Override
                public boolean supportsEquals()
                {
                    return AnalyzerEqOperatorSupport.supportsEqualsFromOptions(options);
                }

                // the tokens have at most as many chars as their bytes in the value, of at most 3 bytes each
                @Override
                public long maxTermsSize(int valueSize)
                {
                    return maxTokenLength < 0 ? -1 : (long) UnicodeUtil.MAX_UTF8_BYTES_PER_CHAR * valueSize;
                }

                @Override
                public long maxTermSize(int valueSize)
                {
                    return maxTokenLength < 0 ? -1 : (long) UnicodeUtil.MAX_UTF8_BYTES_PER_CHAR * Math.min(valueSize, maxTokenLength);
                }
            };
        }
        catch (InvalidRequestException ex)
        {
            throw ex;
        }
        catch (Exception ex)
        {
            throw new InvalidRequestException("CQL type " + type.asCQL3Type() + " cannot be analyzed options="+options, ex);
        }
    }

    public static boolean isAnalyzed(Map<String, String> options) {
        return options.containsKey(LuceneAnalyzer.INDEX_ANALYZER) || NonTokenizingOptions.hasNonDefaultOptions(options);
    }

    public static AnalyzerFactory fromOptions(String target, AbstractType<?> type, Map<String, String> options)
    {
        boolean containsIndexAnalyzer = options.containsKey(LuceneAnalyzer.INDEX_ANALYZER);
        boolean containsNonTokenizingOptions = NonTokenizingOptions.hasNonDefaultOptions(options);
        boolean supportsEquals = AnalyzerEqOperatorSupport.supportsEqualsFromOptions(options);
        if (containsIndexAnalyzer && containsNonTokenizingOptions)
        {
            logger.warn("Invalid combination of options for index_analyzer: {}", options);
            List<String> optionsToStrip = List.of(NonTokenizingOptions.CASE_SENSITIVE, NonTokenizingOptions.NORMALIZE, NonTokenizingOptions.ASCII);
            options = Maps.filterKeys(options, k -> !optionsToStrip.contains(k));
            logger.warn("Rewrote options to {}", options);
        }
        boolean containsQueryAnalyzer = options.containsKey(LuceneAnalyzer.QUERY_ANALYZER);
        if (containsQueryAnalyzer && !containsIndexAnalyzer && !containsNonTokenizingOptions)
        {
            throw new InvalidRequestException("Cannot specify query_analyzer without an index_analyzer option or any" +
                                              " combination of case_sensitive, normalize, or ascii options. options=" + options);
        }

        if ((containsIndexAnalyzer || containsNonTokenizingOptions) && type.isCollection() && !type.isMultiCell())
            throw new InvalidRequestException("Cannot use an analyzer on " + target + " because it's a frozen collection.");

        if ((containsIndexAnalyzer || containsNonTokenizingOptions) && isAnalyzableMapEntry(type))
            return new MapEntryAnalyzer.Factory(fromOptions(target, type.subTypes().get(1), options));

        if (containsIndexAnalyzer)
        {
            String json = options.get(LuceneAnalyzer.INDEX_ANALYZER);
            return toAnalyzerFactory(json, type, options);
        }

        if (containsNonTokenizingOptions)
        {
            if (TypeUtil.isIn(type, ANALYZABLE_TYPES))
            {
                // load NonTokenizingAnalyzer so it'll validate options
                NonTokenizingAnalyzer a = new NonTokenizingAnalyzer(type, options);
                a.end();
                Map<String, String> finalOptions = options;
                int maxExpansion = a.maxExpansion();

                return new AnalyzerFactory()
                {
                    @Override
                    public AbstractAnalyzer create()
                    {
                        return new NonTokenizingAnalyzer(type, finalOptions);
                    }

                    @Override
                    public boolean supportsEquals()
                    {
                        return supportsEquals;
                    }

                    @Override
                    public long maxTermsSize(int valueSize)
                    {
                        return (long) maxExpansion * valueSize;
                    }
                };
            }
            else
            {
                throw new InvalidRequestException("CQL type " + type.asCQL3Type() + " cannot be analyzed.");
            }
        }
        return NoOpAnalyzer::new;
    }
}
