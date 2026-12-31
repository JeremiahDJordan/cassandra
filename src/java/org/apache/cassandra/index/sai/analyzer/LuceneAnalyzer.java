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

import java.io.CharArrayReader;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.NoSuchElementException;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.disk.io.BytesRefUtil;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CharFilterFactory;
import org.apache.lucene.analysis.TokenFilterFactory;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.TokenizerFactory;
import org.apache.lucene.analysis.charfilter.HTMLStripCharFilterFactory;
import org.apache.lucene.analysis.core.KeywordTokenizer;
import org.apache.lucene.analysis.core.LowerCaseFilterFactory;
import org.apache.lucene.analysis.core.SimpleAnalyzer;
import org.apache.lucene.analysis.core.StopAnalyzer;
import org.apache.lucene.analysis.core.StopFilterFactory;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.analysis.core.WhitespaceTokenizerFactory;
import org.apache.lucene.analysis.custom.CustomAnalyzer;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.analysis.en.EnglishPossessiveFilterFactory;
import org.apache.lucene.analysis.en.PorterStemFilterFactory;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.analysis.standard.StandardTokenizerFactory;
import org.apache.lucene.analysis.tokenattributes.OffsetAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.analysis.util.CharTokenizer;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.CharsRef;
import org.apache.lucene.util.CharsRefBuilder;

public class LuceneAnalyzer extends AbstractAnalyzer
{
    public static final String INDEX_ANALYZER = "index_analyzer";
    public static final String QUERY_ANALYZER = "query_analyzer";
    private AbstractType<?> type;
    private boolean hasNext = false;

    private final Analyzer analyzer;
    private TokenStream tokenStream;
    private final CharsRefBuilder charsBuilder = new CharsRefBuilder();
    private TermToBytesRefAttribute termAttr;
    private PositionIncrementAttribute posIncAttr;
    private OffsetAttribute offsetAttr;
    private final BytesRefBuilder bytesBuilder = new BytesRefBuilder();
    private final Map<String, String> options;

    public LuceneAnalyzer(AbstractType<?> type, Analyzer analyzer, Map<String, String> options)
    {
        this.type = type;
        this.analyzer = analyzer;
        this.options = options;
    }

    @Override
    public boolean hasNext()
    {
        if (tokenStream == null)
        {
            throw new IllegalStateException("resetInternal(ByteBuffer term) must be called prior to hasNext()");
        }
        try
        {
            hasNext = tokenStream.incrementToken();

            if (hasNext)
            {
                final BytesRef br = termAttr.getBytesRef();
                // TODO: should be able to reuse the bytes ref however
                //       MemoryIndex#setMinMaxTerm requires a copy
                //       getting the max term from the mem trie is best
                next = ByteBuffer.wrap(BytesRef.deepCopyOf(br).bytes);
            }
            return hasNext;
        }
        catch (IOException ex)
        {
            throw Throwables.cleaned(ex);
        }
    }

    @Override
    public ByteBuffer next()
    {
        if (!hasNext)
        {
            throw new NoSuchElementException();
        }
        return next;
    }

    /**
     * Advances the stream and returns the reusable token bytes directly without copying.
     */
    @Nullable
    public BytesRef nextBytesRef()
    {
        if (tokenStream == null)
        {
            throw new IllegalStateException("resetInternal(ByteBuffer term) must be called prior to hasNext()");
        }
        try
        {
            hasNext = tokenStream.incrementToken();
            return hasNext ? termAttr.getBytesRef() : null;
        }
        catch (IOException ex)
        {
            throw Throwables.cleaned(ex);
        }
    }

    @Override
    public void end()
    {
        if (tokenStream == null)
            return;
        try
        {
            try
            {
                tokenStream.end();
            }
            finally
            {
                tokenStream.close();
            }
        }
        catch (IOException ex)
        {
            throw Throwables.cleaned(ex); // highly unlikely exception
        }
    }

    @Override
    public int positionIncrement()
    {
        return posIncAttr == null ? 1 : posIncAttr.getPositionIncrement();
    }

    @Override
    public int startOffset()
    {
        return offsetAttr == null ? -1 : offsetAttr.startOffset();
    }

    @Override
    public int endOffset()
    {
        return offsetAttr == null ? -1 : offsetAttr.endOffset();
    }

    @Override
    public String normalize(String literal)
    {
        return analyzer.normalize("field", literal).utf8ToString();
    }

    @Override
    public boolean transformValue()
    {
        return true;
    }

    @Override
    public ByteBuffer nextNormalized()
    {
        if (!hasNext)
        {
            throw new NoSuchElementException();
        }
        if (offsetAttr == null)
            return next();

        String text = new String(charsBuilder.chars(), offsetAttr.startOffset(), offsetAttr.endOffset() - offsetAttr.startOffset());
        try
        {
            return ByteBuffer.wrap(BytesRef.deepCopyOf(normalize(analyzer, text)).bytes);
        }
        catch (IOException ex)
        {
            throw Throwables.cleaned(ex);
        }
    }

    /**
     * As {@link Analyzer#normalize}, which leaves out the character filters that don't only normalize characters, such
     * as the one that strips HTML, although they change the indexed terms.
     */
    public static BytesRef normalize(Analyzer analyzer, String text) throws IOException
    {
        return analyzer instanceof CustomAnalyzer ? normalize((CustomAnalyzer) analyzer, text) : analyzer.normalize("field", text);
    }

    private static BytesRef normalize(CustomAnalyzer analyzer, String text) throws IOException
    {
        Reader reader = new StringReader(text);
        for (CharFilterFactory charFilter : analyzer.getCharFilterFactories())
            reader = charFilter.create(reader);

        Tokenizer tokenizer = new KeywordTokenizer();
        tokenizer.setReader(reader);
        TokenStream stream = tokenizer;
        for (TokenFilterFactory tokenFilter : analyzer.getTokenFilterFactories())
            stream = tokenFilter.normalize(stream);

        try (TokenStream tokens = stream)
        {
            TermToBytesRefAttribute term = tokens.getAttribute(TermToBytesRefAttribute.class);
            tokens.reset();
            tokens.incrementToken();
            BytesRef normalized = BytesRef.deepCopyOf(term.getBytesRef());
            tokens.end();
            return normalized;
        }
    }

    @Override
    protected void resetInternal(ByteBuffer input)
    {
        try
        {
            // the following uses a byte[] and char[] buffer to reduce object creation
            BytesRefUtil.copyBufferToBytesRef(input, bytesBuilder);

            charsBuilder.copyUTF8Bytes(bytesBuilder.get());

            final CharsRef charsRef = charsBuilder.get();

            // the field name doesn't matter here, it's an internal lucene thing
            tokenStream = analyzer.tokenStream("field", new CharArrayReader(charsRef.chars, charsRef.offset, charsRef.length));
            tokenStream.reset();
            termAttr = tokenStream.getAttribute(TermToBytesRefAttribute.class);
            posIncAttr = tokenStream.getAttribute(PositionIncrementAttribute.class);
            offsetAttr = tokenStream.getAttribute(OffsetAttribute.class);

            this.hasNext = true;
        }
        catch (Exception ex)
        {
            throw Throwables.cleaned(ex);
        }
    }

    /**
     * The maximum length in chars of the tokens of the given analyzer if they are disjoint parts of the value whose
     * filters never expand token counts or characters beyond case folding. -1 for any other analyzer.
     */
    static int maxTokenLength(Analyzer analyzer)
    {
        Class<? extends Analyzer> cls = analyzer.getClass();
        if (cls == StandardAnalyzer.class)
            return ((StandardAnalyzer) analyzer).getMaxTokenLength();
        if (cls == EnglishAnalyzer.class)
            return StandardAnalyzer.DEFAULT_MAX_TOKEN_LENGTH;
        if (cls == SimpleAnalyzer.class || cls == StopAnalyzer.class || cls == WhitespaceAnalyzer.class)
            return CharTokenizer.DEFAULT_MAX_WORD_LEN + 1;

        if (!(analyzer instanceof CustomAnalyzer))
            return -1;

        CustomAnalyzer customAnalyzer = (CustomAnalyzer) analyzer;
        for (CharFilterFactory charFilter : customAnalyzer.getCharFilterFactories())
        {
            if (charFilter.getClass() != HTMLStripCharFilterFactory.class)
                return -1;
        }

        TokenizerFactory tokenizerFactory = customAnalyzer.getTokenizerFactory();
        int maxLen;
        if (tokenizerFactory.getClass() == StandardTokenizerFactory.class)
        {
            maxLen = ((StandardTokenizer) tokenizerFactory.create()).getMaxTokenLength();
        }
        else if (tokenizerFactory.getClass() == WhitespaceTokenizerFactory.class)
        {
            String configured = tokenizerFactory.getOriginalArgs().get("maxTokenLen");
            if (configured == null)
            {
                maxLen = CharTokenizer.DEFAULT_MAX_WORD_LEN + 1;
            }
            else
            {
                try
                {
                    int parsed = Integer.parseInt(configured);
                    maxLen = parsed < Integer.MAX_VALUE ? parsed + 1 : Integer.MAX_VALUE;
                }
                catch (NumberFormatException e)
                {
                    return -1;
                }
            }
        }
        else
        {
            return -1;
        }

        for (TokenFilterFactory filter : customAnalyzer.getTokenFilterFactories())
        {
            Class<? extends TokenFilterFactory> filterCls = filter.getClass();
            if (filterCls == LowerCaseFilterFactory.class
                || filterCls == StopFilterFactory.class
                || filterCls == EnglishPossessiveFilterFactory.class
                || filterCls == PorterStemFilterFactory.class)
                continue;
            return -1;
        }

        return maxLen;
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("type", type)
                          .add("hasNext", hasNext)
                          .add("analyzer", analyzer)
                          .add("tokenStream", tokenStream)
                          .add("termAttr", termAttr)
                          .add("options", options)
                          .toString();
    }
}
