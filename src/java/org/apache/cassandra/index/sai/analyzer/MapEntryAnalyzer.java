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

package org.apache.cassandra.index.sai.analyzer;

import java.nio.ByteBuffer;

import com.google.common.base.MoreObjects;

import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.utils.TypeUtil;

/**
 * Analyzes the values of map entries. The terms of an entry are its key with each of the terms that the analyzer of
 * the values makes of its value, in the {@link CompositeType} of the entry.
 */
public class MapEntryAnalyzer extends AbstractAnalyzer
{
    private final AbstractAnalyzer valueAnalyzer;
    private ByteBuffer key;

    MapEntryAnalyzer(AbstractAnalyzer valueAnalyzer)
    {
        this.valueAnalyzer = valueAnalyzer;
    }

    @Override
    public boolean hasNext()
    {
        if (!valueAnalyzer.hasNext())
        {
            next = null;
            return false;
        }

        ByteBuffer term = valueAnalyzer.next().duplicate();
        // A term can be larger than its value. An entry term of this size is over the max term size, so it's never
        // indexed, whatever its last bytes are.
        if (term.remaining() > TypeUtil.MAX_MAP_ENTRY_VALUE_SIZE)
            term.limit(term.position() + TypeUtil.MAX_MAP_ENTRY_VALUE_SIZE);
        next = CompositeType.build(ByteBufferAccessor.instance, key, term);
        return true;
    }

    @Override
    protected void resetInternal(ByteBuffer input)
    {
        key = CompositeType.extractComponent(input, 0);
        valueAnalyzer.reset(CompositeType.extractComponent(input, 1));
    }

    @Override
    public boolean transformValue()
    {
        return valueAnalyzer.transformValue();
    }

    @Override
    public void end()
    {
        valueAnalyzer.end();
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("valueAnalyzer", valueAnalyzer)
                          .toString();
    }

    static class Factory implements AnalyzerFactory
    {
        private final AnalyzerFactory valueAnalyzerFactory;

        Factory(AnalyzerFactory valueAnalyzerFactory)
        {
            this.valueAnalyzerFactory = valueAnalyzerFactory;
        }

        @Override
        public AbstractAnalyzer create()
        {
            return new MapEntryAnalyzer(valueAnalyzerFactory.create());
        }

        @Override
        public AnalyzerFactory forValues()
        {
            return valueAnalyzerFactory;
        }

        @Override
        public boolean supportsEquals()
        {
            return valueAnalyzerFactory.supportsEquals();
        }

        @Override
        public boolean isNGram()
        {
            return valueAnalyzerFactory.isNGram();
        }

        /**
         * A value has at most as many terms as bytes, or one if it is empty, each with the rest of the entry, which adds up
         * to at most the square of half the size of the entry. The form of an entry in an index can have twice its size,
         * so there is no bound for the entries whose terms may be too large in that form.
         */
        @Override
        public long maxTermsSize(int entrySize)
        {
            long valueTermsSize = valueAnalyzerFactory.maxTermsSize(entrySize);
            if (valueTermsSize < 0)
                return -1;

            long termsSize = valueTermsSize + (long) entrySize * entrySize / 4 + entrySize;
            return termsSize <= IndexContext.MAX_ON_DISK_TERM_SIZE / 2 ? termsSize : -1;
        }

        @Override
        public long maxTermSize(int entrySize)
        {
            long valueTermSize = valueAnalyzerFactory.maxTermSize(entrySize);
            return valueTermSize < 0 ? -1 : valueTermSize + entrySize;
        }

        @Override
        public void close()
        {
            valueAnalyzerFactory.close();
        }
    }
}
