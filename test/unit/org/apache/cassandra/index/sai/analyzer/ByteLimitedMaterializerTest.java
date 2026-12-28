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
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link ByteLimitedMaterializer} byte accounting past {@link Integer#MAX_VALUE}.
 */
public class ByteLimitedMaterializerTest
{
    @Test
    public void testLongByteAccountingDoesNotOverflowInt()
    {
        // Emit 2,500 tokens of 1 MiB each (2.5 GiB total, past Integer.MAX_VALUE) using a shared buffer slice
        int oneMiB = 1024 * 1024;
        int tokenCount = 2500;
        long limit = 2200L * oneMiB; // 2.2 GiB, above Integer.MAX_VALUE

        PrimaryKey key = mockPrimaryKey();
        IndexContext context = mockIndexContext(new IndexContext.AnalyzedSizeLimit(limit, false));

        List<ByteBuffer> dropped = ByteLimitedMaterializer.materializeTokens(new RepeatingTokenAnalyzer(oneMiB, tokenCount),
                                                                             ByteBufferUtil.EMPTY_BYTE_BUFFER,
                                                                             context,
                                                                             key);
        assertSame(ByteLimitedMaterializer.NOT_INDEXED, dropped);

        // When the limit is above 2.5 GiB, all 2,500 tokens are accepted without int wraparound
        IndexContext higherContext = mockIndexContext(new IndexContext.AnalyzedSizeLimit(3000L * oneMiB, false));
        List<ByteBuffer> materialized = ByteLimitedMaterializer.materializeTokens(new RepeatingTokenAnalyzer(oneMiB, tokenCount),
                                                                                  ByteBufferUtil.EMPTY_BYTE_BUFFER,
                                                                                  higherContext,
                                                                                  key);
        assertNotSame(ByteLimitedMaterializer.NOT_INDEXED, materialized);
        assertEquals(tokenCount, materialized.size());
    }

    private static IndexContext mockIndexContext(IndexContext.AnalyzedSizeLimit limit)
    {
        IndexContext context = mock(IndexContext.class);
        when(context.maxAnalyzedSizeLimit()).thenReturn(limit);
        when(context.logMessage(anyString())).thenAnswer(inv -> inv.getArgument(0));
        when(context.getColumnName()).thenReturn("v");
        doReturn(Int32Type.instance).when(context).keyValidator();
        return context;
    }

    private static PrimaryKey mockPrimaryKey()
    {
        DecoratedKey dk = mock(DecoratedKey.class);
        when(dk.getKey()).thenReturn(ByteBufferUtil.bytes(1));
        PrimaryKey pk = mock(PrimaryKey.class);
        when(pk.partitionKey()).thenReturn(dk);
        return pk;
    }

    private static final class RepeatingTokenAnalyzer extends AbstractAnalyzer
    {
        private final ByteBuffer prototype;
        private final int totalTokens;
        private int emitted;

        RepeatingTokenAnalyzer(int tokenSize, int totalTokens)
        {
            this.prototype = ByteBuffer.allocate(tokenSize);
            this.totalTokens = totalTokens;
        }

        @Override
        public boolean transformValue()
        {
            return true;
        }

        @Override
        public boolean hasNext()
        {
            if (emitted < totalTokens)
            {
                next = prototype.duplicate();
                emitted++;
                return true;
            }
            return false;
        }

        @Override
        protected void resetInternal(ByteBuffer input)
        {
            emitted = 0;
        }
    }
}
