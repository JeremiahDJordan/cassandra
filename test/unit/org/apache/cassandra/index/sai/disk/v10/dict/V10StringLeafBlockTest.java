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

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.junit.Test;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_WIDE_SECTION_A;
import static org.assertj.core.api.Assertions.assertThat;

public class V10StringLeafBlockTest
{
    @Test
    public void testLongTerms() throws Exception
    {
        V10StringLeafBlock.Builder builder = new V10StringLeafBlock.Builder();
        for (int prefixLength : new int[]{ 0, 1, 127, 128, 20_000 })
        {
            // the offsets in the last of these blocks don't fit in a short
            for (int length : new int[]{ 1, 14, 15, 16, 142, 143, 144, 3000 })
            {
                // four terms in a row differ only in their last byte
                byte[][] terms = new byte[100][prefixLength + length + 1];
                for (int i = 0; i < terms.length; i++)
                {
                    Arrays.fill(terms[i], (byte) 'a');
                    terms[i][prefixLength] = (byte) (i / 4);
                    terms[i][prefixLength + length] = (byte) (i % 4);
                }
                assertTerms(builder, terms, length == 3000);
            }
        }
    }

    private static void assertTerms(V10StringLeafBlock.Builder builder, byte[][] terms, boolean wide) throws Exception
    {
        builder.reset();
        for (byte[] term : terms)
        {
            // a writer doesn't ask for the size before each term
            if (builder.entryCount() % 2 == 0)
                builder.estimatedSectionABytesWithNext(term, 0, term.length);
            builder.addTerm(term, 0, term.length);
        }
        int flags = builder.finishSectionA();
        assertThat(flags).isEqualTo(wide ? FLAG_WIDE_SECTION_A : 0);

        ByteBuffer block = ByteBuffer.wrap(builder.secAData(), 0, builder.secALength());
        for (int i = 0; i < terms.length; i++)
            assertThat(V10StringLeafBlock.findExact(block, 0, builder.secALength(), terms.length, flags,
                                                    terms[i], 0, terms[i].length, "test")).isEqualTo(i);
    }
}
