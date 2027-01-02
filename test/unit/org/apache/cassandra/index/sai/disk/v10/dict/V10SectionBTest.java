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
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataOutputBuffer;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_ROW_ID_DELTA_BITPACKED;
import static org.assertj.core.api.Assertions.assertThat;

public class V10SectionBTest
{
    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Test
    public void testPackedRowsOfEveryWidth() throws Exception
    {
        Random random = new Random(0);
        V10SectionB.Builder builder = new V10SectionB.Builder(false);
        for (int width = 0; width <= 31; width++)
        {
            // the smallest row is large, so that whole row numbers take four bytes
            int smallest = width < 31 ? 1 << 30 : 0;
            int largest = (int) Math.min(smallest + (1L << width) - 1, Integer.MAX_VALUE - 1);
            for (int count : new int[]{ 1001, 128, 51, 50, 49, 48 })
            {
                int[] rows = new int[count];
                for (int i = 0; i < count; i++)
                    rows[i] = smallest + (int) (random.nextDouble() * ((long) largest - smallest + 1));
                rows[0] = largest;
                rows[count / 2] = smallest;
                rows[count - 1] = largest;
                assertRows(builder, rows);
            }
        }
    }

    private static void assertRows(V10SectionB.Builder builder, int[] rows) throws Exception
    {
        builder.reset();
        for (int row : rows)
            builder.addSingleton(row, 1);

        DataOutputBuffer out = new DataOutputBuffer();
        int flags = builder.writeTo(out);
        assertThat(flags & FLAG_ROW_ID_DELTA_BITPACKED).isNotZero();

        // the bytes after the section don't matter
        int length = out.getLength();
        out.writeLong(-1);
        ByteBuffer section = out.asNewBuffer();
        for (int i = 0; i < rows.length; i++)
            assertThat(V10SectionB.readEntry(section, 0, length, rows.length, flags, i, "test").singletonRow).isEqualTo(rows[i]);
    }
}
