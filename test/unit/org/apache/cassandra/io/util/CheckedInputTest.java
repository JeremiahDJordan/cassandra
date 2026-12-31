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
package org.apache.cassandra.io.util;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.Util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CheckedInputTest
{
    @Test
    public void testBytesOfInputWithoutKnownLength() throws IOException
    {
        for (int length : new int[]{ 0, 1, 65535, 65536, 65537, 1_000_000 })
        {
            byte[] bytes = new byte[length];
            new Random(length).nextBytes(bytes);
            assertThat(CheckedInput.readBytes(input(length, bytes), length)).isEqualTo(bytes);
        }
    }

    @Test
    public void testDamagedLength() throws IOException
    {
        byte[] bytes = new byte[100_000];
        assertThatThrownBy(() -> CheckedInput.readBytes(input(Integer.MAX_VALUE - 100, bytes), Integer.MAX_VALUE)).isInstanceOf(EOFException.class);
        assertThatThrownBy(() -> CheckedInput.readBytes(input(bytes.length, bytes), bytes.length - 1)).isInstanceOf(IOException.class);
    }

    private static DataInputPlus input(int length, byte[] bytes) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(length);
            out.write(bytes);
            return Util.DataInputStreamPlusImpl.wrap(new ByteArrayInputStream(out.toByteArray()));
        }
    }
}
