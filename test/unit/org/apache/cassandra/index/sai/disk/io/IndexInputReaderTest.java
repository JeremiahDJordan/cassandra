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

package org.apache.cassandra.index.sai.disk.io;

import java.io.EOFException;
import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class IndexInputReaderTest
{
    static
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test(timeout = 60000)
    public void testReadIntsPastEndOfFile() throws IOException
    {
        File file = FileUtils.createTempFile("ints", "db");
        file.deleteOnExit();
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            for (int i = 0; i < 3; i++)
                writer.writeInt(i);
            writer.finish();
        }

        try (FileHandle handle = new FileHandle.Builder(file).complete();
             IndexInputReader input = IndexInputReader.create(handle))
        {
            int[] ints = new int[4];
            input.readInts(ints, 0, 3);
            assertThat(ints).containsExactly(0, 1, 2, 0);

            input.seek(0);
            assertThatThrownBy(() -> input.readInts(ints, 0, 4)).isInstanceOf(EOFException.class);
        }
    }
}
