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

package org.apache.cassandra.io.sstable;

import org.apache.commons.lang3.SerializationUtils;
import org.junit.Test;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.CorruptBlockException;
import org.apache.cassandra.io.util.CorruptFileException;
import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertEquals;

public class CorruptSSTableExceptionTest
{
    private static final File FILE = new File("ks/tbl/nb-1-big-Partitions.db");

    @Test
    public void testSerializationKeepsMessages()
    {
        // JMX sends the failure of an operation to nodetool serialized
        assertSerializationKeepsMessages(new CorruptSSTableException(new FSReadError(new CorruptFileException(new CorruptBlockException(FILE, 0, 1), FILE), FILE), FILE));
        assertSerializationKeepsMessages(new FSWriteError(new CorruptBlockException(FILE, 0, 1), FILE));
    }

    private static void assertSerializationKeepsMessages(Throwable failure)
    {
        Throwable read = SerializationUtils.roundtrip(failure);
        for (Throwable expected = failure; expected != null; expected = expected.getCause(), read = read.getCause())
        {
            assertEquals(expected.getClass(), read.getClass());
            assertEquals(expected.getMessage(), read.getMessage());
            assertEquals(expected.toString(), read.toString());
        }
    }
}
