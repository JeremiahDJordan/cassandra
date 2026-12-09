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
package org.apache.cassandra.db.commitlog;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.junit.Before;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import net.openhft.chronicle.core.util.ThrowingFunction;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.security.EncryptionContextGenerator;

/**
 * The tests of {@link UncompressedSegmentTest} on compressed and encrypted segments.
 */
@RunWith(Parameterized.class)
public class FileDirectSegmentTest extends UncompressedSegmentTest
{
    @Parameterized.Parameter
    public boolean encrypted;

    @Parameterized.Parameters(name = "encrypted={0}")
    public static Collection<Object[]> parameters()
    {
        return List.of(new Object[]{ false }, new Object[]{ true });
    }

    @Before
    public void before() throws IOException
    {
        DatabaseDescriptor.setCommitLogCompression(encrypted ? null : new ParameterizedClass(LZ4Compressor.class.getName(), Collections.emptyMap()));
        DatabaseDescriptor.setEncryptionContext(encrypted ? EncryptionContextGenerator.createContext(true) : EncryptionContextGenerator.createDisabledContext());
        CommitLog.instance.resetUnsafe(true);
    }

    @Override
    FileDirectSegment segment(ThrowingFunction<Path, FileChannel, IOException> channelFactory)
    {
        AbstractCommitLogSegmentManager manager = CommitLog.instance.getSegmentManager();
        return encrypted ? new EncryptedSegment(CommitLog.instance, manager, channelFactory)
                         : new CompressedSegment(CommitLog.instance, manager, channelFactory);
    }
}
