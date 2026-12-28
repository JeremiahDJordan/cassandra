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
package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.CRC32;

public final class SegmentHeads
{
    private static final int PLACE_OF_VERSION = 4;
    private static final int PLACE_OF_LENGTH = 8;
    private static final int PLACE_OF_CHECKSUM = 12;

    private SegmentHeads()
    {
    }

    static int length(byte[] meta)
    {
        return ByteBuffer.wrap(meta).order(ByteOrder.LITTLE_ENDIAN).getInt(PLACE_OF_LENGTH);
    }

    /** Changes the version while keeping the checksum of the head valid. */
    public static void setVersion(Path meta, int version) throws IOException
    {
        byte[] bytes = Files.readAllBytes(meta);
        ByteBuffer file = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        file.putInt(PLACE_OF_VERSION, version);
        int length = length(bytes);
        CRC32 checksum = new CRC32();
        checksum.update(bytes, 0, PLACE_OF_CHECKSUM);
        checksum.update(bytes, PLACE_OF_CHECKSUM + Integer.BYTES, length - PLACE_OF_CHECKSUM - Integer.BYTES);
        file.putInt(PLACE_OF_CHECKSUM, (int) checksum.getValue());
        Files.delete(meta);
        Files.write(meta, bytes);
    }
}
