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
package org.apache.cassandra.service.reads.sorted;

import java.io.IOException;

import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.IVerbHandler;

/**
 * Tells a replica that the coordinator doesn't need the reads for a page any more. It has no answer, and does nothing when
 * they have ended.
 */
public final class SortedReadStop
{
    public static final IVersionedSerializer<SortedReadStop> serializer = new Serializer();
    public static final IVerbHandler<SortedReadStop> handler = message -> SortedReadVerbHandler.instance.stop(message.from(), message.payload.page);

    private final long page;

    SortedReadStop(long page)
    {
        this.page = page;
    }

    private static final class Serializer implements IVersionedSerializer<SortedReadStop>
    {
        @Override
        public void serialize(SortedReadStop stop, DataOutputPlus out, int version) throws IOException
        {
            SortedReadCommand.checkVersion(version);
            out.writeUnsignedVInt(stop.page);
        }

        @Override
        public SortedReadStop deserialize(DataInputPlus in, int version) throws IOException
        {
            return new SortedReadStop(in.readUnsignedVInt());
        }

        @Override
        public long serializedSize(SortedReadStop stop, int version)
        {
            return TypeSizes.sizeofUnsignedVInt(stop.page);
        }
    }
}
