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

package org.apache.cassandra.index.json.search;

import java.io.IOException;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.MessagingService;

/**
 * Tells a node that the coordinator doesn't need the searches for a page any more. It has no answer, and does nothing when
 * they have ended.
 */
public final class SearchStop
{
    public static final IVersionedSerializer<SearchStop> serializer = new Serializer();
    public static final IVerbHandler<SearchStop> handler = message -> NodeSearches.instance.stop(message.from(), message.payload.page);

    private final long page;

    SearchStop(long page)
    {
        this.page = page;
    }

    private static final class Serializer implements IVersionedSerializer<SearchStop>
    {
        @Override
        public void serialize(SearchStop stop, DataOutputPlus out, int version) throws IOException
        {
            // the other messages of a search have its filter, which is refused in the same way
            if (!MessagingService.supportsDataStax23Features(version))
                throw new IncompatibleMessagingVersionException("A node on messaging version " + version + " has no searches of a JSON index to stop");
            out.writeUnsignedVInt(stop.page);
        }

        @Override
        public SearchStop deserialize(DataInputPlus in, int version) throws IOException
        {
            return new SearchStop(in.readUnsignedVInt());
        }

        @Override
        public long serializedSize(SearchStop stop, int version)
        {
            return TypeSizes.sizeofUnsignedVInt(stop.page);
        }
    }
}
