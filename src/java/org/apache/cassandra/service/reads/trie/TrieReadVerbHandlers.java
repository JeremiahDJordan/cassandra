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

package org.apache.cassandra.service.reads.trie;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;

/// Verb handler registry for `TRIE_READ_REQ`, `TRIE_RANGE_REQ`, and `TRIE_DELETION_CHECK_REQ`.
public final class TrieReadVerbHandlers
{
    public static volatile IVerbHandler<ReadCommand> readHandler = TrieReadVerbHandlers::unimplementedRead;
    public static volatile IVerbHandler<TrieDeletionCheckRequest> deletionCheckHandler = TrieReadVerbHandlers::unimplementedDeletionCheck;

    public static final IVerbHandler<ReadCommand> READ_DISPATCHER = msg -> readHandler.doVerb(msg);
    public static final IVerbHandler<TrieDeletionCheckRequest> DELETION_CHECK_DISPATCHER = msg -> deletionCheckHandler.doVerb(msg);

    private TrieReadVerbHandlers()
    {
    }

    private static void unimplementedRead(Message<ReadCommand> message)
    {
        throw new UnsupportedOperationException("Trie read verb handler is not installed");
    }

    private static void unimplementedDeletionCheck(Message<TrieDeletionCheckRequest> message)
    {
        throw new UnsupportedOperationException("Trie deletion-check verb handler is not installed");
    }
}
