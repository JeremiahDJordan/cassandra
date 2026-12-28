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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

import org.apache.cassandra.io.tries.IncrementalTrieWriter;
import org.apache.cassandra.io.tries.TrieSerializer;
import org.apache.cassandra.io.tries.Walker;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexOutput;

/**
 * Page-aligned shortest-prefix separator upper trie mapping leaf-block separators to block offsets.
 */
public final class V10UpperTrie
{
    private static final int MAX_WALK_DEPTH = 1024 + 64;

    private V10UpperTrie()
    {
    }

    /**
     * Writes the page-aligned separator trie into {@code output} and returns the root offset.
     */
    public static long write(IndexOutput output, List<byte[]> separators, long[] blockStarts, int numBlocks) throws IOException
    {
        V10PageCursor.PageAwareOutput out = new V10PageCursor.PageAwareOutput(output);
        try (IncrementalTrieWriter<Long> writer = IncrementalTrieWriter.open(TrieSerializer.LONG_SERIALIZER, out, ByteComparable.Version.OSS50))
        {
            for (int i = 0; i < numBlocks; i++)
                writer.add(ByteComparable.preencoded(ByteComparable.Version.OSS50, separators.get(i)), blockStarts[i]);
            return writer.complete();
        }
    }

    /**
     * Reusable floor walker over a page-aligned upper separator trie.
     */
    public static final class FloorWalker extends Walker<FloorWalker>
    {
        private final long treeLength;
        private final String filePath;

        public FloorWalker(V10PageCursor.InputRebufferer source, long root, long treeLength, String filePath)
        {
            super(source, root, ByteComparable.Version.OSS50);
            this.treeLength = treeLength;
            this.filePath = filePath;
        }

        public long floor(byte[] key, int off, int len) throws IOException
        {
            try
            {
                return floorUnchecked(key, off, len);
            }
            catch (UncheckedIOException e)
            {
                throw e.getCause();
            }
        }

        private long floorUnchecked(byte[] key, int off, int len) throws CorruptIndexException
        {
            long lesserNode = NONE;
            long prefixNodePos = NONE;
            goChecked(root);

            int end = off + len;
            for (int i = off; i < end; i++)
            {
                if (hasPayload())
                {
                    prefixNodePos = position;
                    lesserNode = NONE;
                }
                int b = key[i] & 0xFF;
                int s = search(b);
                long lt = lesserTransition(s, NONE);
                if (lt != NONE)
                    lesserNode = lt;
                if (s < 0)
                    return resolveTarget(lesserNode, prefixNodePos);
                goChecked(transition(s));
            }

            if (hasPayload())
                return readCurrentPayload();
            return resolveTarget(lesserNode, prefixNodePos);
        }

        private long resolveTarget(long lesserNode, long prefixNodePos) throws CorruptIndexException
        {
            if (lesserNode != NONE)
            {
                goChecked(lesserNode);
                for (int steps = 0; steps < MAX_WALK_DEPTH; steps++)
                {
                    long last = lastTransition();
                    if (last == NONE)
                        return readCurrentPayload();
                    goChecked(last);
                }
                throw new CorruptIndexException("Upper trie descent exceeded max depth", filePath);
            }
            if (prefixNodePos == NONE)
                throw new CorruptIndexException("Upper trie floor walk reached node without predecessor payload", filePath);
            goChecked(prefixNodePos);
            return readCurrentPayload();
        }

        private void goChecked(long pos) throws CorruptIndexException
        {
            if (pos < 0L || pos >= treeLength)
                throw new CorruptIndexException("Upper trie pointer out of bounds: " + pos, filePath);
            go(pos);
        }

        private long readCurrentPayload() throws CorruptIndexException
        {
            int flags = payloadFlags();
            if (flags <= 0 || flags > Long.BYTES)
                throw new CorruptIndexException("Invalid upper trie payload flags " + flags, filePath);
            int pPos = payloadPosition();
            if (pPos < 0 || pPos + flags > buf.limit())
                throw new CorruptIndexException("Truncated upper trie payload at " + position, filePath);
            return SizedInts.read(buf, pPos, flags);
        }
    }
}
