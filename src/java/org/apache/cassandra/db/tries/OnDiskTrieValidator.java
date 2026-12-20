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

package org.apache.cassandra.db.tries;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Strictly iterative O(N) structural validator for untrusted client-supplied [OnDiskDeletionAwareTrie] payloads.
///
/// Enforces:
/// 1. Disjoint post-order tree: every on-disk node is visited at most once across both the live trie and any
///    root deletion branch, and every child node offset is strictly smaller than its parent's (no cycles, no DAG
///    sharing, no exponential blowup).
/// 2. Strictly ascending child transition bytes at every depth.
/// 3. Bounded path depth (`<= maxDepth`).
/// 4. Deletion branch pointers permitted only at the partition root (`depth == 0`).
public final class OnDiskTrieValidator
{
    private static final Object PRESENT = new Object();

    private static final OnDiskCursor.DataDeserializer<Object> SKIPPING_DESERIALIZER = (DataInputPlus in, int length) -> {
        if (length < 0)
            throw new IllegalArgumentException("Negative trie payload length: " + length);
        if (length > 0)
            in.skipBytesFully(length);
        return PRESENT;
    };

    @FunctionalInterface
    public interface LiveEntryVisitor
    {
        void visit(byte[] keyBytes, int keyLen, Object content);
    }

    private OnDiskTrieValidator()
    {
    }

    /// Validates the structural invariants of `trieBytes` and returns `true` when the root carries a deletion branch.
    public static boolean validateDeletionAwareStructure(ByteBuffer trieBytes,
                                                         ByteComparable.Version version,
                                                         int maxDepth)
    {
        return validateDeletionAwareAndWalkLive(trieBytes, version, maxDepth, SKIPPING_DESERIALIZER, null, null);
    }

    /// Validates the structural invariants of `trieBytes` in a single pass while invoking `liveVisitor` for each
    /// live-branch node that carries content. When the root carries a deletion branch, its structure is validated
    /// (including disjointness from the live branch) and `onRootDelBranch` is invoked at depth 0 before descending
    /// into live children.
    public static boolean validateDeletionAwareAndWalkLive(ByteBuffer trieBytes,
                                                           ByteComparable.Version version,
                                                           int maxDepth,
                                                           OnDiskCursor.DataDeserializer<Object> liveDeserializer,
                                                           Runnable onRootDelBranch,
                                                           LiveEntryVisitor liveVisitor)
    {
        int len = trieBytes.remaining();
        if (len <= 0)
            throw new IllegalArgumentException("Empty on-disk trie payload");

        int effectiveMaxDepth = Math.min(maxDepth, len);
        RebuffererFactory rebufferer = new ByteBufferRebufferer(trieBytes);
        BitSet visitedNodes = new BitSet(len);
        int initialCap = Math.min(effectiveMaxDepth + 2, 16);
        long[] nodePosAtDepth = new long[initialCap];
        int[] lastTransitionAtDepth = new int[initialCap];
        lastTransitionAtDepth[0] = -1;
        boolean hasRootDelBranch = false;
        TriePathReconstructor path = liveVisitor != null ? new TriePathReconstructor() : null;

        try (OnDiskCursor<Object> cursor = new OnDiskCursor<>(liveDeserializer,
                                                              rebufferer,
                                                              version,
                                                              Direction.FORWARD,
                                                              OnDiskCursor.ContentStyle.ALTERNATE_BRANCH,
                                                              len))
        {
            long pos = cursor.encodedPosition();
            int prevDepth = -1;
            int steps = 0;
            int maxSteps = Math.max(64, len * 4 + 16);

            while (!Cursor.isExhausted(pos))
            {
                if (++steps > maxSteps)
                    throw new IllegalArgumentException("Trie walk exceeded linear step budget");

                int depth = Cursor.depth(pos);
                if (Cursor.isOnReturnPath(pos))
                    throw new IllegalArgumentException("Unexpected return-path position in live trie");
                if (depth < 0 || depth > effectiveMaxDepth)
                    throw new IllegalArgumentException("Trie depth " + depth + " exceeds maxDepth " + effectiveMaxDepth);
                if (prevDepth >= 0 && depth > prevDepth + 1)
                    throw new IllegalArgumentException("Unexpected depth jump in trie walk: " + prevDepth + " -> " + depth);

                if (depth + 1 >= nodePosAtDepth.length)
                {
                    int newLen = Math.min(effectiveMaxDepth + 2, Math.max(depth + 2, nodePosAtDepth.length * 2));
                    nodePosAtDepth = Arrays.copyOf(nodePosAtDepth, newLen);
                    lastTransitionAtDepth = Arrays.copyOf(lastTransitionAtDepth, newLen);
                }

                long fullNodePos = cursor.currentFullNodePostCodePos;
                if (fullNodePos < 0 || fullNodePos >= len)
                    throw new IllegalArgumentException("Out-of-bounds trie node position: " + fullNodePos);

                if (depth > 0)
                {
                    int transition = Cursor.incomingTransition(pos);
                    if (depth <= prevDepth)
                    {
                        if (transition <= lastTransitionAtDepth[depth])
                            throw new IllegalArgumentException("Non-ascending trie transition at depth " + depth + ": " + transition + " <= " + lastTransitionAtDepth[depth]);
                    }
                    lastTransitionAtDepth[depth] = transition;
                    if (path != null)
                    {
                        path.keyPos = depth - 1;
                        path.addPathByte(transition);
                    }
                }
                else if (path != null)
                {
                    path.keyPos = 0;
                }
                lastTransitionAtDepth[depth + 1] = -1;

                long postPrefixPos = cursor.postCodePos;
                if (postPrefixPos < 0 || postPrefixPos >= len)
                    throw new IllegalArgumentException("Out-of-bounds post-prefix trie node position: " + postPrefixPos);

                if (depth == 0)
                {
                    markVisitedUnique(visitedNodes, fullNodePos, "Duplicate/shared trie root node");
                    if (postPrefixPos != fullNodePos)
                    {
                        if (postPrefixPos >= fullNodePos)
                            throw new IllegalArgumentException("Non-post-order prefix target at root: target=" + postPrefixPos + " >= prefix=" + fullNodePos);
                        markVisitedUnique(visitedNodes, postPrefixPos, "DAG-shared prefix target at root");
                    }
                    nodePosAtDepth[0] = fullNodePos;
                    long rootDelBranch = cursor.alternateBranch();
                    if (rootDelBranch != OnDiskCursor.NO_CHILD)
                    {
                        if (rootDelBranch <= 0 || rootDelBranch > len)
                            throw new IllegalArgumentException("Out-of-bounds root deletion branch offset: " + rootDelBranch);
                        validateSingleTree(rebufferer,
                                           version,
                                           OnDiskCursor.ContentStyle.RANGE,
                                           rootDelBranch,
                                           len,
                                           effectiveMaxDepth,
                                           visitedNodes,
                                           false);
                        hasRootDelBranch = true;
                        if (onRootDelBranch != null)
                            onRootDelBranch.run();
                    }
                }
                else
                {
                    long parentPos = nodePosAtDepth[depth - 1];
                    if (fullNodePos != parentPos)
                    {
                        if (fullNodePos >= parentPos)
                            throw new IllegalArgumentException("Non-post-order child node pointer: child=" + fullNodePos + " >= parent=" + parentPos);
                        markVisitedUnique(visitedNodes, fullNodePos, "DAG-shared trie node");
                        if (postPrefixPos != fullNodePos)
                        {
                            if (postPrefixPos >= fullNodePos)
                                throw new IllegalArgumentException("Non-post-order prefix target: target=" + postPrefixPos + " >= prefix=" + fullNodePos);
                            markVisitedUnique(visitedNodes, postPrefixPos, "DAG-shared prefix target");
                        }
                    }
                    nodePosAtDepth[depth] = fullNodePos;

                    if (cursor.alternateBranch() != OnDiskCursor.NO_CHILD)
                        throw new IllegalArgumentException("Deletion branch is only permitted at partition root (found at depth " + depth + ")");
                }

                Object content = BasicCursor.content(cursor, pos);
                if (liveVisitor != null && content != null)
                    liveVisitor.visit(path.keyBytes, path.keyPos, content);

                prevDepth = depth;
                pos = cursor.advance();
            }
        }
        return hasRootDelBranch;
    }

    private static long validateSingleTree(RebuffererFactory rebufferer,
                                           ByteComparable.Version version,
                                           OnDiskCursor.ContentStyle style,
                                           long rootPos,
                                           int bufLen,
                                           int effectiveMaxDepth,
                                           BitSet visitedNodes,
                                           boolean allowRootAlternateBranch)
    {
        int initialCap = Math.min(effectiveMaxDepth + 2, 16);
        long[] nodePosAtDepth = new long[initialCap];
        int[] lastTransitionAtDepth = new int[initialCap];
        lastTransitionAtDepth[0] = -1;
        long rootAlternateBranch = OnDiskCursor.NO_CHILD;

        try (OnDiskCursor<Object> cursor = new OnDiskCursor<>(SKIPPING_DESERIALIZER,
                                                              rebufferer,
                                                              version,
                                                              Direction.FORWARD,
                                                              style,
                                                              rootPos))
        {
            long pos = cursor.encodedPosition();
            int prevDepth = -1;
            int steps = 0;
            // Each node byte can be stepped at most twice (descent + return path in RANGE).
            int maxSteps = Math.max(64, bufLen * 4 + 16);

            while (!Cursor.isExhausted(pos))
            {
                if (++steps > maxSteps)
                    throw new IllegalArgumentException("Trie walk exceeded linear step budget");

                int depth = Cursor.depth(pos);
                if (depth < 0 || depth > effectiveMaxDepth)
                    throw new IllegalArgumentException("Trie depth " + depth + " exceeds maxDepth " + effectiveMaxDepth);

                if (depth + 1 >= nodePosAtDepth.length)
                {
                    int newLen = Math.min(effectiveMaxDepth + 2, Math.max(depth + 2, nodePosAtDepth.length * 2));
                    nodePosAtDepth = Arrays.copyOf(nodePosAtDepth, newLen);
                    lastTransitionAtDepth = Arrays.copyOf(lastTransitionAtDepth, newLen);
                }

                boolean isReturn = Cursor.isOnReturnPath(pos);
                boolean isReturnRevisit = isReturn && OnDiskReadNodeType.isReturnPathEntry(cursor.nodeCode);
                if (isReturnRevisit)
                {
                    if (depth > prevDepth)
                        throw new IllegalArgumentException("Invalid return-path depth transition: " + depth + " > " + prevDepth);
                    if (depth > 0 && Cursor.incomingTransition(pos) != lastTransitionAtDepth[depth])
                        throw new IllegalArgumentException("Mismatched return-path transition at depth " + depth);
                }
                else
                {
                    long fullNodePos = cursor.currentFullNodePostCodePos;
                    if (fullNodePos < 0 || fullNodePos >= bufLen)
                        throw new IllegalArgumentException("Out-of-bounds trie node position: " + fullNodePos);

                    if (depth > 0)
                    {
                        int transition = Cursor.incomingTransition(pos);
                        if (depth <= prevDepth)
                        {
                            if (transition <= lastTransitionAtDepth[depth])
                                throw new IllegalArgumentException("Non-ascending trie transition at depth " + depth + ": " + transition + " <= " + lastTransitionAtDepth[depth]);
                        }
                        lastTransitionAtDepth[depth] = transition;
                    }
                    lastTransitionAtDepth[depth + 1] = -1;

                    long postPrefixPos = cursor.postCodePos;
                    if (postPrefixPos < 0 || postPrefixPos >= bufLen)
                        throw new IllegalArgumentException("Out-of-bounds post-prefix trie node position: " + postPrefixPos);

                    if (depth == 0)
                    {
                        markVisitedUnique(visitedNodes, fullNodePos, "Duplicate/shared trie root node");
                        if (postPrefixPos != fullNodePos)
                        {
                            if (postPrefixPos >= fullNodePos)
                                throw new IllegalArgumentException("Non-post-order prefix target at root: target=" + postPrefixPos + " >= prefix=" + fullNodePos);
                            markVisitedUnique(visitedNodes, postPrefixPos, "DAG-shared prefix target at root");
                        }
                        nodePosAtDepth[0] = fullNodePos;
                        if (allowRootAlternateBranch)
                            rootAlternateBranch = cursor.alternateBranch();
                    }
                    else
                    {
                        long parentPos = nodePosAtDepth[depth - 1];
                        if (fullNodePos != parentPos)
                        {
                            if (fullNodePos >= parentPos)
                                throw new IllegalArgumentException("Non-post-order child node pointer: child=" + fullNodePos + " >= parent=" + parentPos);
                            markVisitedUnique(visitedNodes, fullNodePos, "DAG-shared trie node");
                            if (postPrefixPos != fullNodePos)
                            {
                                if (postPrefixPos >= fullNodePos)
                                    throw new IllegalArgumentException("Non-post-order prefix target: target=" + postPrefixPos + " >= prefix=" + fullNodePos);
                                markVisitedUnique(visitedNodes, postPrefixPos, "DAG-shared prefix target");
                            }
                        }
                        nodePosAtDepth[depth] = fullNodePos;

                        if (allowRootAlternateBranch && cursor.alternateBranch() != OnDiskCursor.NO_CHILD)
                            throw new IllegalArgumentException("Deletion branch is only permitted at partition root (found at depth " + depth + ")");
                    }
                }

                BasicCursor.content(cursor, pos);

                prevDepth = depth;
                pos = cursor.advance();
            }
        }
        return rootAlternateBranch;
    }

    private static void markVisitedUnique(BitSet visitedNodes, long pos, String message)
    {
        int idx = (int) pos;
        if (visitedNodes.get(idx))
            throw new IllegalArgumentException(message + " at position " + pos);
        visitedNodes.set(idx);
    }
}
