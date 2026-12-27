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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.agrona.DirectBuffer;

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.vint.VIntCoding;

public class OnDiskCursor<T> implements Cursor<T>
{
    /// Value returned by node implementations when they don't have further children when
    /// asked to advance or skip. Must compare smaller than valid encoded positions.
    public static final long NO_CHILD = Long.MIN_VALUE;

    /// What the two content slots of the nodes of an on-disk trie hold, and on which path of a walk their content is
    /// presented. The readers and the writers are both given it. See [OnDiskTrie.md](./OnDiskTrie.md) for the slots,
    /// and "Stopping on the ascent path" in [Trie.md](./Trie.md) for why only range tries can use both.
    public enum ContentStyle
    {
        /// A plain unordered trie: content in the descent-side slot only, presented on the descent path in both
        /// directions.
        UNORDERED,
        /// A plain ordered trie: content in the descent-side slot only, presented on the descent path in forward walks
        /// and on the return path in reverse ones.
        ORDERED,
        /// A range trie: content in both slots, presented on the path of the slot's name in forward walks and on the
        /// other path in reverse ones.
        RANGE,
        /// The live trie of a deletion-aware trie: unordered content in the descent-side slot, and the pointer to the
        /// node's deletion branch in the ascent-side slot.
        ALTERNATE_BRANCH
    }

    public OnDiskCursor(DataDeserializer<T> deserializer,
                        RebuffererFactory rebuffererFactory,
                        ByteComparable.Version byteComparableVersion,
                        Direction direction,
                        ContentStyle contentStyle,
                        long root)
    {
        this(deserializer, rebuffererFactory, byteComparableVersion, direction, contentStyle);
        try
        {
            descendInto(Cursor.rootPosition(direction), root);
        }
        catch (Throwable t)
        {
            releaseBuffers();
            throw t;
        }
    }

    /// Start at a node given as the pair that identifies it, as [#currentFullNodePostCodePos] and
    /// [#currentFullNodeCode] hold it. Used for tails, whose root can be a position inside a chain node, which has
    /// no code byte of its own in the file.
    public OnDiskCursor(OnDiskCursor<T> source, Direction direction)
    {
        this(source.rdr.deserializer,
             source.rebuffererFactory,
             source.byteComparableVersion,
             direction,
             source.contentStyle,
             source.currentFullNodePostCodePos,
             source.currentFullNodeCode,
             source.crcVerified,
             null,
             -1);
    }

    /// `crcVerified` is that of the cursor that was at the node, which has read `content` from the payload at `payloadStart` if that
    /// is not null.
    OnDiskCursor(DataDeserializer<T> deserializer,
                 RebuffererFactory rebuffererFactory,
                 ByteComparable.Version byteComparableVersion,
                 Direction direction,
                 ContentStyle contentStyle,
                 long postCodePos,
                 int nodeCode,
                 boolean crcVerified,
                 @Nullable T content,
                 long payloadStart)
    {
        this(deserializer, rebuffererFactory, byteComparableVersion, direction, contentStyle);
        this.crcVerified = crcVerified;
        rdr.knownContent = content;
        rdr.knownPayloadStart = payloadStart;
        try
        {
            descendInto(Cursor.rootPosition(direction), postCodePos, nodeCode);
        }
        catch (Throwable t)
        {
            releaseBuffers();
            throw t;
        }
    }

    /// A cursor that is not yet positioned: for a subclass that descends into its root itself, once the fields its
    /// overrides use are set, or to read nodes that are given to it, as a closed range cursor does in
    /// [OnDiskBaseRangeCursor#getNearestContent]. A subclass must release the buffers with [#releaseBuffers] if the
    /// descent fails, as the constructors above do.
    OnDiskCursor(DataDeserializer<T> deserializer,
                 RebuffererFactory rebuffererFactory,
                 ByteComparable.Version byteComparableVersion,
                 Direction direction,
                 ContentStyle contentStyle)
    {
        this.rebuffererFactory = rebuffererFactory;
        this.rebufferer = rebuffererFactory.instantiateRebufferer(false);
        this.currentBH = Rebufferer.EMPTY;
        this.currentBuffer = currentBH.buffer();
        this.currentBufferOffset = 0;
        this.rdr = new SharedStream(deserializer);
        this.byteComparableVersion = byteComparableVersion;
        this.contentStyle = contentStyle;
        this.nodeTypes = deserializer.isCompact() ? OnDiskReadNodeType.COMPACT_TYPES : OnDiskReadNodeType.TYPES;
        this.swapContentSides = (contentStyle == ContentStyle.ORDERED || contentStyle == ContentStyle.RANGE) && !direction.isForward();
    }

    class SharedStream extends RebufferingInputStream
    {
        DataDeserializer<T> deserializer;
        /// The total length of the payloads handed to the deserializer.
        long payloadBytes;
        /// Where the last payload that was read starts.
        long payloadStart = -1;
        /// Content that was read before from the payload that starts at `knownPayloadStart`, or null if there is none.
        @Nullable
        T knownContent;
        long knownPayloadStart = -1;
        /// The bytes of the last raw payload that is not in the file as one piece.
        private byte[] rawPayload = new byte[0];

        protected SharedStream(DataDeserializer<T> deserializer)
        {
            super(currentBuffer);
            this.deserializer = deserializer;
        }

        @Override
        protected void reBuffer() throws IOException
        {
            seekTo(currentBufferOffset + buffer.position());
        }

        private void seekTo(long pos)
        {
            OnDiskCursor.this.seekTo(pos + 1);
            buffer = currentBuffer;
            buffer.position((int) (pos - currentBufferOffset));
        }

        long position()
        {
            return currentBufferOffset + buffer.position();
        }

        boolean isCrcVerified()
        {
            return crcVerified;
        }

        ByteBuffer currentBufferSlice(int length)
        {
            if ((!buffer.isDirect() && !(rebuffererFactory instanceof ByteBufferRebufferer)) || buffer.remaining() < length)
                return null;
            int pos = buffer.position();
            ByteBuffer slice = buffer.isDirect() ? buffer.asReadOnlyBuffer() : buffer.duplicate();
            slice.limit(pos + length);
            buffer.position(pos + length);
            return slice;
        }

        /// Drop the reference to the cursor's buffer when the cursor gives it back.
        void releaseBuffer()
        {
            buffer = Rebufferer.EMPTY.buffer();
        }

        public T deserialize(long startPos, int len)
        {
            return deserialize(startPos, len, false);
        }

        /// Reads the content of `len` bytes at `startPos`, before which [OnDiskCompactNodes#OMITTED_BYTE] comes if `omitsByte`.
        @SuppressWarnings("unchecked")
        T deserialize(long startPos, int len, boolean omitsByte)
        {
            payloadBytes += len;
            payloadStart = startPos;
            if (startPos == knownPayloadStart && !rawPayloadMode)
                return knownContent;
            seekTo(startPos);
            try
            {
                if (omitsByte)
                {
                    if (!rawPayloadMode)
                        return deserializer.deserialize(OnDiskCompactNodes.OMITTED_BYTE, this, len);
                    if (len >= maxRawPayloadLength)
                        throw new IOException("Payload of " + len + " bytes at " + startPos + " exceeds the limit of " + maxRawPayloadLength);
                    if (rawPayload.length <= len)
                        rawPayload = new byte[(int) Math.min(Math.max(64, 2L * len), maxRawPayloadLength)];
                    rawPayload[0] = OnDiskCompactNodes.OMITTED_BYTE;
                    readFully(rawPayload, 1, len);
                    return (T) ByteBuffer.wrap(rawPayload, 0, len + 1);
                }
                if (rawPayloadMode)
                {
                    if (len > maxRawPayloadLength)
                        throw new IOException("Payload of " + len + " bytes at " + startPos + " exceeds the limit of " + maxRawPayloadLength);
                    return (T) readSliceOrCopy(this, len);
                }
                return deserializer.deserialize(this, len);
            }
            catch (VIntCoding.VIntOutOfRangeException e)
            {
                throw new UncheckedIOException(new IOException(e));
            }
            catch (IOException e)
            {
                // A rebuffering failure arrives already wrapped, so this is the deserializer rejecting the
                // bytes it was given -- which, for a commit-log record or a message payload, can be corrupt.
                // Present it the way the corruption checks in this class do, as an unchecked wrapper the
                // callers can unwrap back into the IOException it is.
                throw new UncheckedIOException(e);
            }
        }
    }

    public interface DataDeserializer<T> extends OnDiskTrieWriter.NodeFormat
    {
        T deserialize(DataInputPlus rdr, int length) throws IOException;

        /// Reads content that was written without its first byte (see [OnDiskTrieWriter.DataSerializer#serializeLeaf]), which
        /// is given as `first`. The rest of it is `length` bytes.
        default T deserialize(int first, DataInputPlus rdr, int length) throws IOException
        {
            throw new IOException("Unexpected leaf without the first byte of its content");
        }

        /// `deserializer` for a trie with compact nodes, all of whose leaves have the first byte of their content.
        static <T> DataDeserializer<T> compact(DataDeserializer<T> deserializer)
        {
            return new DataDeserializer<>()
            {
                @Override
                public T deserialize(DataInputPlus rdr, int length) throws IOException
                {
                    return deserializer.deserialize(rdr, length);
                }

                @Override
                public boolean isCompact()
                {
                    return true;
                }
            };
        }

        /// If this is for deletions, the deserializer for the deletion branch of a node with the given live content.
        default DataDeserializer<T> forBranchOf(@Nullable Object nodeContent)
        {
            return this;
        }
    }

    /// The position in the trie of the next byte the reader handed to a [DataDeserializer] reads, for a deserializer
    /// that checks how much of its payload it has read.
    ///
    /// Valid only for the stream this cursor hands a [DataDeserializer], which it casts to the cursor's shared
    /// stream; it exists so that a deserializer can check it consumed exactly the payload length it was given. Any
    /// other stream throws a `ClassCastException`.
    public static long position(DataInputPlus rdr)
    {
        return ((OnDiskCursor<?>.SharedStream) rdr).position();
    }

    /// Whether all that the cursor `rdr` belongs to has read until now, on the way to its position and of the content, was
    /// checked with checksums, so that a deserializer need not check that it is valid. `rdr` is as in [#position].
    public static boolean isCrcVerified(DataInputPlus rdr)
    {
        return ((OnDiskCursor<?>.SharedStream) rdr).isCrcVerified();
    }

    /// Makes the cursor that `rdr` belongs to, and the tails taken from it, read content with `deserializer` from now on.
    /// For a deserializer of content that says how what is below it is encoded, which a cursor reaches first unless the
    /// trie is an ordered or range one.
    @SuppressWarnings("unchecked")
    public static <T> void replaceDeserializer(DataInputPlus rdr, DataDeserializer<T> deserializer)
    {
        ((OnDiskCursor<T>.SharedStream) rdr).deserializer = deserializer;
    }

    /// Copies `length` bytes that start at `position`, which [#position] gave for `rdr` before.
    public static ByteBuffer readAt(DataInputPlus rdr, long position, int length) throws IOException
    {
        ((OnDiskCursor<?>.SharedStream) rdr).seekTo(position);
        return ByteBufferUtil.read(rdr, length);
    }

    /// Reads `length` bytes from `rdr`, returning a read-only zero-copy view of the cursor's current direct rebufferer
    /// buffer when all `length` bytes lie within it, or a fresh heap buffer if the buffer is on-heap or the value spans
    /// a chunk boundary. Safe only for leaf values with no nested deletion branch (e.g. cell values), because loading a
    /// prefix node with a deletion branch may seek before returning. The returned direct view is valid only until the
    /// cursor advances or closes.
    public static ByteBuffer readSliceOrCopy(DataInputPlus rdr, int length) throws IOException
    {
        if (length == 0)
            return ByteBufferUtil.EMPTY_BYTE_BUFFER;
        if (rdr instanceof OnDiskCursor<?>.SharedStream)
        {
            OnDiskCursor<?>.SharedStream stream = (OnDiskCursor<?>.SharedStream) rdr;
            ByteBuffer buf = stream.currentBufferSlice(length);
            if (buf != null)
                return buf;
        }
        return ByteBufferUtil.read(rdr, length);
    }

    final SharedStream rdr;
    private boolean rawPayloadMode;
    private int maxRawPayloadLength;

    /// The total length of the payloads this cursor has read.
    long payloadBytesRead()
    {
        return rdr.payloadBytes;
    }

    /// The trie's buffer source, shared by all its cursors and needed to make further cursors over the same trie.
    final RebuffererFactory rebuffererFactory;
    /// Active rebufferer backing [#currentBH].
    ///
    /// A cursor holds on to the data it was given until it has to move off it, and more than one cursor is live at a
    /// time in normal use: a deletion branch cursor is taken while its parent is still walking, and merges and slices
    /// hold several. For single-buffer rebufferers (e.g. a [org.apache.cassandra.io.util.ChunkReader] without a shared
    /// cache), a cursor owns up to `RETAINED_CHUNKS + 1` rebufferers, swapping this field with [#cachedRebufferers] on
    /// retained-chunk hits and evictions, and closes all of them in [#releaseBuffers].
    ///
    /// A factory that hands itself out -- [org.apache.cassandra.io.util.ByteBufferRebufferer] over a commit-log record
    /// or a message payload -- is shared between readers by design and owns no per-cursor buffer; its `closeReader` is
    /// a no-op, so the same take-and-give-back works for it.
    ///
    /// Null once the cursor has been closed, which is what makes [#close] idempotent.
    Rebufferer rebufferer;
    final ByteComparable.Version byteComparableVersion;
    final ContentStyle contentStyle;
    final boolean swapContentSides;
    private final OnDiskReadNodeType[] nodeTypes;


    Rebufferer.BufferHolder currentBH;
    ByteBuffer currentBuffer;
    long currentBufferOffset;
    /// See [#isCrcVerified(DataInputPlus)].
    boolean crcVerified = true;

    /// Small MRU cache of recently visited chunks so post-order trie walks do not re-fetch or re-decompress the parent
    /// chunk on every child step. Allocated lazily on the first chunk switch, and not used if the rebufferer
    /// [retains the chunks itself][Rebufferer#retainsChunks].
    private static final int RETAINED_CHUNKS = 3;
    private Rebufferer.BufferHolder[] cachedBHs;
    private ByteBuffer[] cachedBuffers;
    private long[] cachedOffsets;
    private Rebufferer[] cachedRebufferers;
    private int cachedCount;

    private static final long[] EMPTY_STACK = new long[0];
    private static final int INITIAL_STACK_LENGTH = 3 * 16;

    long[] stack = EMPTY_STACK;
    int stackLength;

    T content = null;
    OnDiskReadNodeType currentImpl;
    long currentEncodedPosition;
    long postCodePos;
    long nodeImplData;
    int nodeCode;

    /// The node the cursor is positioned on, as the pair that identifies it: the position just after its code byte,
    /// and that code. A chain node steps through its bytes without moving to a new node in the file, so the position
    /// alone does not identify where a tail taken here must start -- the code carries how much of the chain is left.
    /// Both are left alone by [#descendPostPrefix], which moves the implementation on to the node a prefix points to
    /// while the cursor stays on the prefix.
    ///
    /// This is never a relay: relays adjust the full node pos (see [#descendPostRelay]), so that the code
    /// here is always the one that describes the node's content and children.
    long currentFullNodePostCodePos;   // for tails
    int currentFullNodeCode;

    /// The type of the node with the given code, in which only the byte that is in the file counts.
    OnDiskReadNodeType nodeType(int nodeCode)
    {
        return nodeTypes[nodeCode & OnDiskReadNodeType.CODE_MASK];
    }

    long descendInto(long encodedPosition, long nodePos)
    {
        return descendInto(encodedPosition, nodePos - 1, readByteBefore(nodePos));
    }

    long descendInto(long encodedPosition, long postCodePos, int nodeCode)
    {
        this.currentFullNodePostCodePos = postCodePos;
        this.currentFullNodeCode = nodeCode;
        this.content = null;
        // Both flags are set by the node implementation below; until they are, this node is known to have neither
        // content nor a deletion branch.
        this.currentEncodedPosition = encodedPosition & ~(MAY_HAVE_CONTENT_BIT | MAY_HAVE_DELETION_BRANCH_BIT);
        this.postCodePos = postCodePos;
        this.nodeCode = nodeCode;
        this.currentImpl = nodeType(nodeCode);
        this.currentImpl.load(this); // may modify currentEncodedPosition
        return currentEncodedPosition;
    }

    /// Moves the cursor further down inside the path of the current node of the file, to a position without content.
    void descendInside(long encodedPosition, int nodeCode)
    {
        this.content = null;
        this.currentFullNodePostCodePos = postCodePos;
        this.currentFullNodeCode = nodeCode;
        this.currentEncodedPosition = encodedPosition;
        this.nodeCode = nodeCode;
    }

    void descendPostPrefix(long nodePos)
    {
        // leave content, encodedPosition and full node pos and code unchanged
        this.nodeCode = readByteBefore(nodePos);
        this.postCodePos = nodePos - 1;
        this.currentImpl = nodeType(nodeCode);
        this.currentImpl.load(this); // may modify currentEncodedPosition
    }

    void descendPostRelay(long nodePos)
    {
        // Like the above, but if we are at the full node position, move that one too.
        // Note that we shouldn't adjust content and encodedPosition as this relay
        // may be after the prefix.
        boolean adjustFullPos = postCodePos == currentFullNodePostCodePos;

        this.nodeCode = readByteBefore(nodePos);
        this.postCodePos = nodePos - 1;

        this.currentImpl = nodeType(nodeCode);
        if (currentImpl == OnDiskReadNodeType.RELAY)
            throw corrupt("relay chain detected from " + (currentFullNodePostCodePos + 1));

        if (adjustFullPos)
        {
            currentFullNodePostCodePos = postCodePos;
            currentFullNodeCode = nodeCode;
        }
        this.currentImpl.load(this); // may modify currentEncodedPosition
    }

    void descendPostPrefixToEmpty()
    {
        this.currentImpl = OnDiskReadNodeType.LEAF;
    }

    public T content()
    {
        return content;
    }

    /// Repositions this open forward cursor as a depth-0 tail cursor rooted at its current node, reusing its active
    /// [Rebufferer] and current buffer holder so the current chunk is not re-read.
    public long resetAsTailInPlace()
    {
        assert direction() == Direction.FORWARD;
        if (Cursor.isRootPosition(currentEncodedPosition) && !rawPayloadMode)
            return currentEncodedPosition;
        stackLength = 0;
        return descendInto(Cursor.rootPosition(Direction.FORWARD), currentFullNodePostCodePos, currentFullNodeCode);
    }

    /// Like [#resetAsTailInPlace()], but switches payload reading to return raw zero-copy payload slices without
    /// invoking the typed deserializer. A payload longer than `maxPayloadLength` is refused as corrupt. A slice is only valid
    /// until the cursor moves on.
    public long resetAsRawTailInPlace(int maxPayloadLength)
    {
        this.rawPayloadMode = true;
        // The content of the current node was already read as what it is.
        this.maxRawPayloadLength = Integer.MAX_VALUE;
        long position = resetAsTailInPlace();
        this.maxRawPayloadLength = maxPayloadLength;
        return position;
    }

    /// Moves this forward cursor to `root`, the root of another trie in the same file. The content of that root must say how
    /// what is below it is encoded, if that depends on the trie (see [#replaceDeserializer]).
    long moveToTrie(long root)
    {
        assert direction() == Direction.FORWARD;
        stackLength = 0;
        return descendInto(Cursor.rootPosition(Direction.FORWARD), root);
    }

    @Override
    public long encodedPosition()
    {
        return currentEncodedPosition;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    @Override
    public long advance()
    {
        return returnOrAscend(currentImpl.advance(this));
    }

    private long returnOrAscend(long descend)
    {
        if (descend != NO_CHILD)
            return descend;
        else
            return ascend();
    }

    private long ascend()
    {
        if (stackLength <= 0)
            return exhausted();

        --stackLength;
        currentImpl = loadStackImpl(stackLength);
        return currentImpl.advance(this);
    }

    /// Move to the exhausted position, which [#encodedPosition] must then report like any other position the cursor
    /// returns: the walks that drive several cursors at once read it from there rather than from the return value.
    private long exhausted()
    {
        stackLength = 0;
        content = null;
        return currentEncodedPosition = Cursor.exhaustedPosition(currentEncodedPosition);
    }

    /// Follows the in-memory cursor's `skipTo` (see [InMemoryReadTrie]).
    ///
    /// A node is given only the target's transition, and moves to its first child at or after it. That is the target
    /// or a position after it, except when the target is the return path of the child with that transition: the
    /// return path of a node comes after the node and everything below it, so the descent stops short of the target.
    /// The target is then on the stack if it has return-path content: a node that presents content on its return path
    /// records it, as it is loaded, in a backtrack entry at the depth of its parent (see
    /// [OnDiskReadNodeType#addReturnPathBacktrack]), which is therefore the entry on top of the stack after the
    /// descent, and presents the target. If the node has no such content, the entry on top leads to the first position
    /// after the target.
    @Override
    public long skipTo(long encodedSkipPosition)
    {
        int skipTransition = Cursor.incomingTransition(encodedSkipPosition);
        if (!Cursor.ascended(encodedSkipPosition, currentEncodedPosition))
        {
            // Descent requested. Jump to the given child transition or greater, and backtrack if there's no such.
            long position = currentImpl.skipTo(this, skipTransition);
            if (Cursor.compare(position, encodedSkipPosition) >= 0)
                return position;
            // Either there is no such child (NO_CHILD compares smaller than any valid position), or the target is the
            // return path of the child we descended into, and the entry on top of the stack is the target or the first
            // position after it.
            return ascend();
        }

        // Backtrack until we reach the requested depth. A node can leave more than one entry at the depth of its
        // parent (the parent's remaining children, and the node's own return-path content, whose only child is that
        // return path, at the node's transition), so check each in turn.
        int skipDepth = Cursor.depth(encodedSkipPosition);
        while (--stackLength >= 0)
        {
            int depth = getStackDepth(stackLength);
            if (depth < skipDepth - 1)
            {
                // We ascended above the target depth, we only need to advance.
                currentImpl = loadStackImpl(stackLength);
                return currentImpl.advance(this);
            }

            if (depth == skipDepth - 1)
            {
                currentImpl = loadStackImpl(stackLength);
                long position = currentImpl.skipTo(this, skipTransition);
                if (Cursor.compare(position, encodedSkipPosition) >= 0)
                    return position;
                // We found nothing here, or descended into the child whose return path is the target and which may
                // just have added a backtrack entry for it. The next iteration of the loop will find it.
            }
        }
        return exhausted();
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        return returnOrAscend(currentImpl.advanceMultiple(this, receiver));
    }

    @Override
    public Cursor<T> tailCursor(Direction direction)
    {
        return new OnDiskCursor<>(this, direction);
    }

    public long currentNodePosition()
    {
        return currentFullNodePostCodePos + 1;
    }

    /// Whether the current node is a leaf that has the end of the path that leads to it, so that its bytes are not those of the
    /// branch below that path.
    public boolean isAtLeafWithPath()
    {
        return nodeType(currentFullNodeCode) == OnDiskReadNodeType.PATH_LEAF;
    }

    /// The position the bytes of the branch rooted at the current node start at, where [#currentNodePosition] is their
    /// end. Only for tries whose branches are written in one piece, as [ForwardOnDiskTrieWriter] and
    /// [OnDiskNodeWriterImmediate] do, and nodes with content.
    public long currentBranchStart()
    {
        return OnDiskReadNodeType.branchStart(this, currentFullNodeCode, currentFullNodePostCodePos);
    }

    /// The position the children of the current node end at, which is also where its content starts, or [#NO_CHILD] if
    /// it has no children. Only for a node that has content and no alternate branch.
    public long currentNodeChildrenEnd()
    {
        int code = currentFullNodeCode;
        if (nodeType(code) != OnDiskReadNodeType.PREFIX
            || (code & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0
            || (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) == 0)
            return NO_CHILD;
        return OnDiskReadNodeType.PREFIX.getFirstChild(this, Direction.FORWARD, code, currentFullNodePostCodePos);
    }

    /// The position of the alternate branch of the root of the trie, or [#NO_CHILD] if it has none or it's not known. The
    /// alternate branch can be written between the nodes of another branch.
    public long rootAlternateBranch()
    {
        return NO_CHILD;
    }

    /// Visits the positions of a branch.
    public interface BranchVisitor<T>
    {
        /// Called with the content of each position, or null if it has none, and its depth below the root of the branch.
        /// Returns false to stop.
        boolean visit(@Nullable T content, int depth);
    }

    private static final TransitionsReceiver NO_RECEIVER = new TransitionsReceiver()
    {
        @Override
        public void addPathByte(int nextByte)
        {
        }

        @Override
        public void addPathBytes(DirectBuffer buffer, int pos, int count)
        {
        }
    };

    /// Whether the current node has several children and no content.
    public boolean isAtFork()
    {
        return content == null && currentImpl.isFork();
    }

    /// Reads the content of the current position again, with the deserializer that the cursor has now.
    public void reloadContent()
    {
        if (content != null)
            descendInto(currentEncodedPosition, currentFullNodePostCodePos, currentFullNodeCode);
    }

    /// The deserializer that the content of the next position is read with.
    public DataDeserializer<T> contentDeserializer()
    {
        return rdr.deserializer;
    }

    public void setContentDeserializer(DataDeserializer<T> deserializer)
    {
        rdr.deserializer = deserializer;
    }

    /// Walks the branch below the current node of this forward cursor, reading its content and that of the position after it
    /// with `deserializer`, and leaves the cursor at the position after it. If `visitor` stops the walk, the cursor goes back
    /// to the current node, with the deserializer it had, and this returns false. Only for tries without content on the
    /// return path.
    public boolean leaveBranch(DataDeserializer<T> deserializer, BranchVisitor<T> visitor)
    {
        long rootPosition = currentEncodedPosition;
        int rootStackLength = stackLength;
        long rootPostCodePos = currentFullNodePostCodePos;
        int rootNodeCode = currentFullNodeCode;
        DataDeserializer<T> rootDeserializer = rdr.deserializer;

        int rootDepth = Cursor.depth(rootPosition);
        rdr.deserializer = deserializer;
        while (true)
        {
            int depth = Cursor.depth(advanceMultiple(NO_RECEIVER)) - rootDepth;
            if (depth <= 0)
                return true;
            if (!visitor.visit(content, depth))
                break;
        }

        rdr.deserializer = rootDeserializer;
        stackLength = rootStackLength;
        descendInto(rootPosition, rootPostCodePos, rootNodeCode);
        return false;
    }

    /// The part of the data from `position` on that is in one buffer, up to `end`. Valid until the next call that
    /// reads from this cursor.
    public ByteBuffer dataAt(long position, long end)
    {
        seekTo(position + 1);
        ByteBuffer data = currentBuffer.duplicate();
        int offset = (int) (position - currentBufferOffset);
        data.limit((int) Math.min(data.limit(), offset + (end - position)));
        data.position(offset);
        return data;
    }

    /// The position of the alternate branch the current node carries in its ascent-side content slot, or [#NO_CHILD]
    /// if it has none. Only meaningful when [#contentStyle] is `ALTERNATE_BRANCH`.
    long alternateBranch()
    {
        assert contentStyle == ContentStyle.ALTERNATE_BRANCH;
        return nodeType(currentFullNodeCode)
                                 .getAlternateBranch(this, currentFullNodeCode, currentFullNodePostCodePos);
    }

    long getContentAtPos(long currentPos)
    {
        int vintlen = readVIntLength(currentPos);
        int len = readContentLength(currentPos, vintlen);
        currentPos -= vintlen + len;
        content = rdr.deserialize(currentPos, len);
        if (content != null)
            currentEncodedPosition |= MAY_HAVE_CONTENT_BIT;
        return currentPos;
    }

    /// Reads the content of a leaf of the compact format without the start of its content, see [OnDiskCompactNodes#LEAVES].
    void getLeafContent(long end, int info)
    {
        if (contentStyle == ContentStyle.ORDERED || contentStyle == ContentStyle.RANGE)
            throw corrupt("ordered trie leaf without the start of its content before position " + end);
        int length = info >> OnDiskCompactNodes.CONTENT_LENGTH_SHIFT;
        if ((info & OnDiskCompactNodes.HAS_CONTENT_LENGTH) != 0)
        {
            int vintLength = readVIntLength(end);
            length = readContentLength(end, vintLength);
            end -= vintLength;
        }
        if (length > end)
            throw corrupt("content length " + length + " before position " + end);
        content = rdr.deserialize(end - length, length, true);
        if (content != null)
            currentEncodedPosition |= MAY_HAVE_CONTENT_BIT;
    }

    /// Where the content of a leaf of the compact format starts.
    long leafContentStart(long end, int info)
    {
        if ((info & OnDiskCompactNodes.HAS_CONTENT_LENGTH) == 0)
            return end - (info >> OnDiskCompactNodes.CONTENT_LENGTH_SHIFT);
        int vintLength = readVIntLength(end);
        return end - vintLength - readContentLength(end, vintLength);
    }

    final T readContentAtPos(long currentPos)
    {
        int vintlen = readVIntLength(currentPos);
        int len = readContentLength(currentPos, vintlen);
        currentPos -= vintlen + len;
        return rdr.deserialize(currentPos, len);
    }

    int getStackDepth(int stackIndex)
    {
        return (int) stack[stackIndex * 3 + 0];
    }
    int getStackNodeCode(int stackIndex)
    {
        return (int) (stack[stackIndex * 3 + 0] >> 32);
    }
    long getStackPostCodePos(int stackIndex)
    {
        return stack[stackIndex * 3 + 1];
    }
    long getStackNodeImplData(int stackIndex)
    {
        return stack[stackIndex * 3 + 2];
    }

    /// Record a node to come back to for its remaining children.
    void addBacktrack(long nodeBasePos, int nodeCode, long nodeImplData)
    {
        addBacktrack(Cursor.depth(currentEncodedPosition), nodeBasePos, nodeCode, nodeImplData);
    }

    /// Record an entry to come back to when the walk returns to the given depth. Return-path content is recorded at the
    /// depth of the parent of the position that presents it; see [OnDiskReadNodeType#addReturnPathBacktrack].
    void addBacktrack(int depth, long nodeBasePos, int nodeCode, long nodeImplData)
    {
        // store depth & nodeCode in one long, nodeBasePos, nodeImplData
        if (stack.length <= stackLength * 3)
            stack = Arrays.copyOf(stack, Math.max(INITIAL_STACK_LENGTH, stack.length * 2));
        stack[stackLength * 3 + 0] = (depth & 0xFFFFFFFFL) | (((long) nodeCode) << 32);
        stack[stackLength * 3 + 1] = nodeBasePos;
        stack[stackLength * 3 + 2] = nodeImplData;
        ++stackLength;
    }

    OnDiskReadNodeType loadStackImpl(int stackIndex)
    {
        nodeCode = getStackNodeCode(stackIndex);
        nodeImplData = getStackNodeImplData(stackIndex);
        postCodePos = getStackPostCodePos(stackIndex);
        currentEncodedPosition = Cursor.encode(getStackDepth(stackIndex), 0, Cursor.direction(currentEncodedPosition));
        return nodeType(nodeCode);
    }

    /// Read the first byte of a variable-length-encoded unsigned integer, positioned immediately before position `pos`
    /// in the file, and return the length of the encoded int.
    int readVIntLength(long pos)
    {
        seekTo(pos);
        return VIntCoding.computeUnsignedVIntSizeUnchecked(currentBuffer, (int) (pos - 1 - currentBufferOffset));
    }

    /// Read a variable-length-encoded unsigned integer with the given length (obtained using [#readVIntLength]),
    /// positioned immediately before position `pos` in the file.
    long readVInt(long pos, int vintLength)
    {
        // The longest encoding spends its whole leading byte on the length, and the remaining eight bytes carry all
        // 64 bits of the value; the shorter ones leave 8 - vintLength value bits in the leading byte.
        if (vintLength == 9)
            return readSizedInt(pos - 1, 8);
        long withMask = readSizedInt(pos, vintLength);
        return withMask & ((1L << vintLength * 7) - 1);
    }

    /// Read the length of a content item that ends immediately before `pos`, where `vintLength` is the size of the
    /// length's own encoding as given by [#readVIntLength].
    ///
    /// The bytes being read are a commit-log record or a message payload, i.e. they can be corrupt. A length that does
    /// not fit in the space before its encoding would place the item's start outside the data, so reject it here rather
    /// than let it turn into an arbitrary position to seek to.
    int readContentLength(long pos, int vintLength)
    {
        long length = readVInt(pos, vintLength);
        if (length < 0 || length > pos - vintLength || length > Integer.MAX_VALUE)
            throw corrupt("content length " + length + " before position " + pos);
        return (int) length;
    }

    static UncheckedIOException corrupt(String message)
    {
        return new UncheckedIOException(new IOException("Corrupt serialized trie: " + message));
    }

    /// Check a child pointer read from the file. Children are written before their parent, so a child must end at or
    /// before `nodeDataStart`, where the parent's own bytes begin, and after the start of the data. Every descent thus
    /// moves strictly towards the start of the data, which is what guarantees that a walk over corrupt bytes
    /// terminates: a pointer that does not would let a node be its own descendant.
    static long checkChild(long child, long nodeDataStart)
    {
        if (child <= 0 || child > nodeDataStart)
            throw corrupt("child position " + child + " outside of (0, " + nodeDataStart + "]");
        return child;
    }

    /// Reads a long int from an int array with the given number of bytes per item, where the first element of the
    /// array is an implicit 0.
    /// The parameter `pos` must point to the end of the array, where the int with index 1 ends.
    long readSizedIntImplicit0(long pos, int index, int bytes)
    {
        return index > 0 ? readSizedInt(pos - (index - 1) * bytes, bytes) : 0;
    }

    /// Read `bytes` many bytes preceding position `pos` in the file into a long unsigned integer. `bytes` is at most 8:
    /// the callers take it from a node's pointer-size bits or a vint's length, or check it, as the prefix node's
    /// [OnDiskReadNodeType#getAlternateBranch] does.
    long readSizedInt(long pos, int bytes)
    {
        seekTo(pos);
        if (pos - currentBufferOffset >= 8)
        {
            long l = currentBuffer.getLong((int) (pos - 8 -  currentBufferOffset));
            return (Long.reverseBytes(l) >>> (64 - bytes * 8));
        }
        else
            return readSizedIntByBytes(pos, bytes);
    }

    /// The sum of `count` unsigned ints of up to four bytes each, the first of which ends before `pos` and the others before it.
    long sumSizedInts(long pos, int count, int bytes)
    {
        long sum = 0;
        int inLong = Long.BYTES / bytes;
        for (; count > 0; count -= inLong)
        {
            int read = Math.min(count, inLong);
            long ints = readSizedInt(pos, read * bytes);
            pos -= read * bytes;
            switch (bytes)
            {
                case 1:
                    sum += ((ints & 0x00FF00FF00FF00FFL) + (ints >>> 8 & 0x00FF00FF00FF00FFL)) * 0x0001000100010001L >>> 48;
                    break;
                case 2:
                    ints = (ints & 0x0000FFFF0000FFFFL) + (ints >>> 16 & 0x0000FFFF0000FFFFL);
                    sum += (ints & 0xFFFFFFFFL) + (ints >>> 32);
                    break;
                default:
                    int bits = bytes * Byte.SIZE;
                    sum += (ints & (1L << bits) - 1) + (ints >>> bits);
            }
        }
        return sum;
    }

    /// [#readSizedInt] for an int that is within 8 bytes of the start of the buffer, where it cannot be read as a long.
    private long readSizedIntByBytes(long pos, int bytes)
    {
        long l = 0;
        while (bytes-- > 0)
            l = (l << 8) | readByteBefore(pos--);
        return l;
    }

    /// Read one byte positioned immediately before `filePos`.
    int readByteBefore(long filePos)
    {
        seekTo(filePos);
        return currentBuffer.get((int) (filePos - 1 - currentBufferOffset)) & 0xFF;
    }

    /// Give `receiver` the bytes `[start, start + count)` of the file.
    void addPathBytes(TransitionsReceiver receiver, long start, int count)
    {
        while (count > 0)
        {
            seekTo(start + 1);
            int offset = (int) (start - currentBufferOffset);
            int inBuffer = Math.min(count, currentBuffer.limit() - offset);
            receiver.addPathBytes(currentBuffer, offset, inBuffer);
            start += inBuffer;
            count -= inBuffer;
        }
    }

    /// Seek in the file to make the data preceding `pos` available in `currentBuffer`.
    ///
    /// The positions asked for come from the bytes being read, which can be a corrupt commit-log record or message
    /// payload, so one outside the data is rejected as corruption. The check is made again after rebuffering, because
    /// a rebufferer does not necessarily refuse such a position: [org.apache.cassandra.io.util.ByteBufferRebufferer]
    /// returns the same buffer whatever position it is asked for.
    ///
    /// A buffer can also hold data past the file's length: chunks are read in full, and cached chunks and mapped
    /// regions are shared by the readers of a file, which can have different lengths. The buffer's limit is therefore
    /// brought down to the length, so that neither the check above nor the deserializer's stream reads past it.
    void seekTo(long filePos)
    {
        // Compare with the limit, not what remains: the buffer is shared with the deserializer's stream, which moves
        // its position as it reads, and the reads here are absolute.
        long ofs = filePos - currentBufferOffset;
        if (ofs <= 0 || ofs > currentBuffer.limit())
            rebufferTo(filePos);
    }

    /// The part of [#seekTo] that runs when the data is not in the current buffer, kept apart so that the check above
    /// is small enough to be inlined into every read.
    private void rebufferTo(long filePos)
    {
        if (filePos <= 0)
            throw corrupt("read before the start of the data, at position " + filePos);
        long fileLength = rebufferer.fileLength();
        if (filePos > fileLength)
            throw corrupt("read past the end of the data, at position " + filePos + ", length " + fileLength);

        for (int i = 0; i < cachedCount; i++)
        {
            long ofs = filePos - cachedOffsets[i];
            if (ofs > 0 && ofs <= cachedBuffers[i].limit())
            {
                Rebufferer.BufferHolder hitBH = cachedBHs[i];
                ByteBuffer hitBuf = cachedBuffers[i];
                long hitOff = cachedOffsets[i];
                Rebufferer hitReb = cachedRebufferers != null ? cachedRebufferers[i] : rebufferer;
                shiftSlotsRight(i);
                storeCurrentInSlot0();
                currentBH = hitBH;
                currentBuffer = hitBuf;
                currentBufferOffset = hitOff;
                rebufferer = hitReb;
                return;
            }
        }

        if (currentBH == Rebufferer.EMPTY)
        {
            Rebufferer.BufferHolder nextBH = rebufferer.rebuffer(filePos - 1);
            installDirect(nextBH, filePos, fileLength);
            return;
        }

        if (rebufferer.retainsChunks())
        {
            Rebufferer.BufferHolder previousBH = currentBH;
            Rebufferer.BufferHolder nextBH = rebufferer.rebuffer(filePos - 1);
            installDirect(nextBH, filePos, fileLength);
            previousBH.release();
            return;
        }

        if (rebufferer.supportsConcurrentHolders())
        {
            ensureCacheArrays(false);
            Rebufferer.BufferHolder nextBH = rebufferer.rebuffer(filePos - 1);
            ByteBuffer nextBuf;
            long nextOff;
            try
            {
                nextBuf = validateBuffer(nextBH, filePos, fileLength);
                nextOff = nextBH.offset();
            }
            catch (Throwable t)
            {
                Throwables.perform(t, nextBH::release);
                throw t;
            }
            retainCurrentAndInstall(nextBH, nextBuf, nextOff, rebufferer);
        }
        else
        {
            Rebufferer targetReb;
            boolean reusingEvicted = cachedCount == RETAINED_CHUNKS;
            if (reusingEvicted)
            {
                int last = RETAINED_CHUNKS - 1;
                targetReb = cachedRebufferers[last];
                Rebufferer.BufferHolder oldBH = cachedBHs[last];
                cachedBHs[last] = Rebufferer.EMPTY;
                cachedBuffers[last] = Rebufferer.EMPTY.buffer();
                cachedOffsets[last] = 0;
                oldBH.release();
            }
            else
            {
                targetReb = rebuffererFactory.instantiateRebufferer(false);
                if (targetReb == rebufferer)
                {
                    Rebufferer.BufferHolder oldBH = currentBH;
                    currentBH = Rebufferer.EMPTY;
                    currentBuffer = currentBH.buffer();
                    currentBufferOffset = 0;
                    oldBH.release();
                    Rebufferer.BufferHolder nextBH = rebufferer.rebuffer(filePos - 1);
                    installDirect(nextBH, filePos, fileLength);
                    return;
                }
            }
            Rebufferer.BufferHolder nextBH = null;
            try
            {
                if (!reusingEvicted)
                    ensureCacheArrays(true);
                nextBH = targetReb.rebuffer(filePos - 1);
                ByteBuffer nextBuf = validateBuffer(nextBH, filePos, fileLength);
                long nextOff = nextBH.offset();
                if (reusingEvicted)
                {
                    shiftSlotsRight(RETAINED_CHUNKS - 1);
                    storeCurrentInSlot0();
                    currentBH = nextBH;
                    currentBuffer = nextBuf;
                    currentBufferOffset = nextOff;
                    rebufferer = targetReb;
                }
                else
                {
                    retainCurrentAndInstall(nextBH, nextBuf, nextOff, targetReb);
                }
            }
            catch (Throwable t)
            {
                if (nextBH != null)
                    Throwables.perform(t, nextBH::release);
                if (!reusingEvicted)
                    Throwables.perform(t, targetReb::closeReader);
                throw t;
            }
        }
    }

    private void ensureCacheArrays(boolean perSlotRebufferer)
    {
        if (cachedBHs == null)
        {
            cachedBHs = new Rebufferer.BufferHolder[RETAINED_CHUNKS];
            cachedBuffers = new ByteBuffer[RETAINED_CHUNKS];
            cachedOffsets = new long[RETAINED_CHUNKS];
            if (perSlotRebufferer)
                cachedRebufferers = new Rebufferer[RETAINED_CHUNKS];
        }
    }

    private void shiftSlotsRight(int limit)
    {
        for (int j = limit; j > 0; j--)
        {
            cachedBHs[j] = cachedBHs[j - 1];
            cachedBuffers[j] = cachedBuffers[j - 1];
            cachedOffsets[j] = cachedOffsets[j - 1];
            if (cachedRebufferers != null)
                cachedRebufferers[j] = cachedRebufferers[j - 1];
        }
    }

    private void storeCurrentInSlot0()
    {
        cachedBHs[0] = currentBH;
        cachedBuffers[0] = currentBuffer;
        cachedOffsets[0] = currentBufferOffset;
        if (cachedRebufferers != null)
            cachedRebufferers[0] = rebufferer;
    }

    private ByteBuffer validateBuffer(Rebufferer.BufferHolder bh, long filePos, long fileLength)
    {
        ByteBuffer buf = bh.buffer();
        long off = bh.offset();
        long ofs = filePos - off;
        if (ofs <= 0 || ofs > buf.limit())
            throw corrupt("read past the end of the data, at position " + filePos);
        if (off + buf.limit() > fileLength)
            buf.limit((int) (fileLength - off));
        crcVerified &= bh.isCrcVerified();
        return buf;
    }

    private void installDirect(Rebufferer.BufferHolder nextBH, long filePos, long fileLength)
    {
        try
        {
            ByteBuffer nextBuf = validateBuffer(nextBH, filePos, fileLength);
            currentBH = nextBH;
            currentBuffer = nextBuf;
            currentBufferOffset = nextBH.offset();
        }
        catch (Throwable t)
        {
            Throwables.perform(t, nextBH::release);
            throw t;
        }
    }

    private void retainCurrentAndInstall(Rebufferer.BufferHolder nextBH, ByteBuffer nextBuf, long nextOff, Rebufferer nextReb)
    {
        Rebufferer.BufferHolder evicted = null;
        int limit;
        if (cachedCount == RETAINED_CHUNKS)
        {
            evicted = cachedBHs[RETAINED_CHUNKS - 1];
            limit = RETAINED_CHUNKS - 1;
        }
        else
        {
            limit = cachedCount++;
        }
        shiftSlotsRight(limit);
        storeCurrentInSlot0();
        currentBH = nextBH;
        currentBuffer = nextBuf;
        currentBufferOffset = nextOff;
        rebufferer = nextReb;
        if (evicted != null)
            evicted.release();
    }

    /// Give this cursor's buffer back to the factory it came from. A cursor over a file holds a buffer for as long as
    /// it lives, so it must be closed or the buffer is never returned to the pool.
    ///
    /// That is all closing does. [#tailCursor] remains usable afterwards, as [Cursor#close] requires: the tail is
    /// rooted at [#currentFullNodePostCodePos] and [#currentFullNodeCode], which are plain fields, and it reads the
    /// file with a rebufferer of its own, which it takes from [#rebuffererFactory] -- never with this cursor's.
    @Override
    public void close()
    {
        releaseBuffers();
    }

    /// The part of [#close] that gives up the buffers, separated out so the constructors, here and in subclasses, can
    /// call it on a failed descent without dispatching to a subclass override on a half-built object.
    ///
    /// Idempotent, as [Cursor#close] requires: a cursor can be reached by two wrappers that each close it.
    final void releaseBuffers()
    {
        if (rebufferer == null)
            return;     // already closed
        Rebufferer.BufferHolder activeBH = currentBH;
        currentBH = Rebufferer.EMPTY;
        currentBuffer = currentBH.buffer();
        rdr.releaseBuffer();
        Rebufferer toRelease = rebufferer;
        rebufferer = null;
        Rebufferer.BufferHolder[] bhs = cachedBHs;
        Rebufferer[] rebs = cachedRebufferers;
        int count = cachedCount;
        cachedBHs = null;
        cachedBuffers = null;
        cachedOffsets = null;
        cachedRebufferers = null;
        cachedCount = 0;

        Throwable err = release(activeBH, null);
        if (bhs != null)
        {
            for (int i = 0; i < count; i++)
                err = release(bhs[i], err);
        }
        err = closeReader(toRelease, err);
        if (rebs != null)
        {
            for (int i = 0; i < count; i++)
                err = closeReader(rebs[i], err);
        }
        Throwables.maybeFail(err);
    }

    private static Throwable release(Rebufferer.BufferHolder holder, Throwable accumulate)
    {
        try
        {
            holder.release();
            return accumulate;
        }
        catch (Throwable t)
        {
            return Throwables.merge(accumulate, t);
        }
    }

    private static Throwable closeReader(Rebufferer rebufferer, Throwable accumulate)
    {
        try
        {
            rebufferer.closeReader();
            return accumulate;
        }
        catch (Throwable t)
        {
            return Throwables.merge(accumulate, t);
        }
    }

    /// Used for debugging.
    String dumpNode()
    {
        return currentImpl.dump(this);
    }

    /// Used for debugging.
    String dumpNode(long node)
    {
        try (OnDiskCursor<T> cursor = new OnDiskCursor<>(rdr.deserializer, rebuffererFactory, byteComparableVersion, direction(), contentStyle, node))
        {
            return cursor.dumpNode();
        }
    }
}
