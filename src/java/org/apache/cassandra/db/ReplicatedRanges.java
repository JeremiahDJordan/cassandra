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

package org.apache.cassandra.db;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.google.common.primitives.Ints;

import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * The token ranges that a node replicates, among those that a query reads.
 */
public final class ReplicatedRanges
{
    /**
     * The start (exclusive) and the end (inclusive) of each range, in turn, in the order of the ring. The minimum token
     * is the start of the ring in the first place and its end in the last one.
     */
    private final List<Token> bounds;

    public ReplicatedRanges()
    {
        this(new ArrayList<>());
    }

    private ReplicatedRanges(List<Token> bounds)
    {
        this.bounds = bounds;
    }

    /**
     * Adds a range that is after the others. The ends of the query's own range can be in the middle of a token range,
     * which is then added as if it went on to the end of the ring, as the query doesn't read more than its range.
     */
    public void add(AbstractBounds<PartitionPosition> range)
    {
        add(tokenOrMinimum(range.left), tokenOrMinimum(range.right));
    }

    /**
     * Adds a range that is after the others.
     *
     * @param start exclusive, or the minimum token
     * @param end inclusive, or the minimum token for the end of the ring
     */
    public void add(Token start, Token end)
    {
        int last = bounds.size() - 1;
        boolean isAfterOthers = last < 0 || !bounds.get(last).isMinimum() && bounds.get(last).compareTo(start) <= 0;
        checkArgument(isAfterOthers && (end.isMinimum() || start.compareTo(end) < 0), "Range (%s, %s] isn't in the order of the ring after %s", start, end, this);
        if (last >= 0 && bounds.get(last).equals(start))
            bounds.remove(last);
        else
            bounds.add(start);
        bounds.add(end);
    }

    private static Token tokenOrMinimum(PartitionPosition position)
    {
        return position.kind() == PartitionPosition.Kind.MAX_BOUND ? position.getToken() : position.getPartitioner().getMinimumToken();
    }

    public static ReplicatedRanges ofWholeRing(IPartitioner partitioner)
    {
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(partitioner.getMinimumToken(), partitioner.getMinimumToken());
        return ranges;
    }

    public boolean isWholeRing()
    {
        return bounds.size() == 2 && bounds.get(0).isMinimum() && bounds.get(1).isMinimum();
    }

    /**
     * @return the parts of the range that are in these, in the order of the ring
     */
    public List<AbstractBounds<PartitionPosition>> within(AbstractBounds<PartitionPosition> range)
    {
        List<AbstractBounds<PartitionPosition>> parts = new ArrayList<>();
        for (int i = 0; i < bounds.size(); i += 2)
        {
            Range<PartitionPosition> own = Range.makeRowRange(bounds.get(i), bounds.get(i + 1));
            AbstractBounds.Boundary<PartitionPosition> left = AbstractBounds.maxLeft(range.leftBoundary(), own.leftBoundary());
            AbstractBounds.Boundary<PartitionPosition> right = own.right.isMinimum() ? range.rightBoundary()
                                                                                     : range.right.isMinimum() ? own.rightBoundary()
                                                                                                               : AbstractBounds.minRight(range.rightBoundary(), own.rightBoundary());
            if (right.boundary.isMinimum() || !AbstractBounds.isEmpty(left, right))
                parts.add(AbstractBounds.bounds(left, right));
        }
        return parts;
    }

    public boolean contains(Token token)
    {
        return precedingBounds(token) % 2 == 1;
    }

    /**
     * @return whether one of these has all of the range
     */
    public boolean contains(AbstractBounds<PartitionPosition> range)
    {
        Token start = range.left.getToken();
        int before = precedingBounds(start);
        boolean isAfterStart = range.left.kind() == PartitionPosition.Kind.MAX_BOUND || start.isMinimum();
        if (isAfterStart && before < bounds.size() && bounds.get(before).equals(start))
            before++;
        if (before % 2 == 0)
            return false;
        // no other range begins or ends before the end
        return range.right.isMinimum() ? before == bounds.size() - 1 && bounds.get(before).isMinimum() : before == precedingBounds(range.right.getToken());
    }

    /**
     * @return whether a range has a token from {@code first} to {@code last}, both included
     */
    public boolean intersects(Token first, Token last)
    {
        int preceding = precedingBounds(first);
        // otherwise the next bound is the start of a range, which isn't in it
        return preceding % 2 == 1 || preceding < bounds.size() && bounds.get(preceding).compareTo(last) < 0;
    }

    /**
     * @return the number of bounds before a token, which is odd if the token is in a range
     */
    private int precedingBounds(Token token)
    {
        int size = bounds.size();
        if (size > 0 && bounds.get(size - 1).isMinimum())
            size--;
        int before = Collections.binarySearch(bounds.subList(0, size), token);
        // a token that is an end belongs to the range before it
        return before >= 0 ? before : -before - 1;
    }

    /**
     * @return the size that all bounds have, or 0 if they differ
     */
    private int boundSize(Token.TokenFactory factory)
    {
        int size = bounds.isEmpty() ? 0 : factory.byteSize(bounds.get(0));
        for (Token bound : bounds)
        {
            if (factory.byteSize(bound) != size)
                return 0;
        }
        return size;
    }

    int serializedSize(IPartitioner partitioner)
    {
        Token.TokenFactory factory = partitioner.getTokenFactory();
        int size = boundSize(factory);
        long total = TypeSizes.sizeofUnsignedVInt(bounds.size()) + TypeSizes.sizeofUnsignedVInt(size) + (long) size * bounds.size();
        if (size == 0)
        {
            for (Token bound : bounds)
                total += TypeSizes.sizeofUnsignedVInt(factory.byteSize(bound)) + factory.byteSize(bound);
        }
        return Ints.checkedCast(total);
    }

    /**
     * @return the ranges in a form that doesn't depend on the version of the receiver, as the sender doesn't know it
     */
    public byte[] serialize(IPartitioner partitioner)
    {
        Token.TokenFactory factory = partitioner.getTokenFactory();
        int size = boundSize(factory);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(bounds.size());
            out.writeUnsignedVInt32(size);
            for (Token bound : bounds)
            {
                if (size == 0)
                    out.writeUnsignedVInt32(factory.byteSize(bound));
                factory.serialize(bound, out);
            }
            return out.toByteArray();
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    public static ReplicatedRanges deserialize(byte[] bytes, IPartitioner partitioner)
    {
        Token.TokenFactory factory = partitioner.getTokenFactory();
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            int count = in.readUnsignedVInt32();
            int size = in.readUnsignedVInt32();
            List<Token> bounds = new ArrayList<>();
            for (int i = 0; i < count; i++)
            {
                int length = size == 0 ? in.readUnsignedVInt32() : size;
                checkArgument(length >= 0 && length <= in.available(), "Replicated ranges with fewer bytes than they need");
                Token bound = factory.fromByteArray(ByteBufferUtil.read(in, length));
                checkArgument(factory.byteSize(bound) == length, "A token of %s bytes", length);
                bounds.add(bound);
            }
            checkArgument(in.available() == 0, "Replicated ranges with more bytes than they need");
            checkOrder(bounds);
            return new ReplicatedRanges(bounds);
        }
        catch (IOException e)
        {
            throw new IllegalArgumentException("Invalid replicated ranges", e);
        }
    }

    private static void checkOrder(List<Token> bounds)
    {
        // without a range everything would be left out
        checkArgument(!bounds.isEmpty() && bounds.size() % 2 == 0, "A range of %s has no end", bounds);
        for (int i = 1; i < bounds.size(); i++)
        {
            boolean isEndOfRing = i == bounds.size() - 1 && bounds.get(i).isMinimum();
            int order = isEndOfRing ? -1 : bounds.get(i - 1).compareTo(bounds.get(i));
            checkArgument(order < 0, "Ranges out of order: %s", bounds);
        }
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof ReplicatedRanges && bounds.equals(((ReplicatedRanges) other).bounds);
    }

    @Override
    public int hashCode()
    {
        return bounds.hashCode();
    }

    @Override
    public String toString()
    {
        return bounds.toString();
    }
}
