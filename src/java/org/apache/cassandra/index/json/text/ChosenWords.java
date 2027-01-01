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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * The terms whose hashes a paging state has, as nodes find them among their own. Not thread-safe.
 */
public final class ChosenWords
{
    public static final IVersionedSerializer<ChosenWords> serializer = new Serializer();

    /** By word of the query. */
    private final List<SortedSet<byte[]>> terms;
    private long termBytes;

    private ChosenWords(int words)
    {
        terms = new ArrayList<>(words);
        for (int i = 0; i < words; i++)
            terms.add(new TreeSet<>(Arrays::compareUnsigned));
    }

    /**
     * @param ranked from a paging state
     * @param all the segments of the node, on disk and in memory
     */
    public static ChosenWords of(RankedText ranked, List<? extends TextIndex> all, SearchLimit work) throws IOException
    {
        ChosenWords chosen = new ChosenWords(ranked.wordCount());
        for (int i = 0; i < ranked.wordCount(); i++)
        {
            for (byte[] term : ranked.termsOfHashes(i, all, work))
                chosen.add(chosen.terms.get(i), term);
        }
        return chosen;
    }

    /**
     * @param other of the same search
     */
    public void add(ChosenWords other)
    {
        for (int i = 0; i < terms.size(); i++)
        {
            for (byte[] term : other.terms.get(i))
                add(terms.get(i), term);
        }
    }

    private void add(SortedSet<byte[]> ofWord, byte[] term)
    {
        if (ofWord.add(term))
            termBytes += ByteArrayUtil.serializedSizeWithVIntLength(term);
    }

    /**
     * @return about how much heap it takes
     */
    public long bytesOnHeap()
    {
        long bytes = 0;
        for (SortedSet<byte[]> ofWord : terms)
            bytes += TextStatistics.BYTES_OF_WORD + TextStatistics.bytesOnHeap(ofWord, 0);
        return bytes;
    }

    List<byte[]> of(int word)
    {
        return new ArrayList<>(terms.get(word));
    }

    private static final class Serializer implements IVersionedSerializer<ChosenWords>
    {
        @Override
        public void serialize(ChosenWords chosen, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt32(chosen.terms.size());
            for (SortedSet<byte[]> ofWord : chosen.terms)
            {
                out.writeUnsignedVInt32(ofWord.size());
                for (byte[] term : ofWord)
                    ByteArrayUtil.writeWithVIntLength(term, out);
            }
        }

        @Override
        public ChosenWords deserialize(DataInputPlus in, int version) throws IOException
        {
            ChosenWords chosen = new ChosenWords(CheckedInput.readCount(in, TextQuery.MAX_FORMS));
            for (SortedSet<byte[]> ofWord : chosen.terms)
            {
                for (int remaining = CheckedInput.readCount(in, TextQuery.MAX_EXPANSIONS); remaining > 0; remaining--)
                    chosen.add(ofWord, TextQuery.readTerm(in));
            }
            return chosen;
        }

        @Override
        public long serializedSize(ChosenWords chosen, int version)
        {
            long size = chosen.termBytes + TypeSizes.sizeofUnsignedVInt(chosen.terms.size());
            for (SortedSet<byte[]> ofWord : chosen.terms)
                size += TypeSizes.sizeofUnsignedVInt(ofWord.size());
            return size;
        }
    }
}
