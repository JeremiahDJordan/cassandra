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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.index.sai.analyzer.PhraseMatcher;

/**
 * Words in the order of a phrase at one analyzed path, as {@link TextPaths#phrase} finds them in the text of a client. The analyzer can have several words at one place, as
 * synonyms, of which a document needs one. If two places share only some of their words, one word of a document can stand for both with a slop.
 */
public final class TextPhrase
{
    public static final int MAX_SLOP = 100;

    private final int path;
    @Nullable
    private final String member;
    private final TextQuery words;
    private final PhraseMatcher matcher;
    /** The numbers of the places that have a word. */
    private final Map<ByteBuffer, IntArrayList> places = new HashMap<>();
    private final int placeCount;
    private final boolean isOneWord;

    /**
     * @param path the place in the {@link TextPaths}
     * @param member the one of the object there that has the text, or {@code null}
     * @param terms by place, at least one
     * @param offsets of the places in the phrase, ascending from 0
     */
    TextPhrase(int path, @Nullable String member, List<TreeSet<byte[]>> terms, IntArrayList offsets, int slop, TextQuery.Options options) throws InvalidTextQueryException
    {
        this.path = path;
        this.member = member;
        byte[] key = member == null ? null : MemberWords.key(member);
        this.matcher = new PhraseMatcher(slop);
        List<TextQuery.Word> different = new ArrayList<>();
        Map<List<ByteBuffer>, Integer> numbers = new HashMap<>();
        for (int i = 0; i < terms.size(); i++)
        {
            List<ByteBuffer> ofPlace = new ArrayList<>();
            for (byte[] term : terms.get(i))
                ofPlace.add(ByteBuffer.wrap(term));
            Integer number = numbers.get(ofPlace);
            if (number == null)
            {
                number = numbers.size();
                numbers.put(ofPlace, number);
                TextQuery.Word word = TextQuery.Word.of(new ArrayList<>(terms.get(i)), options, false, 1);
                different.add(key == null ? word : word.ofMember(key, 1));
                for (ByteBuffer term : ofPlace)
                    places.computeIfAbsent(term, ofTerm -> new IntArrayList()).addInt(number);
            }
            matcher.add(number, offsets.getInt(i));
        }
        this.placeCount = numbers.size();
        this.isOneWord = terms.size() == 1;
        this.words = new TextQuery(new int[]{ path }, new float[]{ 1 }, different, true, 0);
    }

    /**
     * @return the place of the path in the {@link TextPaths}
     */
    public int path()
    {
        return path;
    }

    @Nullable
    String member()
    {
        return member;
    }

    /**
     * @return whether {@link #words} finds only the documents with the phrase
     */
    public boolean isOneWord()
    {
        return isOneWord;
    }

    /**
     * @return a search that finds each document with the phrase, and others with all of its words
     */
    public TextQuery words()
    {
        return words;
    }

    /** The places of the words of one string. */
    final class Occurrences
    {
        private final IntArrayList[] positions = new IntArrayList[placeCount];

        /**
         * @param position not before that of the word before it
         */
        void add(ByteBuffer word, int position)
        {
            IntArrayList numbers = places.get(word);
            if (numbers == null)
                return;
            for (int i = 0; i < numbers.size(); i++)
            {
                int number = numbers.getInt(i);
                IntArrayList ofPlace = positions[number];
                if (ofPlace == null)
                    ofPlace = positions[number] = new IntArrayList();
                // another word for the same place of the phrase
                if (ofPlace.isEmpty() || ofPlace.getInt(ofPlace.size() - 1) != position)
                    ofPlace.addInt(position);
            }
        }

        boolean havePhrase()
        {
            int[][] all = new int[placeCount][];
            for (int i = 0; i < all.length; i++)
            {
                if (positions[i] == null)
                    return false;
                all[i] = positions[i].toIntArray();
            }
            return matcher.matches(all);
        }
    }
}
