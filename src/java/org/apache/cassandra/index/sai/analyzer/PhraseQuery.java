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

package org.apache.cassandra.index.sai.analyzer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.FBUtilities;

/**
 * A phrase with the slop of Lucene's {@code PhraseQuery}, which is how many positions the shifts of the tokens from their
 * offsets in the phrase can differ by. Repeated tokens share one posting list but have separate offsets.
 */
public final class PhraseQuery implements Index.Analyzer
{
    private final IndexContext context;
    private final int slop;
    private final List<ByteBuffer> tokens = new ArrayList<>();
    private final Map<ByteBuffer, Integer> ordinals = new HashMap<>();
    private final List<ByteBuffer> terms = new ArrayList<>();

    // The tokens to match, without those that repeat a term at the same offset, which one occurrence satisfies
    private final IntArrayList termIds = new IntArrayList();
    private final IntArrayList offsets = new IntArrayList();
    // the preceding token of the same term, or -1
    private final IntArrayList repeated = new IntArrayList();

    /** Whether a match of the value is a phrase query. An index without positions analyzes the quotes as text. */
    public static boolean isPhrase(IndexContext context, ByteBuffer value)
    {
        return context.hasPositions() && value != null && value.hasRemaining() && value.get(value.position()) == '"';
    }

    public PhraseQuery(IndexContext context, ByteBuffer value)
    {
        this.context = context;
        if (!context.version().onOrAfter(Version.JA))
            throw new InvalidRequestException("Phrase queries require SAI format JA");
        for (SSTableIndex index : context.getView().getIndexes())
            if (!index.isEmpty() && !index.getVersion().onOrAfter(Version.JA))
                throw new InvalidRequestException("Rewrite the SAI index in format JA to query token positions");

        String query = UTF8Type.instance.getString(value);
        int end = query.lastIndexOf('"');
        if (end <= 0)
            throw new InvalidRequestException("Missing closing quote in SAI phrase");
        slop = parseSlop(query.substring(end + 1));
        // the last token to match of each term
        IntArrayList lastTokens = new IntArrayList();
        AbstractAnalyzer analyzer = context.getQueryAnalyzerFactory().create();
        try
        {
            analyzer.reset(UTF8Type.instance.decompose(query.substring(1, end)));
            int offset = 0;
            while (analyzer.hasNext())
            {
                ByteBuffer term = analyzer.next();
                tokens.add(term);
                Integer id = ordinals.get(term);
                if (id == null)
                {
                    id = terms.size();
                    terms.add(term);
                    ordinals.put(term, id);
                    lastTokens.addInt(-1);
                }
                if (tokens.size() > 1)
                    offset += analyzer.positionIncrement();
                int previous = lastTokens.getInt(id);
                if (previous >= 0 && offsets.getInt(previous) == offset)
                    continue;
                lastTokens.setInt(id, termIds.size());
                termIds.addInt(id);
                offsets.addInt(offset);
                repeated.addInt(previous);
            }
        }
        finally
        {
            analyzer.end();
        }
    }

    private static int parseSlop(String suffix)
    {
        if (suffix.isEmpty())
            return 0;
        if (!suffix.startsWith("~"))
            throw new InvalidRequestException("Unexpected text after the closing quote in SAI phrase");
        if (suffix.length() == 1)
            throw invalidSlop();
        int slop = 0;
        for (int i = 1; i < suffix.length(); i++)
        {
            int digit = suffix.charAt(i) - '0';
            if (digit < 0 || digit > 9)
                throw invalidSlop();
            slop = slop * 10 + digit;
            if (slop > FBUtilities.MAX_UNSIGNED_SHORT)
                throw invalidSlop();
        }
        return slop;
    }

    private static InvalidRequestException invalidSlop()
    {
        return new InvalidRequestException("Phrase slop must be an integer between 0 and " + FBUtilities.MAX_UNSIGNED_SHORT);
    }

    public int slop()
    {
        return slop;
    }

    public List<ByteBuffer> terms()
    {
        return terms;
    }

    @Override
    public List<ByteBuffer> queriedTokens()
    {
        return tokens;
    }

    @Override
    public List<ByteBuffer> indexedTokens(ByteBuffer value)
    {
        List<ByteBuffer> result = new ArrayList<>();
        AbstractAnalyzer analyzer = context.getAnalyzerFactory().create();
        try
        {
            analyzer.reset(value);
            while (analyzer.hasNext())
                result.add(analyzer.next());
            return result;
        }
        finally
        {
            analyzer.end();
        }
    }

    @Override
    public boolean isSatisfiedBy(Operator operator, AbstractType<?> type, ByteBuffer value)
    {
        return matches(value) != (operator == Operator.NEQ || operator == Operator.NOT_ANALYZER_MATCHES);
    }

    public boolean matches(ByteBuffer value)
    {
        if (terms.isEmpty())
            return false;
        IntArrayList[] occurrences = new IntArrayList[terms.size()];
        AbstractAnalyzer analyzer = context.getAnalyzerFactory().create();
        try
        {
            analyzer.reset(value);
            int position = 0;
            while (analyzer.hasNext())
            {
                Integer id = ordinals.get(analyzer.next());
                position += analyzer.positionIncrement();
                if (id != null)
                {
                    if (occurrences[id] == null)
                        occurrences[id] = new IntArrayList();
                    occurrences[id].addInt(position);
                }
            }
        }
        finally
        {
            analyzer.end();
        }
        int[][] positions = new int[terms.size()][];
        for (int i = 0; i < positions.length; i++)
        {
            if (occurrences[i] == null)
                return false;
            positions[i] = occurrences[i].toIntArray();
        }
        return matches(positions);
    }

    /**
     * Whether each token has an occurrence, and a repeated token one of its own, so that the differences between the
     * position of the occurrence and the offset of the token in the phrase are within the slop of each other.
     */
    public boolean matches(int[][] positions)
    {
        // Each token takes its earliest occurrence from the start on. If that is too far from the start, all starts
        // fail until it's within the slop, so the start and the cursors only move forward. Earlier tokens only need
        // rechecking when one of them falls behind the new start. Without slop this looks for a start that all tokens
        // line up with. Occurrences of one term can be taken in the order of its tokens, as swapping two of them
        // doesn't narrow the range of the shifts.
        int[] cursors = new int[termIds.size()];
        long start = -offsets.getInt(offsets.size() - 1);
        long minShift = Long.MAX_VALUE;
        int i = 0;
        while (i < cursors.length)
        {
            int[] occurrences = positions[termIds.getInt(i)];
            int offset = offsets.getInt(i);
            long minimum = start + offset;
            int previous = repeated.getInt(i);
            if (previous >= 0)
                minimum = Math.max(minimum, occurrences[cursors[previous]] + 1L);
            while (occurrences[cursors[i]] < minimum)
            {
                cursors[i]++;
                if (cursors[i] == occurrences.length)
                    return false;
            }
            long shift = (long) occurrences[cursors[i]] - offset;
            long earliestStart = shift - slop;
            if (earliestStart > start)
            {
                start = earliestStart;
                if (minShift < earliestStart)
                {
                    minShift = Long.MAX_VALUE;
                    i = 0;
                    continue;
                }
            }
            minShift = Math.min(minShift, shift);
            i++;
        }
        return true;
    }
}
