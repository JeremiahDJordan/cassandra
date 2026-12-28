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

/** An ordered phrase. Repeated tokens share one posting list but have separate offsets in the phrase. */
public final class PhraseQuery implements Index.Analyzer
{
    private final IndexContext context;
    private final int slop;
    private final List<ByteBuffer> tokens = new ArrayList<>();
    private final Map<ByteBuffer, Integer> ordinals = new HashMap<>();
    private final List<ByteBuffer> terms = new ArrayList<>();
    private final IntArrayList termIds = new IntArrayList();
    private final IntArrayList increments = new IntArrayList();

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
        AbstractAnalyzer analyzer = context.getQueryAnalyzerFactory().create();
        try
        {
            analyzer.reset(UTF8Type.instance.decompose(query.substring(1, end)));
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
                }
                termIds.addInt(id);
                increments.addInt(analyzer.positionIncrement());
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

    public boolean matches(int[][] positions)
    {
        // For a fixed start, taking the earliest allowed occurrence minimizes the extra span.
        // With each later start the lower bounds can only move forward.
        int[] cursors = new int[tokens.size()];
        for (int start : positions[0])
        {
            int previous = start;
            int remaining = slop;
            for (int i = 1; i < tokens.size(); i++)
            {
                int[] next = positions[termIds.getInt(i)];
                long minimum = (long) previous + increments.getInt(i);
                while (cursors[i] < next.length && next[cursors[i]] < minimum)
                    cursors[i]++;
                if (cursors[i] == next.length)
                    return false;
                previous = next[cursors[i]];
                remaining -= previous - minimum;
                if (remaining < 0)
                    break;
            }
            if (remaining >= 0)
                return true;
        }
        return false;
    }
}
