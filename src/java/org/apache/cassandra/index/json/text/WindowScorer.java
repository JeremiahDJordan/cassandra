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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;

/**
 * Finds the best rows of a segment, in one window of rows after the other. The score is a sum over the words, of each the best term.
 * <p>
 * The words with the lowest limits together can't make a row good enough. The others lead: their entries in the window are gone through, and the filter is asked before a
 * score is computed. Only for the rows that still can be good enough the rest of the words is looked up, those that can add the most first.
 */
final class WindowScorer
{
    private static final int WINDOW = 1 << 12;
    /** Of a word with more terms the blocks of each don't tell where a window ends. */
    private static final int MAX_TERMS_WITH_BLOCKS = 8;
    /** The parts of these frequencies are computed once for a term with many entries. */
    private static final int FREQUENCIES = 8;
    private static final int LENGTHS = 1 << Byte.SIZE;
    private static final int MAX_LEVELS = 10;
    private static final float UNKNOWN = -1;
    private static final int MIN_ENTRIES_FOR_PARTS = 1 << 14;
    private static final int MAX_COMPUTED_PARTS = 64;

    static final class OpenTerm
    {
        private final RankedText ranked;
        private final int path;
        private final float weight;
        private final V10PostingList entries;
        @Nullable
        private final TextLengths.Reader lengths;
        @Nullable
        private final TextLengths.PathLengths ofPath;
        private final long count;
        private final TextReader reader;
        @Nullable
        private final float[] parts;
        private int row = -1;
        /** In a search for this word alone, no row before this one is good enough with the term. */
        private int firstGood;
        /** By level, the last row of the block and the largest part in it. */
        private final int[] lastOfLevel = new int[MAX_LEVELS];
        private final float[] limitOfLevel = new float[MAX_LEVELS];
        private int levels;
        private final int[] impactFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        private final byte[] impactLengths = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        /** No part is larger, as they are rounded. */
        private final double limit;
        /** No part in the rows that are searched now is larger. */
        private double current;

        /**
         * @param ofPath of all terms of the path together, or {@code null} if the lengths can't be read so
         * @param computed the parts of all terms by path and weight, to which this one's can be added
         */
        OpenTerm(RankedText ranked, int path, float weight, V10PostingList entries, @Nullable TextLengths.Reader lengths,
                 @Nullable TextLengths.PathLengths ofPath, long count, Map<Long, float[]> computed, TextReader reader)
        {
            this.ranked = ranked;
            this.path = path;
            this.weight = weight;
            this.limit = weight + TextSearch.ROUNDING;
            this.entries = entries;
            this.lengths = lengths;
            this.ofPath = ofPath;
            this.count = count;
            this.reader = reader;
            Arrays.fill(lastOfLevel, -1);
            long key = (long) path << Integer.SIZE | Float.floatToIntBits(weight);
            float[] known = count < MIN_ENTRIES_FOR_PARTS ? null : computed.get(key);
            if (known == null && count >= MIN_ENTRIES_FOR_PARTS && computed.size() < MAX_COMPUTED_PARTS)
            {
                known = new float[FREQUENCIES * LENGTHS];
                for (int i = LENGTHS; i < known.length; i++)
                    known[i] = ranked.part(path, weight, i / LENGTHS, (byte) i);
                reader.step(known.length * SearchSteps.ENTRY);
                computed.put(key, known);
            }
            parts = known;
        }

        private float part() throws IOException
        {
            return partOf(entries.frequencyChecked(), lengthOf(row));
        }

        private float partOf(int frequency, byte length)
        {
            return parts != null && frequency < FREQUENCIES ? parts[frequency * LENGTHS + (length & 0xFF)] : ranked.part(path, weight, frequency, length);
        }

        private byte lengthOf(int row) throws IOException
        {
            return ofPath != null ? ofPath.of(row) : lengths.length(row);
        }

        /**
         * Finds the blocks that a row is in, one on each level. A block of a level has several of the one below.
         */
        private void goToBlocksOf(int target) throws IOException
        {
            if (levels > 0 && target <= lastOfLevel[0])
                return;
            reader.step(SearchSteps.BLOCK);
            entries.advanceShallow(target);
            int prevLevels = levels;
            levels = Math.min(entries.impactLevelCount(), MAX_LEVELS);
            for (int level = 0; level < levels; level++)
            {
                int last = entries.impactDocIdUpTo(level);
                if (level >= prevLevels || last != lastOfLevel[level])
                    limitOfLevel[level] = UNKNOWN;
                lastOfLevel[level] = last;
            }
        }

        private int lastOfBlock(int from) throws IOException
        {
            goToBlocksOf(Math.max(from, next()));
            return lastOfLevel[0];
        }

        /**
         * @return no part in these rows is larger
         */
        private double limit(int from, int last) throws IOException
        {
            int first = Math.max(from, row);
            if (first > last)
                return 0;
            goToBlocksOf(first);
            for (int level = 0; level < levels; level++)
            {
                if (lastOfLevel[level] >= last)
                    return limitOfLevel(level);
            }
            return limit;
        }

        /**
         * @return the largest part in the block of the row, for which {@link #lastOfBlock} was called
         */
        private float limitOfBlock() throws IOException
        {
            return limitOfLevel(0);
        }

        /**
         * Goes to the end of the largest block of the row that isn't good enough. {@link #limitOfBlock} isn't either.
         */
        private void passBlocks(double needed) throws IOException
        {
            int level = 0;
            while (level + 1 < levels && limitOfLevel(level + 1) <= needed)
                level++;
            firstGood = Math.min(lastOfLevel[level], RowIterator.END - 1) + 1;
        }

        /**
         * @return no row before this one is wanted
         */
        private int next()
        {
            return Math.max(row, firstGood);
        }

        private float limitOfLevel(int level) throws IOException
        {
            if (limitOfLevel[level] == UNKNOWN)
            {
                float largest = 0;
                int pairCount = entries.loadImpacts(level, impactFreqs, impactLengths);
                for (int i = 0; i < pairCount; i++)
                    largest = Math.max(largest, partOf(impactFreqs[i], impactLengths[i]));
                limitOfLevel[level] = largest;
            }
            return limitOfLevel[level];
        }
    }

    /**
     * The entries of the terms of a word whose lists have no blocks, so that nothing tells which of them can be skipped. They are read once, with their parts, and put
     * together by the part of the segment that they are in.
     */
    static final class ShortLists
    {
        private static final int MIN_SHIFT = 12;

        /** The parts of the segment are larger if there are few entries. */
        private int shift = MIN_SHIFT;
        private int[] rows = new int[1 << 10];
        private float[] parts = new float[rows.length];
        private int size;
        /** For each part of the segment the place of its first entry, and at the end their number. */
        private int[] starts;
        private float[] limits;

        void add(int row, float part)
        {
            if (size == rows.length)
            {
                rows = Arrays.copyOf(rows, 2 * size);
                parts = Arrays.copyOf(parts, 2 * size);
            }
            rows[size] = row;
            parts[size++] = part;
        }

        int size()
        {
            return size;
        }

        void order(int rowCount)
        {
            while (rowCount - 1 >> shift >= 2 * size)
                shift++;
            int count = (rowCount - 1 >> shift) + 1;
            starts = new int[count + 1];
            limits = new float[count];
            for (int i = 0; i < size; i++)
                starts[(rows[i] >> shift) + 1]++;
            for (int i = 0; i < count; i++)
                starts[i + 1] += starts[i];
            int[] next = starts.clone();
            int[] ordered = new int[size];
            float[] partsOfOrdered = new float[size];
            for (int i = 0; i < size; i++)
            {
                int part = rows[i] >> shift;
                int place = next[part]++;
                ordered[place] = rows[i];
                partsOfOrdered[place] = parts[i];
                limits[part] = Math.max(limits[part], parts[i]);
            }
            rows = ordered;
            parts = partsOfOrdered;
        }

        /**
         * @return the first row from this one on, and before the end, that can be in one of the lists with a larger part than this, or else the end
         */
        private int nextRow(int from, int end, double needed)
        {
            for (int i = from >> shift; i < limits.length && (long) i << shift < end; i++)
            {
                if (limits[i] > needed)
                    return Math.max(from, i << shift);
            }
            return end;
        }

        private float limit(int from, int last)
        {
            float limit = 0;
            for (int i = from >> shift; i <= last >> shift; i++)
                limit = Math.max(limit, limits[i]);
            return limit;
        }
    }

    static final class OpenWord
    {
        private OpenTerm[] terms;
        @Nullable
        private final ShortLists others;
        /** Whether it only adds the share of a path to a word that is there too, so that no row needs it. */
        private final boolean isShare;
        private final long count;
        private double limit;

        /**
         * @param terms those of a word that is alone in the order of their weights, the largest first
         * @param others of the word's terms that aren't among these
         */
        OpenWord(List<OpenTerm> terms, @Nullable ShortLists others, boolean isShare)
        {
            this.terms = terms.toArray(new OpenTerm[0]);
            this.others = others;
            this.isShare = isShare;
            long all = others == null ? 0 : others.size;
            for (OpenTerm term : terms)
                all += term.count;
            count = Math.max(1, all);
        }

        /**
         * Leaves out the last terms, as long as none of them can make a row good enough if the word is alone.
         */
        private void dropWeakTerms(double needed)
        {
            int kept = terms.length;
            while (kept > 0 && terms[kept - 1].limit <= needed)
                kept--;
            if (kept < terms.length)
                terms = Arrays.copyOf(terms, kept);
        }

        private void setLimit(int from, int last) throws IOException
        {
            limit = others == null ? 0 : others.limit(from, last);
            for (OpenTerm term : terms)
            {
                term.current = term.limit(from, last);
                limit = Math.max(limit, term.current);
            }
        }
    }

    /**
     * The words of one field and how many of them a row needs there.
     */
    static final class Field
    {
        private final OpenWord[] words;
        private final boolean isAll;
        /** That a row needs of the words if it doesn't need all. */
        private final int minWords;
        /** Without the shares. */
        private final int wordCount;
        /** What the words up to one can add at most. */
        private final double[] limits;
        private double limit;
        private int leading;

        Field(List<OpenWord> words, boolean isAll, int minWords)
        {
            this.words = words.toArray(new OpenWord[0]);
            this.isAll = isAll;
            this.minWords = minWords;
            this.wordCount = countWords(this.words.length);
            this.limits = new double[this.words.length + 1];
        }

        /**
         * @return how many of the first ones aren't shares
         */
        private int countWords(int size)
        {
            int count = 0;
            for (int i = 0; i < size; i++)
                count += words[i].isShare ? 0 : 1;
            return count;
        }

        private boolean isBefore(OpenWord word, OpenWord other)
        {
            if (isAll && word.isShare != other.isShare)
                return word.isShare;
            return isAll ? word.count > other.count : word.limit * other.count < other.limit * word.count;
        }

        private void order(int first)
        {
            for (int i = first + 1; i < words.length; i++)
            {
                OpenWord word = words[i];
                int place = i;
                for (; place > first && isBefore(word, words[place - 1]); place--)
                    words[place] = words[place - 1];
                words[place] = word;
            }
            for (int i = first; i < words.length; i++)
                limits[i + 1] = limits[i] + words[i].limit;
        }

        private int firstLeading(double needed)
        {
            if (limits[words.length] <= needed)
                return words.length;
            if (isAll)
                return words.length - 1;
            int first = 0;
            while (limits[first + 1] <= needed)
                first++;
            if (minWords > 1)
            {
                // the words before these are too few
                while (countWords(first + 1) < minWords)
                    first++;
            }
            return first;
        }

        /**
         * @return a row that has a term as the best one of the word isn't good enough if the part of the term isn't larger
         */
        private double neededOf(OpenWord word, double fieldNeeded)
        {
            return fieldNeeded - (limits[words.length] - word.limit);
        }
    }

    private final Field[] fields;
    private final float shareOfOtherPaths;
    private final TextSearch.BestRows best;
    @Nullable
    private final RowFilter filter;
    private final boolean asksFirst;
    /** The rows that the filter can keep, or {@code null} until there is a block that is good enough, as it may collect them. */
    @Nullable
    private RowIterator allowed;
    private int nextAllowed = -1;
    private boolean hasRows;
    private final TextReader reader;
    private final int window;
    private final int wordsOfBits;
    /** Sum of the limits of the fields in the current block. */
    private double totalLimit;

    /** Of a window, for its rows. */
    private final double[] scores;
    private final float[] partsOfWord;
    private final int[] counts;
    private final long[] found;
    private final long[] foundOfWord;
    private final long[] inFilter;
    @Nullable
    private final double[] totalScores;
    @Nullable
    private final double[] bestScores;
    @Nullable
    private final long[] totalFound;
    /** Of a block of a list, the places of the rows that the filter keeps. */
    private final int[] kept = new int[Bp128.BLOCK_SIZE];
    /** The rows that still can be good enough, with what they have so far. */
    private final int[] rows;
    private final double[] sums;
    private final int[] countsOfRows;

    /**
     * @param asksFirst whether the rows of the filter are read before the entries of the words. Otherwise it is only asked for the rows that are good enough
     */
    WindowScorer(List<Field> fields, float shareOfOtherPaths, @Nullable RowFilter filter, boolean asksFirst, TextSearch.BestRows best, TextReader reader, SearchArrays arrays, int rowCount)
    {
        this.fields = fields.toArray(new Field[0]);
        this.shareOfOtherPaths = shareOfOtherPaths;
        this.filter = filter;
        this.asksFirst = asksFirst;
        this.best = best;
        this.reader = reader;
        this.wordsOfBits = (Math.min(WINDOW, rowCount) + Long.SIZE - 1) / Long.SIZE;
        this.window = wordsOfBits * Long.SIZE;
        if (this.fields.length > 1)
            arrays.makeRoomForMultiFieldWindow(wordsOfBits);
        else
            arrays.makeRoomForWindow(wordsOfBits);
        this.scores = arrays.scores;
        this.partsOfWord = arrays.parts;
        this.counts = arrays.counts;
        this.found = arrays.found;
        this.foundOfWord = arrays.foundOfWord;
        this.inFilter = arrays.inFilter;
        this.totalScores = this.fields.length > 1 ? arrays.totalScores : null;
        this.bestScores = this.fields.length > 1 ? arrays.bestScores : null;
        this.totalFound = this.fields.length > 1 ? arrays.totalFound : null;
        this.rows = arrays.rows;
        this.sums = arrays.sums;
        this.countsOfRows = arrays.countsOfRows;
    }

    void search(int first, int end) throws IOException
    {
        long passed = 0;
        for (int from = nextRow(first); from < end; from = nextRow(from))
        {
            if (fields.length == 1 && fields[0].words.length == 1)
                fields[0].words[0].dropWeakTerms(needed());
            // also where nothing is read
            reader.step(SearchSteps.ENTRY);
            int last = lastOfBlocks(from, end);
            // where no row was good enough the next ones often aren't either, so more of them are looked at together
            boolean isLonger = from + passed > last + 1L;
            if (isLonger)
                last = (int) Math.min(end, from + passed) - 1;
            if (!lead(from, last))
            {
                for (Field field : fields)
                    field.leading = Math.max(0, field.words.length - 1);
                passed = 2 * (last + 1L - from);
                from = last + 1;
                continue;
            }
            passed = 0;
            if (isLonger)
                continue;
            for (int start = from; start <= last; start = nextRow(start))
            {
                int endOfWindow = last - start < window ? last + 1 : start + window;
                searchWindow(start, endOfWindow);
                reader.step(SearchSteps.ENTRY);
                start = endOfWindow;
            }
            from = last + 1;
        }
    }

    /**
     * @return the first row from this one on that can have a word, or {@link RowIterator#END}
     */
    private int nextRow(int from)
    {
        int next = RowIterator.END;
        double needed = fields.length == 1 && fields[0].words.length == 1 ? needed() : 0;
        for (Field field : fields)
        {
            for (OpenWord word : field.words)
            {
                for (OpenTerm term : word.terms)
                {
                    // where its next entry is isn't known if its last blocks were passed over
                    if (term.next() <= from)
                        return from;
                    next = Math.min(next, term.next());
                }
                if (word.others != null)
                    next = word.others.nextRow(from, next, needed);
            }
        }
        return next;
    }

    /**
     * @return the last row before one of the words that led the last time goes on to another block, or one after half a window if that is later
     */
    private int lastOfBlocks(int from, int end) throws IOException
    {
        int last = end - 1;
        for (Field field : fields)
        {
            for (int i = field.leading; i < field.words.length; i++)
            {
                if (field.words[i].terms.length > MAX_TERMS_WITH_BLOCKS)
                {
                    last = (int) Math.min(last, (long) from + window - 1);
                    continue;
                }
                for (OpenTerm term : field.words[i].terms)
                {
                    if (term.next() <= last)
                        last = (int) Math.min(last, Math.max(term.lastOfBlock(from), (long) from + window / 2 - 1));
                }
            }
        }
        return last;
    }

    /**
     * Puts the words in the order of what they can add for each of their entries, and in a search for all words the one with the most entries first, after the shares.
     * What a word can add in these rows is only asked for if it could lead.
     *
     * @return whether a row in these rows can be good enough
     */
    private boolean lead(int from, int last) throws IOException
    {
        double needed = needed();
        if (fields.length == 1)
            return leadSingle(fields[0], from, last, needed);
        totalLimit = 0;
        for (Field field : fields)
        {
            if (fastLimits(field, from, last))
                totalLimit += field.limit;
        }
        if (totalLimit <= needed)
            return false;
        if (needed > 0)
        {
            totalLimit = 0;
            for (Field field : fields)
            {
                if (field.limit == 0)
                    continue;
                int possible = 0;
                for (OpenWord word : field.words)
                {
                    word.setLimit(from, last);
                    possible += !word.isShare && word.limit > 0 ? 1 : 0;
                }
                if (possible < (field.isAll ? field.wordCount : field.minWords))
                {
                    field.limit = 0;
                    field.leading = field.words.length - 1;
                    continue;
                }
                field.order(0);
                field.limit = field.limits[field.words.length];
                totalLimit += field.limit;
            }
            if (totalLimit <= needed)
                return false;
        }
        for (Field field : fields)
        {
            if (field.limit == 0)
                continue;
            field.leading = field.firstLeading(Math.max(0, needed - (totalLimit - field.limit)));
            if (field.leading == field.words.length)
            {
                field.limit = 0;
                field.leading = field.words.length - 1;
            }
        }
        return true;
    }

    private boolean leadSingle(Field field, int from, int last, double needed) throws IOException
    {
        if (!fastLimits(field, from, last))
            return false;
        int leading = field.firstLeading(needed);
        // for a word alone it is enough to look at the blocks that are read next
        if (needed > 0 && field.words.length > 1 && leading < field.words.length)
        {
            int first = field.isAll ? 0 : leading;
            for (int i = first; i < field.words.length; i++)
                field.words[i].setLimit(from, last);
            field.order(first);
            leading = field.firstLeading(needed);
            // the others count only if there is a word that still could lead
            if (first > 0 && leading < field.words.length)
            {
                for (int i = 0; i < first; i++)
                    field.words[i].setLimit(from, last);
                field.order(0);
                leading = field.firstLeading(needed);
            }
        }
        field.leading = leading;
        return leading < field.words.length;
    }

    private boolean fastLimits(Field field, int from, int last)
    {
        int possible = 0;
        for (OpenWord word : field.words)
        {
            word.limit = word.others == null ? 0 : word.others.limit(from, last);
            for (OpenTerm term : word.terms)
            {
                term.current = Math.max(from, term.next()) <= last ? term.limit : 0;
                word.limit = Math.max(word.limit, term.current);
            }
            reader.step(word.terms.length * SearchSteps.ENTRY);
            possible += !word.isShare && word.limit > 0 ? 1 : 0;
        }
        if (possible < (field.isAll ? field.wordCount : field.minWords))
        {
            field.limit = 0;
            field.leading = field.words.length - 1;
            return false;
        }
        field.order(0);
        field.limit = field.limits[field.words.length];
        return true;
    }

    /**
     * @return a row with this score isn't good enough, and one with a higher score is
     */
    private double needed()
    {
        return Math.max(0, Math.nextDown(best.needed()));
    }

    private void searchWindow(int from, int end) throws IOException
    {
        hasRows = allowed == null || allow(from, end);
        if (!hasRows)
            return;
        if (fields.length == 1)
        {
            Field field = fields[0];
            int size = addLeading(field, from, end, needed());
            for (int i = field.leading - 1; i >= 0 && size > 0; i--)
                size = addParts(field, field.words[i], size, needed(), i);
            for (int i = 0; i < size; i++)
            {
                if (best.canHave(rows[i], (float) sums[i]) && (filter == null || filter.matches(rows[i])))
                    best.add(rows[i], (float) sums[i]);
            }
            return;
        }
        double needed = needed();
        if (totalLimit <= needed)
            return;
        for (Field field : fields)
        {
            if (field.limit == 0)
                continue;
            double fieldNeeded = Math.max(0, needed - (totalLimit - field.limit));
            int size = addLeading(field, from, end, fieldNeeded);
            for (int i = field.leading - 1; i >= 0 && size > 0; i--)
                size = addParts(field, field.words[i], size, fieldNeeded, i);
            for (int i = 0; i < size; i++)
            {
                int place = rows[i] - from;
                totalFound[place / Long.SIZE] |= 1L << place;
                totalScores[place] += sums[i];
                bestScores[place] = Math.max(bestScores[place], sums[i]);
            }
        }
        for (int i = 0; i < wordsOfBits; i++)
        {
            long left = totalFound[i];
            totalFound[i] = 0;
            for (; left != 0; left &= left - 1)
            {
                int place = i * Long.SIZE + Long.numberOfTrailingZeros(left);
                double bestScore = bestScores[place];
                double sum = totalScores[place];
                bestScores[place] = 0;
                totalScores[place] = 0;
                float score = (float) (bestScore + shareOfOtherPaths * (sum - bestScore));
                int row = from + place;
                if (best.canHave(row, score) && (filter == null || filter.matches(row)))
                    best.add(row, score);
            }
        }
    }

    /**
     * @return how many rows still can be good enough with the words that don't lead
     */
    private int addLeading(Field field, int from, int end, double fieldNeeded) throws IOException
    {
        for (int i = field.leading; i < field.words.length; i++)
            addEntries(field, field.words[i], from, end, fieldNeeded);
        int size = 0;
        double needed = fieldNeeded - field.limits[field.leading];
        int neededCount = field.minWords == 1 ? 0 : field.minWords - field.countWords(field.leading);
        for (int i = 0; i < wordsOfBits; i++)
        {
            long left = found[i];
            found[i] = 0;
            for (; left != 0; left &= left - 1)
            {
                int place = i * Long.SIZE + Long.numberOfTrailingZeros(left);
                if (scores[place] > needed && counts[place] >= neededCount)
                {
                    rows[size] = from + place;
                    countsOfRows[size] = counts[place];
                    sums[size++] = scores[place];
                }
                scores[place] = 0;
                counts[place] = 0;
            }
        }
        return size;
    }

    /**
     * @return whether the filter can keep a row of the window
     */
    private boolean allow(int from, int end) throws IOException
    {
        if (nextAllowed < from)
            nextAllowed = allowed.advance(from);
        if (nextAllowed >= end)
            return false;
        Arrays.fill(inFilter, 0, wordsOfBits, 0);
        nextAllowed = allowed.mark(inFilter, from, end, nextAllowed);
        reader.step(wordsOfBits * SearchSteps.ENTRY);
        long any = 0;
        for (int i = 0; i < wordsOfBits; i++)
            any |= inFilter[i];
        return any != 0;
    }

    private boolean askFilter(int from, int end) throws IOException
    {
        if (asksFirst && allowed == null)
        {
            allowed = filter.rows();
            hasRows = allow(from, end);
        }
        return hasRows;
    }

    private boolean isAllowed(int place)
    {
        return !asksFirst || (inFilter[place / Long.SIZE] & 1L << place) != 0;
    }

    private void addEntries(Field field, OpenWord word, int from, int end, double fieldNeeded) throws IOException
    {
        double needed = field.neededOf(word, fieldNeeded);
        boolean isSingleWord = fields.length == 1 && field.words.length == 1;
        if (word.terms.length == 1 && word.others == null && field.minWords == 1)
        {
            addEntries(word.terms[0], from, end, needed, true, isSingleWord);
            return;
        }
        for (OpenTerm term : word.terms)
        {
            if (term.next() < end && term.current > needed)
                addEntries(term, from, end, needed, false, isSingleWord);
        }
        if (word.others != null)
            addEntries(word.others, from, end, needed);
        int countOfWord = field.minWords > 1 && !word.isShare ? 1 : 0;
        for (int i = 0; i < wordsOfBits; i++)
        {
            long left = foundOfWord[i];
            found[i] |= left;
            foundOfWord[i] = 0;
            for (; left != 0; left &= left - 1)
            {
                int place = i * Long.SIZE + Long.numberOfTrailingZeros(left);
                scores[place] += partsOfWord[place];
                counts[place] += countOfWord;
                partsOfWord[place] = 0;
            }
        }
    }

    private void addEntries(ShortLists lists, int from, int end, double needed) throws IOException
    {
        int first = from >> lists.shift;
        int last = end - 1 >> lists.shift;
        if (lists.limit(from, end - 1) <= needed || !askFilter(from, end))
            return;
        for (int i = lists.starts[first]; i < lists.starts[last + 1]; i++)
        {
            int place = lists.rows[i] - from;
            if (place < 0 || lists.rows[i] >= end || lists.parts[i] <= needed || !isAllowed(place))
                continue;
            foundOfWord[place / Long.SIZE] |= 1L << place;
            partsOfWord[place] = Math.max(partsOfWord[place], lists.parts[i]);
        }
        reader.step((lists.starts[last + 1] - lists.starts[first]) * SearchSteps.ENTRY);
    }

    /**
     * @param isOnly whether the word has no other term, so that its parts can be added at once
     */
    private void addEntries(OpenTerm term, int from, int end, double needed, boolean isOnly, boolean isSingleWord) throws IOException
    {
        V10PostingList entries = term.entries;
        int read = 0;
        int dropped = 0;
        int blocks = 0;
        for (int next = Math.max(from, term.next()); next < end; next = Math.max(next, term.next()))
        {
            int last = Math.min(end - 1, term.lastOfBlock(next));
            blocks++;
            // a block that isn't good enough isn't read, also if it goes on in the next window
            if (term.limitOfBlock() <= needed)
            {
                if (isSingleWord)
                    term.passBlocks(needed);
                next = last + 1;
                continue;
            }
            if (!askFilter(from, end))
                break;
            int row = term.row < next ? entries.advance(next) : term.row;
            while (row <= last)
            {
                int[] rowsOfBlock = entries.currentBlockRows();
                int limit = entries.currentBlockRowLimit();
                // the list stands on this row, so its place is one before
                int first = entries.advanceInCurrentBlock(row) - 1;
                int i = first;
                int size = 0;
                if (!asksFirst)
                {
                    for (; i < limit && rowsOfBlock[i] <= last; i++)
                        kept[size++] = i;
                }
                else
                {
                    // without a branch for each row
                    for (; i < limit && rowsOfBlock[i] <= last; i++)
                    {
                        kept[size] = i;
                        int place = rowsOfBlock[i] - from;
                        size += (int) (inFilter[place / Long.SIZE] >>> place) & 1;
                    }
                }
                entries.prepareCurrentBlockFrequencies(size);
                for (int j = 0; j < size; j++)
                    add(rowsOfBlock[kept[j]] - from, term.partOf(entries.currentBlockFreqAtChecked(kept[j]), term.lengthOf(rowsOfBlock[kept[j]])), isOnly);
                read += size;
                dropped += i - first - size;
                if (i < limit)
                    row = entries.advance(rowsOfBlock[i]);
                else
                {
                    // it would go past the row that it stands on
                    if (rowsOfBlock[limit - 1] > row)
                        entries.advance(rowsOfBlock[limit - 1]);
                    row = entries.nextPosting();
                }
            }
            term.row = row;
            read++;
        }
        reader.step((blocks + dropped) * SearchSteps.ENTRY + read * SearchSteps.RANKED_ENTRY);
    }

    private void add(int place, float part, boolean isOnly)
    {
        if (isOnly)
        {
            found[place / Long.SIZE] |= 1L << place;
            scores[place] += part;
            return;
        }
        foundOfWord[place / Long.SIZE] |= 1L << place;
        partsOfWord[place] = Math.max(partsOfWord[place], part);
    }

    private void addParts(ShortLists lists, int size)
    {
        int first = lists.starts[rows[0] >> lists.shift];
        int end = lists.starts[(rows[size - 1] >> lists.shift) + 1];
        for (int i = first; i < end; i++)
        {
            int place = Arrays.binarySearch(rows, 0, size, lists.rows[i]);
            if (place >= 0)
                partsOfWord[place] = Math.max(partsOfWord[place], lists.parts[i]);
        }
        reader.step((end - first) * SearchSteps.ENTRY);
    }

    /**
     * @param index of the word in the field
     * @return how many rows are left
     */
    private int addParts(Field field, OpenWord word, int size, double fieldNeeded, int index) throws IOException
    {
        double needed = fieldNeeded - field.limits[index];
        int left = field.minWords == 1 ? 0 : field.countWords(index);
        double neededOfTerm = field.neededOf(word, fieldNeeded);
        for (OpenTerm term : word.terms)
        {
            if (term.current <= neededOfTerm)
                continue;
            int count = 0;
            int i = 0;
            for (; i < size && term.row <= rows[size - 1]; i++)
            {
                if (term.row < rows[i])
                {
                    term.row = term.entries.advance(rows[i]);
                    count++;
                }
                if (term.row == rows[i])
                    partsOfWord[i] = Math.max(partsOfWord[i], term.part());
            }
            reader.step(i * SearchSteps.ENTRY + count * SearchSteps.RANKED_ENTRY);
        }
        if (word.others != null)
            addParts(word.others, size);
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            double sum = sums[i] + partsOfWord[i];
            int count = countsOfRows[i] + (partsOfWord[i] == 0 || word.isShare ? 0 : 1);
            if (sum > needed && !(field.isAll && !word.isShare && partsOfWord[i] == 0) && (field.minWords == 1 || count + left >= field.minWords))
            {
                countsOfRows[kept] = count;
                rows[kept] = rows[i];
                sums[kept++] = sum;
            }
            partsOfWord[i] = 0;
        }
        return kept;
    }
}
