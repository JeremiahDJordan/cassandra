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

/**
 * What the parts of a search cost, in steps of a {@link SearchLimit}.
 */
public final class SearchSteps
{
    /** Of an entry of a list of rows that is read. */
    public static final int ENTRY = 1;
    /** Of an entry when the lists of several words are read together. */
    public static final int ENTRY_OF_SEVERAL = 4;
    /** Of an entry that a ranked search moves to, with the score. */
    public static final int RANKED_ENTRY = 10;
    /** Of a look at the best score of a block of entries, which may then be skipped, and of a jump over whole blocks. */
    public static final int BLOCK = 100;
    /** Of a key that is walked over, besides one for each four of the bytes that it doesn't share with the key before. */
    public static final int KEY_WALKED = 5;
    /** Of a key that is left out because it shares a start with one that can't match. */
    public static final int KEY_SKIPPED = 2;
    /** Of a word that is walked over, besides one for each two of its bytes that are compared. */
    public static final int WORD_WALKED = 2;
    /** Of a value in a range that is counted in a segment. */
    public static final int VALUE_COUNTED = 30;
    /** Of a value in a range that is walked over in a memtable. */
    public static final int VALUE_IN_MEMORY = 75;
    /** Of a page with the keys of rows that is opened. */
    public static final int KEY_PAGE = 300;
    /** Of a key for which the filter of an sstable is asked. */
    public static final int KEY_IN_SSTABLE = 50;
    /** Of a word that matches a pattern, besides the walk to it. */
    public static final int MATCH = 70;
    /** Of a jump to the next word that can match. */
    public static final int JUMP = 400;
    /** Of a row that the index tests against another condition. */
    public static final int ROW_TESTED = 30;
    /** Of a row whose place in an order is read together with those of the rows after it. */
    public static final int RANK_READ = 5;
    /** Of a word or a key that is looked up in one segment. */
    public static final int LOOKUP = 1000;
    /** The same if many keys are looked up in their order. */
    public static final int LOOKUP_IN_ORDER = 200;
    /** Of a key that is looked up in one shard of a memtable. */
    public static final int LOOKUP_IN_MEMORY = 100;
    /** Of a word whose rows a ranked search looks up in one segment. */
    public static final int WORD_SEARCHED = 1700;
    /** Of a row that is read from the table and judged. */
    public static final int ROW_READ = 5000;
    /** The same if all rows are read, one after the other. */
    public static final int ROW_READ_IN_ORDER = ROW_READ / 2;
    /** Of a page that is read from a disk. */
    public static final int PAGE_READ = 30_000;
    /** Of a word of such a row, if its texts are cut into words. */
    public static final int WORD_READ = 300;
    /** Of a word of a row that a filter cuts the texts of. */
    public static final int WORD_TESTED = 50;

    private SearchSteps()
    {
    }

    public static int wordsRead(int words)
    {
        return (int) Math.min(Integer.MAX_VALUE, (long) WORD_READ * words);
    }

    public static int wordsTested(int words)
    {
        return (int) Math.min(Integer.MAX_VALUE, (long) WORD_TESTED * words);
    }

    /**
     * @param steps of one of the keys
     * @return the steps for so many keys, at most a billion, so that a filter with millions of values doesn't overflow
     */
    public static int lookedUp(int keys, int steps)
    {
        return (int) Math.min(1_000_000_000, (long) keys * steps);
    }

    /**
     * @return the steps for the keys of some conditions in one segment, which are looked up in their order
     */
    public static int lookedUp(int keys)
    {
        return LOOKUP + lookedUp(keys, LOOKUP_IN_ORDER);
    }

    /**
     * @param bytes of a key that are compared
     */
    public static int walked(int bytes)
    {
        return KEY_WALKED + bytes / 4;
    }

    /**
     * @param bytes of the words that are compared
     */
    public static int wordsWalked(int words, int bytes)
    {
        return words * WORD_WALKED + bytes / 2;
    }
}
