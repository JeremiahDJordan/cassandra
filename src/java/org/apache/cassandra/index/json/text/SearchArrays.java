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
 * The arrays that a ranked search uses in one segment after the other. Several threads can't share them.
 */
public final class SearchArrays
{
    /** The rows that can be good enough, with what they have so far. */
    int[] rows = new int[0];
    double[] sums = new double[0];
    /** Of the words that a row has, for a search that needs several but not all. */
    int[] countsOfRows = new int[0];
    long[] inFilter = new long[0];
    /** For a search by rows that combines the scores of several fields. */
    int[] totalRows = new int[0];
    int[] rowIndices = new int[0];
    double[] totalSums = new double[0];
    double[] bestSums = new double[0];

    /** These hold nothing but 0 when the search of a segment is over. */
    float[] parts = new float[0];
    double[] scores = new double[0];
    int[] counts = new int[0];
    long[] found = new long[0];
    long[] foundOfWord = new long[0];
    double[] totalScores = new double[0];
    double[] bestScores = new double[0];
    long[] totalFound = new long[0];

    private boolean isInUse;

    void start()
    {
        // a search that was stopped leaves something in them
        if (isInUse)
        {
            parts = new float[parts.length];
            scores = new double[scores.length];
            counts = new int[counts.length];
            found = new long[found.length];
            foundOfWord = new long[foundOfWord.length];
            totalScores = new double[totalScores.length];
            bestScores = new double[bestScores.length];
            totalFound = new long[totalFound.length];
        }
        isInUse = true;
    }

    void finish()
    {
        isInUse = false;
    }

    void makeRoomForRows(int count)
    {
        if (rows.length >= count)
            return;
        rows = new int[count];
        sums = new double[count];
        parts = new float[count];
        countsOfRows = new int[count];
    }

    void makeRoomForMultiFieldRows(int count)
    {
        makeRoomForRows(count);
        if (totalRows.length >= count)
            return;
        totalRows = new int[count];
        rowIndices = new int[count];
        totalSums = new double[count];
        bestSums = new double[count];
    }

    void makeRoomForWindow(int wordsOfBits)
    {
        makeRoomForRows(wordsOfBits * Long.SIZE);
        if (found.length >= wordsOfBits)
            return;
        scores = new double[wordsOfBits * Long.SIZE];
        counts = new int[wordsOfBits * Long.SIZE];
        found = new long[wordsOfBits];
        foundOfWord = new long[wordsOfBits];
        inFilter = new long[wordsOfBits];
    }

    void makeRoomForMultiFieldWindow(int wordsOfBits)
    {
        makeRoomForWindow(wordsOfBits);
        if (totalFound.length < wordsOfBits)
            totalFound = new long[wordsOfBits];
        if (totalScores.length < wordsOfBits * Long.SIZE)
        {
            totalScores = new double[wordsOfBits * Long.SIZE];
            bestScores = new double[wordsOfBits * Long.SIZE];
        }
    }
}
