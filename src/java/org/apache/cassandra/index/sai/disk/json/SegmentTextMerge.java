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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.CheckedSources;
import org.apache.cassandra.index.json.text.RowMap;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextSegmentWriter;
import org.apache.cassandra.index.json.text.TextSource;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Writes the words of the analyzed paths for new segments from those that others have. The rows get the numbers that {@link SegmentMerge} gives them.
 */
public final class SegmentTextMerge
{
    private final List<TextSource> sources = new ArrayList<>();
    private final List<RowNumbers> maps = new ArrayList<>();
    private final List<Boolean> areAscending = new ArrayList<>();

    private final SearchLimit stop;
    /** From the first output on. */
    @Nullable
    private CheckedSources checked;

    /**
     * @param stop called with the steps of the merge, to end it
     */
    public SegmentTextMerge(SearchLimit stop)
    {
        this.stop = stop;
    }

    /**
     * @param numbers the rows of the outputs, all outputs one after the other
     * @param isAscending whether they are in the order of the rows of the source
     */
    public void add(TextSource source, RowNumbers numbers, boolean isAscending)
    {
        sources.add(source);
        maps.add(numbers);
        areAscending.add(isAscending);
    }

    /**
     * Writes the only output, which has to be done before its segment is complete.
     */
    public void write(SegmentFiles files, int rowCount) throws IOException
    {
        write(List.of(files), new int[]{ 0, rowCount });
    }

    /**
     * Writes some of the outputs. All sources have been added before the first ones.
     *
     * @param bounds the first row of each and the end, among the rows of all outputs
     */
    public void write(List<SegmentFiles> files, int[] bounds) throws IOException
    {
        int firstRow = bounds[0];
        int[] local = new int[bounds.length];
        for (int i = 1; i < bounds.length; i++)
            local[i] = bounds[i] - firstRow;
        int rowCount = local[files.size()];
        List<RowMap> ofOutput = new ArrayList<>(maps.size());
        for (int i = 0; i < maps.size(); i++)
            ofOutput.add(map(maps.get(i), firstRow, rowCount, areAscending.get(i)));
        if (checked == null)
            checked = CheckedSources.of(sources, stop);
        SegmentTextFiles[] outputs = new SegmentTextFiles[files.size()];
        try
        {
            for (int i = 0; i < outputs.length; i++)
                outputs[i] = files.get(i).textFiles();
            TextSegmentWriter.write(outputs, files.get(0).textPaths, local, checked, ofOutput, stop);
        }
        finally
        {
            FileUtils.closeQuietly(outputs);
        }
    }

    private static RowMap map(RowNumbers numbers, int firstRow, int rowCount, boolean isAscending)
    {
        return new RowMap()
        {
            @Override
            public int outputRow(int row)
            {
                int number = numbers.get(row) - firstRow;
                return number >= 0 && number < rowCount ? number : DROPPED;
            }

            @Override
            public boolean isAscending()
            {
                return isAscending;
            }
        };
    }
}
