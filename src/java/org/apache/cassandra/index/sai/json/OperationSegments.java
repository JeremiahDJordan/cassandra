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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.KeySource;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.disk.json.SegmentMerge;
import org.apache.cassandra.index.sai.disk.json.SegmentTextMerge;
import org.apache.cassandra.index.sai.disk.json.SegmentWriter;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.CompressionParams;

/**
 * What the writers of all sstables of one flush or compaction share: the segments that have the documents already, and one pass
 * over them for all new segments whose sstables have all of their rows.
 */
final class OperationSegments
{
    private static final Logger logger = LoggerFactory.getLogger(OperationSegments.class);

    static final int BLOCK_BYTES = 4096;
    /** The same number of open files as for the parts of a build. Each text output has four files and four files of checksums. */
    @VisibleForTesting
    static volatile int textOutputsOfAPass = ParsedDocuments.MERGED_PARTS / 2;
    /** Of all sstables that one pass over the sources writes, as it numbers their rows one after the other. */
    @VisibleForTesting
    static volatile int maxRowsOfAPass = Integer.MAX_VALUE;

    private final List<SegmentSource> sources;
    @Nullable
    final MemtableDocuments memtable;
    @Nullable
    private final CompressionParams compression;
    private final SearchLimit stop;
    private final Consumer<SSTableSegmentWriter> onWritten;
    /** Those without a segment yet. */
    private final List<SSTableSegmentWriter> writers = new ArrayList<>();

    /**
     * @param memtable the source of a flush, or null for a compaction or build
     * @param compression of the new segments, or {@code null}
     * @param stop called while words are merged, to end the operation
     * @param onWritten called for each sstable whose segment is complete
     */
    OperationSegments(List<SegmentSource> sources, @Nullable MemtableDocuments memtable, @Nullable CompressionParams compression, SearchLimit stop,
                      Consumer<SSTableSegmentWriter> onWritten)
    {
        this.onWritten = onWritten;
        this.sources = sources;
        this.memtable = memtable;
        this.compression = compression;
        this.stop = stop;
    }

    List<SegmentSource> sources()
    {
        return sources;
    }

    synchronized void add(SSTableSegmentWriter writer)
    {
        writers.add(writer);
    }

    synchronized void remove(SSTableSegmentWriter writer)
    {
        writers.remove(writer);
    }

    /**
     * Writes the segment of a finished sstable, unless another writer has done it.
     */
    synchronized void write(SSTableSegmentWriter finished) throws IOException
    {
        if (!writers.contains(finished))
            return;
        List<SSTableSegmentWriter> outputs = new ArrayList<>();
        for (SSTableSegmentWriter writer : writers)
        {
            if (writer == finished || memtable != null || writer.hasAllRows())
                outputs.add(writer);
        }
        for (SSTableSegmentWriter output : outputs)
            output.finishPartition();
        // the sstables of an operation don't overlap
        outputs.sort(Comparator.comparingLong(SSTableSegmentWriter::firstToken));
        int start = 0;
        long rows = 0;
        for (int i = 0; i < outputs.size(); i++)
        {
            int rowsOfOutput = outputs.get(i).rowCount();
            if (i > start && rows + rowsOfOutput > maxRowsOfAPass)
            {
                writeOrGiveUp(outputs.subList(start, i));
                start = i;
                rows = 0;
            }
            rows += rowsOfOutput;
        }
        writeOrGiveUp(outputs.subList(start, outputs.size()));
    }

    private void writeOrGiveUp(List<SSTableSegmentWriter> outputs) throws IOException
    {
        try
        {
            write(outputs);
        }
        catch (IOException | RuntimeException | AssertionError e)
        {
            // damage can show itself in any way, also when the keys of the outputs are written
            if (!hasDamagedSource())
                throw e;
            // the segments are made of the documents when the sstables are in the table, so the operation goes on
            logger.error("The JSON segment of an input is damaged, those of the outputs have to be built from their documents", e);
            for (SSTableSegmentWriter output : outputs)
                output.giveUp();
        }
        // a later pass can fail
        writers.removeAll(outputs);
    }

    private boolean hasDamagedSource()
    {
        for (SegmentSource source : sources)
        {
            if (source.isDamaged())
                return true;
        }
        return false;
    }

    /**
     * @param ofShards by shard the numbers of its rows
     */
    private static void addTexts(MemtableTexts texts, RowNumbers[] ofShards, SegmentTextMerge merge)
    {
        RowNumbers numbers = new RowNumbers(texts.text.rows());
        for (int row = 0; row < texts.text.rows(); row++)
        {
            int number = ofShards[texts.shard(row)].get(texts.rowOfShard(row));
            if (number != SegmentMerge.DROPPED)
                numbers.set(row, number);
        }
        if (!numbers.isEmpty())
            merge.add(texts.text, numbers, false);
    }

    private void write(List<SSTableSegmentWriter> outputs) throws IOException
    {
        int[] bounds = new int[outputs.size() + 1];
        for (int i = 0; i < outputs.size(); i++)
            bounds[i + 1] = bounds[i] + outputs.get(i).rowCount();

        List<KeySource> inputs = new ArrayList<>();
        List<RowNumbers> maps = new ArrayList<>();
        List<SegmentWriter> segments = new ArrayList<>();
        SegmentTextMerge text = new SegmentTextMerge(stop);
        RowNumbers[] ofSources = new RowNumbers[sources.size()];
        try
        {
            for (int source = 0; source < sources.size(); source++)
            {
                RowNumbers numbers = outputs.get(0).numbers(source);
                if (outputs.size() > 1)
                {
                    numbers = sources.get(source).numbers();
                    for (int i = 0; i < outputs.size(); i++)
                        numbers.add(outputs.get(i).numbers(source), bounds[i]);
                }
                ofSources[source] = numbers;
                if (numbers.isEmpty())
                    continue;
                inputs.add(sources.get(source).keys());
                maps.add(numbers);
                if (sources.get(source).text() != null)
                    text.add(sources.get(source).text(), numbers, true);
            }
            if (memtable != null)
            {
                for (MemtableTexts ofShards : memtable.texts)
                    addTexts(ofShards, ofSources, text);
            }
            for (int i = 0; i < outputs.size(); i++)
            {
                outputs.get(i).finishRowKeys();
                outputs.get(i).parsed().addTo(inputs, maps, text, bounds[i]);
            }
            // before the segments have their own files open, and before the merge, which makes them complete
            if (outputs.get(0).files().textPaths() != null)
            {
                int most = textOutputsOfAPass;
                for (int from = 0; from < outputs.size(); from += most)
                {
                    int to = Math.min(outputs.size(), from + most);
                    List<SegmentFiles> files = new ArrayList<>(to - from);
                    for (int i = from; i < to; i++)
                        files.add(outputs.get(i).files());
                    text.write(files, Arrays.copyOfRange(bounds, from, to + 1));
                }
            }
            for (int i = 0; i < outputs.size(); i++)
            {
                SegmentFiles files = outputs.get(i).files();
                int rowCount = outputs.get(i).rowCount();
                segments.add(compression == null ? new SegmentWriter(files, rowCount, BLOCK_BYTES) : new SegmentWriter(files, rowCount, compression));
            }
            new SegmentMerge(inputs, maps.toArray(new RowNumbers[0]), segments, bounds).write();
        }
        finally
        {
            FileUtils.closeQuietly(inputs);
            FileUtils.closeQuietly(segments);
        }
        for (SSTableSegmentWriter output : outputs)
        {
            output.parsed().close();
            onWritten.accept(output);
        }
    }

    synchronized void close()
    {
        FileUtils.closeQuietly(sources);
    }
}
