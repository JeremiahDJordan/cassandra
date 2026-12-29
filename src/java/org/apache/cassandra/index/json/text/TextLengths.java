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

import java.io.Closeable;
import java.io.IOException;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

/**
 * Stores 1-byte encoded document lengths ({@link TextDocument.Text#encodedLength}) for each path of a segment.
 * <p>
 * Dense paths store one byte per row side by side (read 512 bytes at a time for frequent terms), or zero bytes
 * when all rows share the same length. Sparse paths store sorted fixed-width row IDs (and lengths when they
 * vary) whenever smaller than a dense byte array.
 */
final class TextLengths implements Closeable
{
    static final int KIND_EMPTY = 0;
    static final int KIND_CONSTANT = 1;
    static final int KIND_DENSE = 2;
    static final int KIND_SPARSE = 3;
    static final int KIND_SPARSE_CONSTANT = 4;

    static final class PathMeta
    {
        final int kind;
        final byte constant;
        final long start;
        final long length;
        final int count;
        final int rowWidth;

        PathMeta(int kind, byte constant, long start, long length, int count, int rowWidth)
        {
            this.kind = kind;
            this.constant = constant;
            this.start = start;
            this.length = length;
            this.count = count;
            this.rowWidth = rowWidth;
        }

        long end()
        {
            return start + length;
        }

        boolean isDense()
        {
            return kind == KIND_DENSE;
        }
    }

    private final IndexInput input;
    private final PathMeta[] metas;
    private final int rowCount;

    TextLengths(IndexInput input, PathMeta[] metas, int rowCount) throws IOException
    {
        this.input = input;
        this.metas = metas;
        this.rowCount = rowCount;
        long fileLen = input.length();
        for (int p = 0; p < metas.length; p++)
        {
            PathMeta meta = metas[p];
            if (meta.kind < KIND_EMPTY || meta.kind > KIND_SPARSE_CONSTANT)
                throw new CorruptIndexException("Unknown lengths kind " + meta.kind + " for path " + p, input);
            if (meta.start < 0L || meta.length < 0L || meta.start + meta.length > fileLen)
                throw new CorruptIndexException("Invalid lengths range for path " + p, input);
            if (meta.kind == KIND_DENSE && meta.length != rowCount)
                throw new CorruptIndexException("Invalid dense lengths size " + meta.length + " for " + rowCount + " rows", input);
            if (meta.kind == KIND_SPARSE || meta.kind == KIND_SPARSE_CONSTANT)
            {
                if (meta.rowWidth < 1 || meta.rowWidth > Integer.BYTES || meta.count < 0)
                    throw new CorruptIndexException("Invalid sparse lengths metadata for path " + p, input);
                long expected = (long) meta.count * (meta.kind == KIND_SPARSE ? meta.rowWidth + 1 : meta.rowWidth);
                if (meta.length != expected)
                    throw new CorruptIndexException("Invalid sparse lengths size " + meta.length + " (expected " + expected + ')', input);
            }
        }
    }

    PathMeta meta(int path)
    {
        return metas[path];
    }

    /**
     * Writes one path's lengths to {@code out} and returns its {@link PathMeta}.
     * {@code lengths[row]} is {@code 0} when the row has no text at the path, and {@code 1..255} otherwise.
     */
    static PathMeta writePath(IndexOutput out, byte[] lengths, int rowCount, int count) throws IOException
    {
        if (count == 0)
            return new PathMeta(KIND_EMPTY, (byte) 0, out.getFilePointer(), 0L, 0, 0);

        byte first = 0;
        boolean allSame = true;
        int maxRow = 0;
        for (int r = 0; r < rowCount; r++)
        {
            byte v = lengths[r];
            if (v == 0)
                continue;
            maxRow = r;
            if (first == 0)
                first = v;
            else if (v != first)
                allSame = false;
        }

        long start = out.getFilePointer();
        if (count == rowCount && allSame)
            return new PathMeta(KIND_CONSTANT, first, start, 0L, count, 0);

        int rowWidth = SizedInts.nonZeroSize(maxRow & 0xFFFFFFFFL);
        long sparseBytes = (long) count * (allSame ? rowWidth : rowWidth + 1);
        if (count < rowCount && sparseBytes < rowCount)
        {
            byte[] rowBuf = new byte[Integer.BYTES];
            for (int r = 0; r < rowCount; r++)
            {
                if (lengths[r] == 0)
                    continue;
                writeUnsignedInt(rowBuf, r, rowWidth);
                out.writeBytes(rowBuf, 0, rowWidth);
            }
            if (!allSame)
            {
                for (int r = 0; r < rowCount; r++)
                {
                    if (lengths[r] != 0)
                        out.writeByte(lengths[r]);
                }
            }
            int kind = allSame ? KIND_SPARSE_CONSTANT : KIND_SPARSE;
            return new PathMeta(kind, allSame ? first : 0, start, out.getFilePointer() - start, count, rowWidth);
        }

        out.writeBytes(lengths, 0, rowCount);
        return new PathMeta(KIND_DENSE, (byte) 0, start, rowCount, count, 0);
    }

    private static void writeUnsignedInt(byte[] dst, int value, int width)
    {
        for (int i = width - 1; i >= 0; i--)
        {
            dst[i] = (byte) value;
            value >>>= 8;
        }
    }

    /**
     * Per-list reader of encoded 1-byte lengths for ascending rows.
     */
    interface Reader
    {
        byte length(int row) throws IOException;

        /**
         * @return whether the rows can come in any order
         */
        default boolean isForAnyOrder()
        {
            return true;
        }

        default void release()
        {
        }
    }

    Reader reader(int path)
    {
        PathMeta meta = metas[path];
        if (meta.kind == KIND_EMPTY)
            return row -> 0;
        if (meta.kind == KIND_CONSTANT)
            return row -> row >= 0 && row < rowCount ? meta.constant : 0;
        if (meta.kind == KIND_DENSE)
            return new DenseReader(input.clone(), meta.start, rowCount);
        return new SparseReader(input.clone(), meta.kind == KIND_SPARSE ? input.clone() : null, meta);
    }

    /**
     * @return a 512-byte buffered reader for dense 1-byte lengths, else {@code null}
     */
    @Nullable
    PathLengths pathLengths(int path)
    {
        PathMeta meta = metas[path];
        return meta.kind == KIND_DENSE ? new PathLengths(input.clone(), meta.start, rowCount) : null;
    }

    RowText.RowLengths rowLengths(int path)
    {
        Reader r = reader(path);
        return row -> {
            byte encoded = r.length(row);
            return encoded == 0 ? 0 : TextDocument.decodedLength(encoded);
        };
    }

    /**
     * Sequential iterator over rows that have a text at {@code path}, for merges.
     */
    TextSource.Lengths sourceLengths(int path)
    {
        PathMeta meta = metas[path];
        if (meta.kind == KIND_EMPTY)
        {
            return new TextSource.Lengths()
            {
                @Override
                public int next()
                {
                    return END;
                }

                @Override
                public int advance(int row)
                {
                    return END;
                }

                @Override
                public byte length()
                {
                    return 0;
                }
            };
        }
        if (meta.kind == KIND_CONSTANT)
        {
            return new TextSource.Lengths()
            {
                private int row = -1;

                @Override
                public int next()
                {
                    return advance(row + 1);
                }

                @Override
                public int advance(int target)
                {
                    row = target < rowCount ? target : END;
                    return row;
                }

                @Override
                public byte length()
                {
                    return meta.constant;
                }
            };
        }
        if (meta.kind == KIND_DENSE)
        {
            return new DenseSourceLengths(input.clone(), meta.start, rowCount);
        }
        return new SparseSourceLengths(input.clone(), meta.kind == KIND_SPARSE ? input.clone() : null, meta);
    }

    /**
     * Reads 512 contiguous 1-byte lengths at once for a dense path.
     */
    static final class PathLengths
    {
        private static final int ROWS = 1 << 9;

        private final IndexInput input;
        private final long start;
        private final int rowCount;
        private final byte[] read = new byte[ROWS];
        private int first = -1;

        private PathLengths(IndexInput input, long start, int rowCount)
        {
            this.input = input;
            this.start = start;
            this.rowCount = rowCount;
        }

        byte of(int row) throws IOException
        {
            int wanted = row & -ROWS;
            if (wanted != first)
            {
                first = -1;
                input.seek(start + wanted);
                input.readBytes(read, 0, Math.min(ROWS, rowCount - wanted));
                first = wanted;
            }
            return read[row - wanted];
        }
    }

    private static final class DenseReader implements Reader
    {
        private final IndexInput input;
        @Nullable
        private final TextInput textInput;
        private final long start;
        private final int rowCount;

        private DenseReader(IndexInput input, long start, int rowCount)
        {
            this.input = input;
            this.textInput = input instanceof TextInput ? (TextInput) input : null;
            this.start = start;
            this.rowCount = rowCount;
        }

        @Override
        public byte length(int row) throws IOException
        {
            if (row < 0 || row >= rowCount)
                return 0;
            if (textInput != null)
                return textInput.readByte(start + row);
            input.seek(start + row);
            return input.readByte();
        }

        @Override
        public void release()
        {
            if (textInput != null)
                textInput.release();
        }
    }

    private static final class SparseRows
    {
        private static final int LINEAR_STEP_LIMIT = 1;

        private final V10PageCursor rowCursor;
        @Nullable
        private final IndexInput lenInput;
        @Nullable
        private final TextInput lenTextInput;
        private final PathMeta meta;
        private final long lengthsStart;
        private int cachedPos = -1;
        private int cachedRow = -1;

        private SparseRows(IndexInput rowInput, @Nullable IndexInput lenInput, PathMeta meta)
        {
            this.rowCursor = new V10PageCursor((V10PageSource) rowInput);
            this.lenInput = lenInput;
            this.lenTextInput = lenInput instanceof TextInput ? (TextInput) lenInput : null;
            this.meta = meta;
            this.lengthsStart = meta.start + (long) meta.count * meta.rowWidth;
        }

        int count()
        {
            return meta.count;
        }

        int rowAt(int idx) throws IOException
        {
            if (idx == cachedPos)
                return cachedRow;
            long off = meta.start + (long) idx * meta.rowWidth;
            int w = meta.rowWidth;
            int rel = rowCursor.contiguousOffset(off, w);
            int r;
            if (rel >= 0)
            {
                r = (int) SizedInts.readUnsigned(rowCursor.currentBuffer(), rel, w);
            }
            else
            {
                rowCursor.seek(off);
                r = 0;
                for (int i = 0; i < w; i++)
                    r = (r << 8) | rowCursor.readUnsignedByte();
            }
            cachedPos = idx;
            cachedRow = r;
            return r;
        }

        int findAtOrAfter(int from, int target) throws IOException
        {
            int count = meta.count;
            if (from >= count)
                return count;
            int r = rowAt(from);
            if (r >= target)
                return from;
            int p = from + 1;
            int linearLimit = Math.min(count, from + 1 + LINEAR_STEP_LIMIT);
            while (p < linearLimit)
            {
                r = rowAt(p);
                if (r >= target)
                    return p;
                p++;
            }
            if (p >= count)
                return count;
            int lo = p - 1;
            int step = 2;
            int hi = lo + step;
            while (hi > lo && hi < count && rowAt(hi) < target)
            {
                lo = hi;
                step <<= 1;
                hi = lo + step;
            }
            if (lo + 1 >= count)
                return count;
            if (hi < 0 || hi >= count)
                hi = count - 1;
            lo++;
            while (lo < hi)
            {
                int mid = (lo + hi) >>> 1;
                if (rowAt(mid) < target)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            return rowAt(lo) >= target ? lo : count;
        }

        byte lengthAt(int idx) throws IOException
        {
            if (meta.kind == KIND_SPARSE_CONSTANT)
                return meta.constant;
            if (lenTextInput != null)
                return lenTextInput.readByte(lengthsStart + idx);
            lenInput.seek(lengthsStart + idx);
            return lenInput.readByte();
        }

        void release()
        {
            rowCursor.release();
            if (lenTextInput != null)
                lenTextInput.release();
        }
    }

    private static final class SparseReader implements Reader
    {
        private final SparseRows rows;
        private int pos;

        private SparseReader(IndexInput rowInput, @Nullable IndexInput lenInput, PathMeta meta)
        {
            this.rows = new SparseRows(rowInput, lenInput, meta);
        }

        @Override
        public byte length(int target) throws IOException
        {
            pos = rows.findAtOrAfter(pos, target);
            if (pos >= rows.count() || rows.rowAt(pos) != target)
                return 0;
            return rows.lengthAt(pos);
        }

        @Override
        public boolean isForAnyOrder()
        {
            return false;
        }

        @Override
        public void release()
        {
            rows.release();
        }
    }

    private static final class DenseSourceLengths implements TextSource.Lengths
    {
        private final IndexInput input;
        private final long start;
        private final int rowCount;
        private int row = -1;
        private byte current;

        private DenseSourceLengths(IndexInput input, long start, int rowCount)
        {
            this.input = input;
            this.start = start;
            this.rowCount = rowCount;
        }

        @Override
        public int next() throws IOException
        {
            return advance(row + 1);
        }

        @Override
        public int advance(int target) throws IOException
        {
            if (row >= 0 && target <= row)
                return row;
            if (target >= rowCount)
            {
                row = END;
                return END;
            }
            if (target != row + 1)
                input.seek(start + target);
            else if (row < 0)
                input.seek(start);
            for (int r = target; r < rowCount; r++)
            {
                byte v = input.readByte();
                if (v != 0)
                {
                    row = r;
                    current = v;
                    return r;
                }
            }
            row = END;
            return END;
        }

        @Override
        public byte length()
        {
            return current;
        }
    }

    private static final class SparseSourceLengths implements TextSource.Lengths
    {
        private final SparseRows rows;
        private int idx = -1;
        private int currentRow = -1;
        private byte currentLen;

        private SparseSourceLengths(IndexInput rowInput, @Nullable IndexInput lenInput, PathMeta meta)
        {
            this.rows = new SparseRows(rowInput, lenInput, meta);
        }

        @Override
        public int next() throws IOException
        {
            idx++;
            if (idx >= rows.count())
            {
                currentRow = END;
                return END;
            }
            currentRow = rows.rowAt(idx);
            currentLen = rows.lengthAt(idx);
            return currentRow;
        }

        @Override
        public int advance(int target) throws IOException
        {
            if (idx >= rows.count())
            {
                currentRow = END;
                return END;
            }
            if (idx >= 0 && currentRow >= target)
                return currentRow;
            idx = rows.findAtOrAfter(idx + 1, target);
            if (idx >= rows.count())
            {
                currentRow = END;
                return END;
            }
            currentRow = rows.rowAt(idx);
            currentLen = rows.lengthAt(idx);
            return currentRow;
        }

        @Override
        public byte length()
        {
            return currentLen;
        }
    }

    @Override
    public void close() throws IOException
    {
        input.close();
    }
}
