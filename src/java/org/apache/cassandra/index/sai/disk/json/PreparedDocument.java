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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Set;
import javax.annotation.Nullable;

import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.text.KeyCount;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.lucene.util.StringHelper;

/**
 * The keys and the words of a document. To find them takes most of the time of a write, and needs none of the locks that adding them needs.
 */
public final class PreparedDocument
{
    private static final FastThreadLocal<byte[]> BUFFER = new FastThreadLocal<>();
    private static final FastThreadLocal<int[]> ONCE = new FastThreadLocal<>();
    /** Few, as the table is cleared for each document, and most strings for patterns are short. */
    private static final int MAX_KEPT_PLACES = 2048;

    @Nullable
    private final KeyCount count;
    @Nullable
    private final TextPaths textPaths;
    @Nullable
    private TextDocument texts;
    private boolean hasLongWord;
    private final boolean isDocument;
    private boolean isWhole;
    /** Each key starts with its length in two bytes. */
    byte[] keys;
    int size;
    /** 1 more than the starts of the keys that {@link #addOnce} has added, by their hashes, or 0. At most half of the places are used. */
    @Nullable
    private int[] once;
    private int onceCount;

    /**
     * @param json the document, or {@code null} for a row that has none
     * @param patternPaths as {@link DocumentKeys} has them
     * @param textPaths the analyzed paths, or {@code null} if there are none
     */
    public PreparedDocument(@Nullable ByteBuffer json, Set<String> patternPaths, @Nullable TextPaths textPaths)
    {
        this(json, patternPaths, textPaths, null, null);
    }

    /**
     * @param json can be {@code null} if the document is parsed
     * @param parsed the document validated for a client write or made from a row, or {@code null} to parse it here
     * @param count gets each different word and piece of a string for patterns, and can refuse the document. {@code null} for one that has to be indexed whatever it has
     */
    public PreparedDocument(@Nullable ByteBuffer json, Set<String> patternPaths, @Nullable TextPaths textPaths,
                            @Nullable ParsedDocument parsed, @Nullable KeyCount count)
    {
        this.count = count;
        keys = BUFFER.get();
        if (keys == null)
            keys = new byte[2048];
        else
            BUFFER.set(null);
        this.textPaths = textPaths;
        DocumentKeys reader = new DocumentKeys(this, patternPaths);
        isDocument = (json != null || parsed != null) && reader.read(json, parsed);
        isWhole = isDocument && reader.isWhole();
        if (once != null && once.length <= MAX_KEPT_PLACES)
        {
            Arrays.fill(once, 0);
            ONCE.set(once);
        }
        once = null;
    }

    /**
     * For a document that lacks something of its row.
     */
    public void setNotWhole()
    {
        if (!isWhole)
            return;
        isWhole = false;
        byte[] key = SegmentKeys.prefix("", SegmentKeys.NOT_WHOLE);
        add(key, key.length);
    }

    /**
     * For a part of a row that has neither a row marker nor a value that is indexed.
     */
    public void setNoValue()
    {
        byte[] key = SegmentKeys.prefix("", SegmentKeys.NO_VALUE);
        add(key, key.length);
    }

    void addTexts(JsonValue root)
    {
        if (textPaths == null)
            return;
        texts = textPaths.document(root, () -> hasLongWord = true, count);
    }

    void add(byte[] key, int length)
    {
        assert length <= 0xffff;
        int end = size + Short.BYTES + length;
        if (end > keys.length)
            keys = Arrays.copyOf(keys, Math.max(end, 2 * keys.length));
        ByteArrayUtil.putShort(keys, size, (short) length);
        System.arraycopy(key, 0, keys, size + Short.BYTES, length);
        size = end;
    }

    /**
     * For a part of a row, of which another part can have what this one deletes.
     *
     * @param path the name of a column, or empty for a deletion of the row
     */
    public void addDeletion(String path)
    {
        byte[] key = SegmentKeys.prefix(path, SegmentKeys.DELETION);
        add(key, key.length);
    }

    /**
     * @param path the name of a column of which something isn't there any more at a time, or an empty one if nothing of the row is
     */
    public void addExpiry(String path, long localDeletionTime)
    {
        byte[] key = SegmentKeys.key(SegmentKeys.prefix(path, SegmentKeys.DELETION), SegmentKeys.expiry(localDeletionTime));
        add(key, key.length);
    }

    /**
     * Adds a key for patterns unless it is there.
     *
     * @param start of the piece of a string in the key
     */
    void addOnce(String path, byte[] key, int start, int length)
    {
        if (once == null)
        {
            once = ONCE.get();
            if (once == null)
                once = new int[1024];
            else
                ONCE.set(null);
        }
        int place = StringHelper.murmurhash3_x86_32(key, 0, length, 0) & once.length - 1;
        for (; once[place] != 0; place = place + 1 & once.length - 1)
        {
            int other = once[place] - 1;
            if (ByteArrayUtil.getUnsignedShort(keys, other) == length && Arrays.equals(keys, other + Short.BYTES, other + Short.BYTES + length, key, 0, length))
                return;
        }
        if (count != null)
            count.add(path, length - start);
        once[place] = size + 1;
        add(key, length);
        if (2 * ++onceCount > once.length)
            growOnce();
    }

    private void growOnce()
    {
        int[] before = once;
        once = new int[2 * before.length];
        for (int start : before)
        {
            if (start == 0)
                continue;
            int length = ByteArrayUtil.getUnsignedShort(keys, start - 1);
            int place = StringHelper.murmurhash3_x86_32(keys, start - 1 + Short.BYTES, length, 0) & once.length - 1;
            while (once[place] != 0)
                place = place + 1 & once.length - 1;
            once[place] = start;
        }
    }

    /** After the last use of the prepared rows of an update. */
    public void release()
    {
        if (keys.length <= 65536)
            BUFFER.set(keys);
    }

    /**
     * @return {@code null} if the document has no text at the analyzed paths or couldn't be read
     */
    @Nullable
    TextDocument texts()
    {
        return texts;
    }

    /**
     * @return whether a word of its texts isn't indexed, as it has too many bytes
     */
    public boolean hasLongWord()
    {
        return hasLongWord;
    }

    boolean isDocument()
    {
        return isDocument;
    }

    /**
     * @return as {@link DocumentKeys#isWhole}
     */
    boolean isWhole()
    {
        return isWhole;
    }

    /**
     * @return about how much memory it takes
     */
    public long bytes()
    {
        return (long) keys.length + (texts == null ? 0 : texts.bytes());
    }
}
