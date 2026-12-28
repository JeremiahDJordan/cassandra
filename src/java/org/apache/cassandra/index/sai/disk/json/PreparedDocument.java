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
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * The keys and the words of a document. To find them takes most of the time of a write, and needs none of the locks that adding them needs.
 */
public final class PreparedDocument
{
    private static final FastThreadLocal<byte[]> BUFFER = new FastThreadLocal<>();

    private final ByteBuffer json;
    @Nullable
    private final TextPaths textPaths;
    @Nullable
    private TextDocument texts;
    private boolean hasLongWord;
    private final boolean isDocument;
    private final boolean isWhole;
    /** Each key starts with its length in two bytes. */
    byte[] keys;
    int size;

    /**
     * @param json the document, or {@code null} for a row that has none
     * @param patternPaths as {@link DocumentKeys} has them
     * @param textPaths the analyzed paths, or {@code null} if there are none
     */
    public PreparedDocument(@Nullable ByteBuffer json, Set<String> patternPaths, @Nullable TextPaths textPaths)
    {
        this.json = json;
        keys = BUFFER.get();
        if (keys == null)
            keys = new byte[2048];
        else
            BUFFER.set(null);
        this.textPaths = textPaths;
        DocumentKeys reader = new DocumentKeys(this, patternPaths);
        isDocument = json != null && reader.read(json);
        isWhole = isDocument && reader.isWhole();
    }

    void start(JsonValue root)
    {
        if (textPaths == null)
            return;
        texts = textPaths.document(root, () -> hasLongWord = true);
        if (texts != null)
            texts.prepare();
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
     * @return about how much memory it takes, with a text as large as the document
     */
    public long bytes()
    {
        return (long) keys.length + (texts == null ? 0 : json.remaining());
    }

    public boolean isOf(ByteBuffer other)
    {
        return other.equals(json);
    }
}
