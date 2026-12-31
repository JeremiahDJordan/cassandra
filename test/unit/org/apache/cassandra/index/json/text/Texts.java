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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.json.text.TextPaths.Definition;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the tests of texts share.
 */
public final class Texts
{
    public static final TextPaths NO_PATHS = new TextPaths(List.of());

    private Texts()
    {
    }

    public static TextPaths paths(String analyzer, String... paths)
    {
        return new TextPaths(Stream.of(paths).map(path -> new Definition(path, analyzer, null).withPositions()).collect(Collectors.toList()));
    }

    /**
     * @param typing those of the paths with a second field for typing
     */
    static TextPaths typingPaths(String analyzer, List<String> typing, String... paths)
    {
        return new TextPaths(Stream.of(paths).map(path -> new Definition(path, analyzer, null, typing.contains(path), List.of()).withPositions()).collect(Collectors.toList()));
    }

    public static TextDocument document(TextPaths paths, String json)
    {
        try
        {
            return paths.document(DocumentParser.parse(ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)), 100,
                                                       DocumentParser.UNLIMITED_VALUES).root());
        }
        catch (InvalidJsonException e)
        {
            throw new AssertionError(json, e);
        }
    }

    static TextQuery.Options words(boolean isAll)
    {
        return options(isAll, 0, false);
    }

    static TextQuery.Options options(boolean isAll, int maxEdits, boolean hasPrefix)
    {
        try
        {
            return new TextQuery.Options(isAll, maxEdits, 1, hasPrefix, null);
        }
        catch (InvalidTextQueryException e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * Counts the words of documents, one after the other.
     */
    public static class CountedWords implements TextIndex
    {
        private final List<TextDocument> documents;

        public CountedWords(List<TextDocument> documents)
        {
            this.documents = documents.stream().filter(Objects::nonNull).collect(Collectors.toList());
        }

        private Stream<TextDocument.Text> texts(int path)
        {
            return documents.stream().map(document -> document.text(path)).filter(Objects::nonNull);
        }

        @Override
        public void addPath(TextStatistics statistics, int i, int path)
        {
            statistics.addPath(i, texts(path).count(), texts(path).mapToLong(TextDocument.Text::length).sum());
        }

        @Override
        public long documents(int path, byte[] word)
        {
            return texts(path).filter(text -> text.frequency(word) > 0).count();
        }

        @Override
        public Words wordList(int path)
        {
            TreeSet<ByteBuffer> words = new TreeSet<>(ByteBufferUtil::compareUnsigned);
            texts(path).forEach(text -> IntStream.range(0, text.size()).forEach(i -> words.add(ByteBuffer.wrap(text.word(i)))));
            return new Words()
            {
                private ByteBuffer current;

                @Override
                public boolean seek(ByteBuffer from)
                {
                    current = words.ceiling(from);
                    return current != null;
                }

                @Override
                public boolean next()
                {
                    current = words.higher(current);
                    return current != null;
                }

                @Override
                public ByteBuffer word()
                {
                    return current.duplicate();
                }

                @Override
                public long documents()
                {
                    return CountedWords.this.documents(path, current.array());
                }
            };
        }
    }

    /**
     * @return what comes out at the other side
     */
    static <T> T copy(T value, IVersionedSerializer<T> serializer) throws IOException
    {
        return serializer.deserialize(new DataInputBuffer(bytes(value, serializer)), MessagingService.current_version);
    }

    static <T> byte[] bytes(T value, IVersionedSerializer<T> serializer) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(value, out, MessagingService.current_version);
            assertThat((long) out.getLength()).isEqualTo(serializer.serializedSize(value, MessagingService.current_version));
            return out.toByteArray();
        }
    }

    public static TextStatistics statistics(TextQuery query, List<TextDocument> documents)
    {
        // as if they were in two segments
        int half = documents.size() / 2;
        try
        {
            return TextStatistics.of(query, List.of(new CountedWords(documents.subList(0, half)),
                                                    new CountedWords(documents.subList(half, documents.size()))), steps -> {});
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }
}
