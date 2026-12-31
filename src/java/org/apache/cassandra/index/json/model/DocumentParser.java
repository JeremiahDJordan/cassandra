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

package org.apache.cassandra.index.json.model;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntObjectHashMap;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NullValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.utils.Hex;

/**
 * The only parser of the index, for documents and for query expressions: RFC 8259 and nothing more, with an object as
 * the root.
 * <p>
 * Of two members with the same name in one object the last one wins, and a lone surrogate in a string is replaced by
 * U+FFFD. The {@link ParsedDocument} tells where that happened, so that the caller can reject it.
 */
public final class DocumentParser
{
    /** The nested levels that a text can have, whatever the limits of the index are. */
    public static final int MAX_NESTING = 1_000;

    /** The limit on the number of values that is never reached. */
    public static final int UNLIMITED_VALUES = Integer.MAX_VALUE;

    static final JsonFactory FACTORY = createFactory();

    private static final char REPLACEMENT = '\uFFFD';
    private static final int[] UUID_GROUPS = { 8, 4, 4, 4, 12 };
    private static final int OBJECT_ID_LENGTH = 24;
    /** Every whole number of so many characters is a {@code long}. */
    private static final int MAX_LENGTH_OF_ANY_LONG = 18;
    /** The numbers of one digit: the text of an array of them is much smaller than one object for each. */
    private static final NumberValue[] DIGITS = digits();
    private static final FastThreadLocal<CharsetDecoder> UTF8_DECODER = new FastThreadLocal<CharsetDecoder>()
    {
        @Override
        protected CharsetDecoder initialValue()
        {
            return StandardCharsets.UTF_8.newDecoder();
        }
    };

    private final JsonParser parser;
    private final int maxNumberLength;
    private final int maxParsedValues;
    private final boolean keepsId;
    private int parsedValues;
    private String duplicateMember;
    private String loneSurrogate;

    private static NumberValue[] digits()
    {
        NumberValue[] digits = new NumberValue[10];
        for (int i = 0; i < digits.length; i++)
            digits[i] = new NumberValue(null, (long) i);
        return digits;
    }

    private DocumentParser(JsonParser parser,
                           int maxNumberLength,
                           int maxParsedValues,
                           boolean keepsId)
    {
        this.parser = parser;
        this.maxNumberLength = maxNumberLength;
        this.maxParsedValues = maxParsedValues;
        this.keepsId = keepsId;
    }

    private static JsonFactory createFactory()
    {
        JsonFactoryBuilder builder = new JsonFactoryBuilder();
        // do not share a table of field names between documents
        builder.disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
               .disable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
               .disable(JsonFactory.Feature.FAIL_ON_SYMBOL_HASH_OVERFLOW)
               .disable(JsonFactory.Feature.CHARSET_DETECTION)
               .enable(JsonFactory.Feature.USE_THREAD_LOCAL_FOR_BUFFER_RECYCLING);
        builder.enable(StreamReadFeature.AUTO_CLOSE_SOURCE)
               .disable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
               .disable(StreamReadFeature.IGNORE_UNDEFINED)
               .disable(StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION)
               .disable(StreamReadFeature.CLEAR_CURRENT_TOKEN_ON_CLOSE)
               .disable(StreamReadFeature.USE_FAST_DOUBLE_PARSER)
               .disable(StreamReadFeature.USE_FAST_BIG_NUMBER_PARSER);
        for (JsonReadFeature extension : JsonReadFeature.values())
            builder.disable(extension);
        // the index has its own limits
        builder.streamReadConstraints(StreamReadConstraints.builder()
                                                           .maxNestingDepth(MAX_NESTING)
                                                           .maxDocumentLength(Long.MAX_VALUE)
                                                           .maxTokenCount(Long.MAX_VALUE)
                                                           .maxNameLength(Integer.MAX_VALUE)
                                                           .maxStringLength(Integer.MAX_VALUE)
                                                           .maxNumberLength(Integer.MAX_VALUE)
                                                           .build());
        return builder.build();
    }

    /**
     * Parses a stored document. A top-level {@code _id} is checked like the rest of the text, but it is not in the
     * tree: nothing below it is ever indexed or compared.
     * <p>
     * The size of the text is not tested here: see {@link DocumentValidator#validate} and {@link DocumentWalk#walk}.
     *
     * @param utf8 the stored text; its position is not changed
     * @param maxNumberLength the characters above which a number is unrepresentable
     * @param maxParsedValues the number of values above which the parser stops, or {@link #UNLIMITED_VALUES}
     * @throws TooManyValuesException if the parser stopped at that number
     */
    public static ParsedDocument parse(ByteBuffer utf8,
                                       int maxNumberLength,
                                       int maxParsedValues) throws InvalidJsonException
    {
        return parse(utf8, maxNumberLength, maxParsedValues, false, null);
    }

    /** The paths that a filter and an order read. At the end of a path it needs the whole value. */
    public static final class Paths
    {
        private static final Paths ALL = new Paths();
        static
        {
            ALL.whole = true;
        }

        private final Map<String, Paths> members = new HashMap<>();
        private IntObjectHashMap<Paths> positions;
        private boolean throughArrays;
        private boolean whole;

        public void add(List<String> segments)
        {
            add(segments, false);
        }

        /**
         * Adds a path that goes through arrays of objects at steps that don't name a position.
         */
        public void addThroughArrays(List<String> segments)
        {
            add(segments, true);
        }

        private void add(List<String> segments, boolean throughArrays)
        {
            Paths paths = this;
            for (int i = 0; i < segments.size(); i++)
            {
                if (paths.whole)
                    return;
                String segment = segments.get(i);
                Paths child = paths.members.computeIfAbsent(segment, name -> new Paths());
                int position = EscapedPaths.arrayPosition(segment);
                if (position >= 0)
                {
                    if (paths.positions == null)
                        paths.positions = new IntObjectHashMap<>();
                    paths.positions.put(position, child);
                }
                else if (throughArrays && i > 0)
                    paths.throughArrays = true;
                paths = child;
            }
            paths.whole = true;
        }

        /**
         * @return the first segments of the paths
         */
        public Set<String> members()
        {
            return Collections.unmodifiableSet(members.keySet());
        }

        @Nullable
        private Paths element(int position, boolean isObject)
        {
            Paths atPosition = positions == null ? null : positions.get(position);
            if (!isObject || !throughArrays)
                return atPosition;
            // an element with paths of both kinds is rare, so all of it is kept
            return atPosition == null ? this : ALL;
        }
    }

    /** Checks the whole document but keeps only the values at the given paths and their parents. */
    public static ObjectValue parsePaths(ByteBuffer utf8, int maxNumberLength, Paths paths) throws InvalidJsonException
    {
        return parse(utf8, maxNumberLength, UNLIMITED_VALUES, false, paths).root();
    }

    private static ParsedDocument parse(ByteBuffer utf8,
                                        int maxNumberLength,
                                        int maxParsedValues,
                                        boolean keepsId,
                                        @Nullable Paths paths) throws InvalidJsonException
    {
        try (JsonParser parser = FACTORY.createParser(new Utf8Reader(utf8.duplicate())))
        {
            return new DocumentParser(parser, maxNumberLength, maxParsedValues, keepsId).parse(paths);
        }
        catch (CharacterCodingException e)
        {
            throw notUtf8();
        }
        catch (IOException e)
        {
            throw invalid(e);
        }
    }

    private static InvalidJsonException notUtf8()
    {
        return new InvalidJsonException("The text is not valid UTF-8");
    }

    /**
     * Accepts and rejects a stored document as {@link #parse(ByteBuffer, int, int)} does, without building its tree or
     * decoding the whole text at once: it takes no memory proportional to the text but for one member name or one
     * number.
     *
     * @param utf8 the stored text; its position is not changed
     */
    public static void check(ByteBuffer utf8) throws InvalidJsonException
    {
        try (JsonParser parser = FACTORY.createParser(new Utf8Reader(utf8.duplicate())))
        {
            startRoot(parser);
            skipContents(parser);
            endRoot(parser);
        }
        catch (CharacterCodingException e)
        {
            throw notUtf8();
        }
        catch (IOException e)
        {
            throw invalid(e);
        }
    }

    private static void skipContents(JsonParser parser) throws IOException, InvalidJsonException
    {
        for (int depth = 1; depth > 0; )
        {
            JsonToken token = parser.nextToken();
            if (token == JsonToken.FIELD_NAME)
                memberName(parser, parser.currentName());
            else if (token.isStructStart())
                depth++;
            else if (token.isStructEnd())
                depth--;
        }
    }

    /**
     * Parses a query expression, whose size the caller limits.
     *
     * @param utf8 its position is not changed
     * @param maxNumberLength the characters above which a number is unrepresentable
     */
    public static ParsedDocument parseExpression(ByteBuffer utf8, int maxNumberLength) throws InvalidJsonException
    {
        return parse(utf8, maxNumberLength, UNLIMITED_VALUES, true, null);
    }

    /**
     * @return an expression with just the filter of a validated query, in its original spelling for the replicas
     */
    public static ByteBuffer filterOfExpression(ByteBuffer utf8)
    {
        String text = StandardCharsets.UTF_8.decode(utf8.duplicate()).toString();
        try (JsonParser parser = FACTORY.createParser(text))
        {
            parser.nextToken();
            while (parser.nextToken() == JsonToken.FIELD_NAME)
            {
                boolean filter = "filter".equals(parser.currentName());
                parser.nextToken();
                int start = (int) parser.currentTokenLocation().getCharOffset();
                parser.skipChildren();
                if (filter)
                    return StandardCharsets.UTF_8.encode("{\"filter\":" + text.substring(start, (int) parser.currentLocation().getCharOffset()) + '}');
            }
            return StandardCharsets.UTF_8.encode("{}");
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The messages of Jackson quote the text, so only the position is kept.
     */
    private static InvalidJsonException invalid(IOException e)
    {
        if (e instanceof StreamConstraintsException)
            return new InvalidJsonException("The JSON has more than " + MAX_NESTING + " nested levels");
        if (!(e instanceof JsonProcessingException))
            throw new UncheckedIOException(e);

        JsonLocation location = ((JsonProcessingException) e).getLocation();
        return new InvalidJsonException("The text is not valid JSON, at line " + location.getLineNr() +
                                        ", column " + location.getColumnNr());
    }

    private ParsedDocument parse(@Nullable Paths paths) throws IOException, InvalidJsonException
    {
        startRoot(parser);
        ObjectValue root = parseRoot(paths);
        endRoot(parser);
        return new ParsedDocument(root, duplicateMember, loneSurrogate);
    }

    private static void startRoot(JsonParser parser) throws IOException, InvalidJsonException
    {
        JsonToken first = parser.nextToken();
        if (first == null)
            throw new InvalidJsonException("The text is empty");
        if (first != JsonToken.START_OBJECT)
            throw new InvalidJsonException("The root of the JSON is not an object");
    }

    private static void endRoot(JsonParser parser) throws IOException, InvalidJsonException
    {
        if (parser.nextToken() != null)
            throw new InvalidJsonException("The JSON is followed by more text");
    }

    /**
     * Not recursive: the nesting allowed is too deep for the stack of a thread of the node.
     */
    private ObjectValue parseRoot(@Nullable Paths paths) throws IOException, InvalidJsonException
    {
        OpenContainer open = new OpenContainer(null, true, true, paths);
        while (true)
        {
            JsonToken token = parser.nextToken();
            Paths child = null;
            if (token.isScalarValue() || token.isStructStart())
            {
                countValue();
                if (open.paths != null && !open.paths.whole)
                {
                    child = open.isArray ? open.paths.element(open.size, token == JsonToken.START_OBJECT) : open.paths.members.get(open.name);
                    if (child == null)
                    {
                        if (token.isStructStart())
                            skipContents(parser);
                        if (open.isArray)
                            open.size++;
                        else
                            open.skippedMember = true;
                        continue;
                    }
                }
            }
            JsonValue value;
            switch (token)
            {
                case FIELD_NAME:
                    open.name = memberName(parser, parser.currentName());
                    continue;
                case START_OBJECT:
                case START_ARRAY:
                    open = new OpenContainer(open, token == JsonToken.START_OBJECT, isKept(open), child);
                    continue;
                case END_OBJECT:
                    // the root is never an extended value
                    if (open.parent == null)
                        return root(open.members);
                    // An omitted member can leave a single $date or other extended name.
                    if (open.skippedMember)
                        value = ObjectValue.of(open.members);
                    else
                        value = open.isKept ? objectOrExtended(open.members) : NullValue.INSTANCE;
                    open = open.parent;
                    break;
                case END_ARRAY:
                    value = open.isKept ? ArrayValue.of(open.elements) : NullValue.INSTANCE;
                    open = open.parent;
                    break;
                case VALUE_STRING:
                    if (isKept(open))
                        value = new TextValue(Kind.STRING, string(parser.getText(), open));
                    else
                    {
                        if (loneSurrogate == null && loneSurrogateFrom(parser.getText(), 0) >= 0)
                            loneSurrogate = open.pathOfCurrent();
                        value = NullValue.INSTANCE;
                    }
                    break;
                case VALUE_NUMBER_INT:
                    value = isKept(open) ? number(parser.getText(), true) : NullValue.INSTANCE;
                    break;
                case VALUE_NUMBER_FLOAT:
                    value = isKept(open) ? number(parser.getText(), false) : NullValue.INSTANCE;
                    break;
                case VALUE_TRUE:
                    value = BooleanValue.TRUE;
                    break;
                case VALUE_FALSE:
                    value = BooleanValue.FALSE;
                    break;
                case VALUE_NULL:
                    value = NullValue.INSTANCE;
                    break;
                default:
                    throw new IllegalStateException("Unexpected token " + token);
            }
            if (open.add(value) && duplicateMember == null)
                duplicateMember = open.pathOfCurrent();
        }
    }

    private void countValue() throws TooManyValuesException
    {
        parsedValues++;
        if (parsedValues > maxParsedValues)
            throw new TooManyValuesException(maxParsedValues);
    }

    /**
     * @return whether the value that starts in the container goes into the tree
     */
    private boolean isKept(OpenContainer container)
    {
        return container.isKept && (keepsId || container.parent != null || !container.name.equals(SpecialNames.ID));
    }

    private ObjectValue root(Map<String, JsonValue> members)
    {
        if (!keepsId)
            members.remove(SpecialNames.ID);
        return ObjectValue.of(members);
    }

    private NumberValue number(String text, boolean isInt)
    {
        if (text.length() == 1)
            return DIGITS[text.charAt(0) - '0'];
        Number canonical = Numbers.canonical(text, maxNumberLength);
        // a longer one can be rounded to a long
        boolean isTextOfLong = isInt && canonical instanceof Long && text.length() <= MAX_LENGTH_OF_ANY_LONG && !text.equals("-0");
        return new NumberValue(isTextOfLong ? null : text, canonical);
    }

    /**
     * Jackson rejects a lone surrogate in a name only when it is written as an escape.
     */
    private static String memberName(JsonParser parser, String name) throws InvalidJsonException
    {
        if (loneSurrogateFrom(name, 0) >= 0)
        {
            JsonLocation location = parser.currentTokenLocation();
            throw new InvalidJsonException("A member name has a lone surrogate, at line " + location.getLineNr() +
                                           ", column " + location.getColumnNr());
        }
        return name;
    }

    private String string(String text, OpenContainer container)
    {
        int lone = loneSurrogateFrom(text, 0);
        if (lone < 0)
            return text;

        if (loneSurrogate == null)
            loneSurrogate = container.pathOfCurrent();
        StringBuilder wellFormed = new StringBuilder(text);
        for (; lone >= 0; lone = loneSurrogateFrom(text, lone + 1))
            wellFormed.setCharAt(lone, REPLACEMENT);
        return wellFormed.toString();
    }

    /**
     * @param from not the second character of a surrogate pair
     * @return the index of the first lone surrogate from there, or -1
     */
    private static int loneSurrogateFrom(String text, int from)
    {
        for (int i = from; i < text.length(); i++)
        {
            char c = text.charAt(i);
            if (!Character.isSurrogate(c))
                continue;
            if (Character.isLowSurrogate(c) || i + 1 == text.length() || !Character.isLowSurrogate(text.charAt(i + 1)))
                return i;
            i++;
        }
        return -1;
    }

    private static JsonValue objectOrExtended(Map<String, JsonValue> members)
    {
        if (members.size() == 1)
        {
            Map.Entry<String, JsonValue> member = members.entrySet().iterator().next();
            JsonValue extended = extended(member.getKey(), member.getValue());
            if (extended != null)
                return extended;
        }
        return ObjectValue.of(members);
    }

    /**
     * @return the extended value, or {@code null} when the member does not make one
     */
    @Nullable
    private static JsonValue extended(String name, JsonValue value)
    {
        if (value.kind() == Kind.NUMBER)
        {
            Number canonical = ((NumberValue) value).canonical();
            return name.equals(SpecialNames.DATE) && canonical instanceof Long ? new DateValue((Long) canonical) : null;
        }
        if (value.kind() != Kind.STRING)
            return null;

        String text = ((TextValue) value).text();
        switch (name)
        {
            case SpecialNames.UUID:
                return isUuid(text) ? TypedValue.of(UUID.fromString(text)) : null;
            case SpecialNames.OBJECT_ID:
                return text.length() == OBJECT_ID_LENGTH && isHexadecimal(text, 0, OBJECT_ID_LENGTH)
                       ? new ObjectIdValue(Hex.hexToBytes(text))
                       : null;
            case SpecialNames.BINARY:
                return isBase64(text) ? new TextValue(Kind.BINARY, text) : null;
            default:
                return null;
        }
    }

    static boolean isUuid(String text)
    {
        int position = 0;
        for (int digits : UUID_GROUPS)
        {
            if (position > 0 && (position >= text.length() || text.charAt(position++) != '-'))
                return false;
            if (!isHexadecimal(text, position, digits))
                return false;
            position += digits;
        }
        return position == text.length();
    }

    static boolean isHexadecimal(String text, int from, int length)
    {
        if (from + length > text.length())
            return false;
        for (int i = from; i < from + length; i++)
        {
            char c = text.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')))
                return false;
        }
        return true;
    }

    /**
     * What {@link java.util.Base64#getDecoder} accepts, without decoding it.
     */
    private static boolean isBase64(String text)
    {
        int digits = 0;
        while (digits < text.length() && isBase64Digit(text.charAt(digits)))
            digits++;
        int padding = text.length() - digits;
        for (int i = digits; i < text.length(); i++)
        {
            if (text.charAt(i) != '=')
                return false;
        }
        int lastDigits = digits % 4;
        return lastDigits != 1 && (padding == 0 || (lastDigits != 0 && lastDigits + padding == 4));
    }

    private static boolean isBase64Digit(char c)
    {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/';
    }

    /**
     * An array or an object whose end is not read yet. One that is not kept has the names of its members, to find the
     * duplicates, and the number of its elements.
     */
    private static final class OpenContainer
    {
        @Nullable
        private final OpenContainer parent;
        private final Map<String, JsonValue> members;
        private final List<JsonValue> elements;
        private final boolean isArray;
        private final boolean isKept;
        @Nullable
        private final Paths paths;
        private boolean skippedMember;
        private int size;
        private String name;

        private OpenContainer(@Nullable OpenContainer parent, boolean isObject, boolean isKept, @Nullable Paths paths)
        {
            this.parent = parent;
            this.isArray = !isObject;
            this.isKept = isKept;
            this.paths = paths;
            members = isObject ? new LinkedHashMap<>() : null;
            elements = isArray && isKept ? new ArrayList<>() : null;
        }

        /**
         * @return whether the value replaces a member with the same name
         */
        private boolean add(JsonValue value)
        {
            if (isArray)
            {
                if (elements != null)
                {
                    while (elements.size() < size)
                        elements.add(NullValue.INSTANCE);
                    elements.add(value);
                }
                size++;
                return false;
            }
            JsonValue stored = isKept ? value : NullValue.INSTANCE;
            if (members.put(name, stored) == null)
                return false;
            // move duplicate to the end so the last member keeps its own position
            members.remove(name);
            members.put(name, stored);
            return true;
        }

        /**
         * @return the escaped path of the element or member being read
         */
        private String pathOfCurrent()
        {
            List<String> segments = new ArrayList<>();
            for (OpenContainer container = this; container != null; container = container.parent)
                segments.add(container.isArray ? Integer.toString(container.size) : container.name);
            Collections.reverse(segments);
            return EscapedPaths.join(segments);
        }
    }

    /**
     * Decodes UTF-8 as it is read, into the buffer of the parser, and throws a {@link CharacterCodingException} where
     * the bytes are not well-formed.
     */
    private static final class Utf8Reader extends Reader
    {
        private final ByteBuffer bytes;
        private final CharsetDecoder decoder = UTF8_DECODER.get().reset();
        private boolean isDecoded;
        /** The second char of a character that did not fit a read of one char, or -1. */
        private int pending = -1;

        Utf8Reader(ByteBuffer bytes)
        {
            this.bytes = bytes;
        }

        @Override
        public int read(char[] chars, int offset, int length) throws IOException
        {
            if (length == 0)
                return 0;
            if (pending >= 0)
            {
                chars[offset] = (char) pending;
                pending = -1;
                return 1;
            }
            if (isDecoded)
                return -1;

            int count = decode(CharBuffer.wrap(chars, offset, length));
            if (count > 0 || isDecoded)
                return count > 0 ? count : -1;
            // the next character has two chars
            CharBuffer pair = CharBuffer.allocate(2);
            decode(pair);
            chars[offset] = pair.get(0);
            pending = pair.get(1);
            return 1;
        }

        /**
         * @return the chars written
         */
        private int decode(CharBuffer decoded) throws CharacterCodingException
        {
            int start = decoded.position();
            CoderResult result = decoder.decode(bytes, decoded, true);
            if (result.isError())
                result.throwException();
            // otherwise the buffer is full, or the text is decoded to its end
            isDecoded = result.isUnderflow();
            return decoded.position() - start;
        }

        @Override
        public void close()
        {
        }
    }
}
