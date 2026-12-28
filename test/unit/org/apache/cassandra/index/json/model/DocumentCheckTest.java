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

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The check of a document accepts and rejects the texts that the parser does.
 */
public class DocumentCheckTest
{
    private static final int TEXTS = 200_000;

    private static final String[] TOKENS = { "{", "}", "[", "]", ",", ":", "\"", "\\", "\\u", "\\ud800", "\\udc00",
                                             "\\u00", " ", "\n", "1", "-", "e", ".", "0", "tru", "null", "NaN",
                                             "\u0000", "\ufeff", "/*", "'", "\"a\":", "\ud83d", "\ude00", "\u20ac" };
    private static final byte[][] BYTES = { { (byte) 0xC0, (byte) 0x80 }, { (byte) 0xED, (byte) 0xA0, (byte) 0x80 },
                                            { (byte) 0xFF }, { (byte) 0xE2, (byte) 0x82 }, { (byte) 0x80 },
                                            { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 },
                                            { (byte) 0xEF, (byte) 0xBB, (byte) 0xBF } };

    @Test
    public void testSameResultAsTheParser()
    {
        int accepted = 0;
        for (int seed = 0; seed < TEXTS; seed++)
        {
            Random random = new Random(seed);
            byte[] text = mutate(random, document(random, 4).getBytes(StandardCharsets.UTF_8));
            Throwable parsed = parse(text);
            Throwable checked = check(text);
            String description = "seed " + seed;
            assertThat(checked == null).as(description).isEqualTo(parsed == null);
            accepted += parsed == null ? 1 : 0;
        }
        assertThat(accepted).isGreaterThan(TEXTS / 5).isLessThan(TEXTS * 4 / 5);
    }

    @Test
    public void testNesting()
    {
        for (int levels = DocumentParser.MAX_NESTING - 2; levels <= DocumentParser.MAX_NESTING + 1; levels++)
        {
            for (String[] container : new String[][]{ { "[", "]" }, { "{\"a\":", "}" } })
            {
                // the root is one level
                String text = "{\"a\":" + container[0].repeat(levels - 1) + "1" + container[1].repeat(levels - 1) + '}';
                boolean isValid = levels <= DocumentParser.MAX_NESTING;
                assertThat(parse(utf8(text)) == null).as("%d", levels).isEqualTo(isValid);
                assertThat(check(utf8(text)) == null).as("%d", levels).isEqualTo(isValid);
            }
        }
    }

    /**
     * The text is decoded in parts, which can end between the two chars of a character.
     */
    @Test
    public void testLongTexts()
    {
        for (int shift = 0; shift < 4; shift++)
        {
            String characters = "x".repeat(shift) + "\ud83d\ude00\u20ac\u00e9".repeat(10_000);
            assertThat(check(utf8("{\"" + characters + "\":\"" + characters + "\"}"))).isNull();
            assertThat(check(utf8("{\"a\":\"" + characters + "\ud800\"}"))).isNull();
            assertThat(check(utf8("{\"a\":\"" + characters + "\"}x"))).isNotNull();
            byte[] malformed = utf8("{\"a\":\"" + characters + "\"}");
            malformed[malformed.length - 3] = (byte) 0xFF;
            assertThat(check(malformed)).isNotNull();
        }
    }

    /**
     * A document of 4 MB, and the position of the buffer, which is not moved.
     */
    @Test
    public void testLargeDocument()
    {
        StringBuilder text = new StringBuilder("{");
        for (int i = 0; text.length() < 4_000_000; i++)
            text.append(i == 0 ? "" : ",").append("\"f").append(i).append("\":{\"x\":").append(i)
                .append(",\"y\":\"\u20ac ").append(i).append("\",\"z\":[1,2,3]}");
        ByteBuffer buffer = ByteBuffer.allocateDirect(text.length() * 3 + 2);
        buffer.put((byte) ' ').put(text.append('}').toString().getBytes(StandardCharsets.UTF_8)).flip().position(1);
        ByteBuffer read = buffer.asReadOnlyBuffer();
        assertThat(checkBuffer(read)).isNull();
        assertThat(read.position()).isEqualTo(1);
        assertThat(read.limit()).isEqualTo(buffer.limit());
    }

    private static Throwable parse(byte[] text)
    {
        try
        {
            DocumentParser.parse(ByteBuffer.wrap(text), 100, DocumentParser.UNLIMITED_VALUES);
            return null;
        }
        catch (InvalidJsonException e)
        {
            return e;
        }
    }

    private static Throwable check(byte[] text)
    {
        return checkBuffer(ByteBuffer.wrap(text));
    }

    private static Throwable checkBuffer(ByteBuffer text)
    {
        try
        {
            DocumentParser.check(text);
            return null;
        }
        catch (InvalidJsonException e)
        {
            return e;
        }
    }

    private static byte[] utf8(String text)
    {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String document(Random random, int depth)
    {
        StringBuilder text = new StringBuilder("{");
        for (int i = random.nextInt(4); i > 0; i--)
        {
            text.append(text.length() > 1 ? "," : "").append(string(random)).append(':');
            value(random, depth - 1, text);
        }
        return text.append('}').toString();
    }

    private static void value(Random random, int depth, StringBuilder text)
    {
        switch (depth <= 0 ? random.nextInt(4) : random.nextInt(6))
        {
            case 0:
                text.append(new String[]{ "null", "true", "false" }[random.nextInt(3)]);
                break;
            case 1:
                text.append(new String[]{ "0", "-1.5e3", "1e400", "12345678901234567890", "-0" }[random.nextInt(5)]);
                break;
            case 2:
            case 3:
                text.append(string(random));
                break;
            case 4:
                text.append('[');
                for (int i = random.nextInt(4); i > 0; i--)
                {
                    value(random, depth - 1, text);
                    text.append(i > 1 ? "," : "");
                }
                text.append(']');
                break;
            default:
                text.append(document(random, depth));
        }
    }

    private static String string(Random random)
    {
        String[] parts = { "a", "_id", "$date", "\\\"", "\\\\", "\\n", "\\u0000", "\\ud83d\\ude00", "\\ud800",
                           "\\udc00", "\u20ac", "\ud83d\ude00", "\\/" };
        StringBuilder text = new StringBuilder("\"");
        for (int i = random.nextInt(3); i > 0; i--)
            text.append(parts[random.nextInt(parts.length)]);
        return text.append('"').toString();
    }

    /**
     * @return the text, often with a few tokens or bytes inserted, removed or replaced
     */
    private static byte[] mutate(Random random, byte[] text)
    {
        for (int i = random.nextInt(3) == 0 ? 0 : 1 + random.nextInt(3); i > 0; i--)
        {
            int position = random.nextInt(text.length + 1);
            int removed = random.nextInt(3) == 0 ? Math.min(text.length - position, 1 + random.nextInt(3)) : 0;
            byte[] inserted = random.nextInt(3) == 0 ? BYTES[random.nextInt(BYTES.length)]
                                                     : utf8(TOKENS[random.nextInt(TOKENS.length)]);
            if (random.nextInt(4) == 0)
                inserted = new byte[0];
            ByteArrayOutputStream mutated = new ByteArrayOutputStream();
            mutated.write(text, 0, position);
            mutated.write(inserted, 0, inserted.length);
            mutated.write(text, position + removed, text.length - position - removed);
            text = mutated.toByteArray();
        }
        return text;
    }
}
