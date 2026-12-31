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

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Strings;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

public class EscapedPathsTest
{
    @Test
    public void testEscape()
    {
        assertThat(EscapedPaths.escape("plain")).isEqualTo("plain");
        assertThat(EscapedPaths.escape("")).isEmpty();
        assertThat(EscapedPaths.escape("a.b")).isEqualTo("a&.b");
        assertThat(EscapedPaths.escape("a&b")).isEqualTo("a&&b");
        assertThat(EscapedPaths.escape("&.")).isEqualTo("&&&.");
    }

    @Test
    public void testSplitIsTheInverseOfJoin()
    {
        assertSegments("a", "a");
        assertSegments("a.0.b", "a", "0", "b");
        assertSegments("a&.b.c&&", "a.b", "c&");
        assertSegments("&&.&.", "&", ".");
    }

    @Test
    public void testPositionsAndNamesOfDigits()
    {
        assertSegments("a.&2.b.&*.&=2", "a", EscapedPaths.position(2), "b", EscapedPaths.ANY, EscapedPaths.member("2"));
        assertThat(EscapedPaths.member("two")).isEqualTo("two");
        assertThat(EscapedPaths.member("02")).isEqualTo("02");

        assertStep(EscapedPaths.position(2), null, 2, false);
        assertStep(EscapedPaths.ANY, null, -1, false);
        assertStep(EscapedPaths.member("2"), "2", -1, false);
        assertStep("2", "2", 2, true);
        assertStep("a", "a", -1, false);

        // these are names with an ampersand, which a path has with two
        assertSegments("a.&&2.&&*.&&=2", "a", "&2", "&*", "&=2");
        for (String path : List.of("a.&02", "a.&=x", "a.&**", "a.&-1", "a.&2x", "a.x&2", "a.&9999999999"))
            assertThatIllegalArgumentException().as(path).isThrownBy(() -> EscapedPaths.split(path));

        assertThat(EscapedPaths.withoutPositions("a.&2.b.&*.&=2.3")).isEqualTo("a.b.2.3");
        assertThat(EscapedPaths.withAnyPositions("a.&2.b.&*.&=2.3")).isEqualTo("a.&*.b.&*.&=2.3");
        assertThat(EscapedPaths.quote("a.&2.b.&*.&=2")).isEqualTo("'a[2].b[*]['2']'");
    }

    private static void assertStep(String segment, String memberName, int position, boolean isEither)
    {
        assertThat(EscapedPaths.memberName(segment)).as(segment).isEqualTo(memberName);
        assertThat(EscapedPaths.arrayPosition(segment)).as(segment).isEqualTo(position);
        assertThat(EscapedPaths.isEither(segment)).as(segment).isEqualTo(isEither);
    }

    @Test
    public void testEmptySegments()
    {
        assertSegments("a.", "a", "");
        assertSegments(".a", "", "a");
        assertSegments("a..b", "a", "", "b");
        assertSegments(".", "", "");
    }

    @Test
    public void testEmptyPathIsTheRoot()
    {
        assertThat(EscapedPaths.split("")).isEmpty();
        assertThat(EscapedPaths.join(List.of())).isEmpty();
        // the member of the root with an empty name has the same path
        assertThat(EscapedPaths.join(List.of(""))).isEmpty();
    }

    @Test
    public void testInvalidEscape()
    {
        for (String path : List.of("&", "a&", "a&b", "a&&&", "a& .b"))
            assertThatIllegalArgumentException().as(path).isThrownBy(() -> EscapedPaths.split(path));
    }

    @Test
    public void testArrayPosition()
    {
        assertThat(EscapedPaths.arrayPosition("0")).isEqualTo(0);
        assertThat(EscapedPaths.arrayPosition("10")).isEqualTo(10);
        assertThat(EscapedPaths.arrayPosition("2147483646")).isEqualTo(Integer.MAX_VALUE - 1);
        assertThat(EscapedPaths.arrayPosition("2147483647")).isEqualTo(Integer.MAX_VALUE);
        for (String segment : List.of("2147483648", "9999999999", "10000000000", "00", "01", "", "-1", "+1", "1a", " 1",
                                      "\u0661"))
            assertThat(EscapedPaths.arrayPosition(segment)).as(segment).isEqualTo(-1);
    }

    @Test
    public void testAllDigits()
    {
        for (String segment : List.of("0", "00", "01", "99999999999999999999"))
            assertThat(EscapedPaths.isAllDigits(segment)).as(segment).isTrue();
        for (String segment : List.of("", "a", "1a", "-1", "1.0", "\u0661"))
            assertThat(EscapedPaths.isAllDigits(segment)).as(segment).isFalse();
    }

    @Test
    public void testValuePath()
    {
        ValuePath array = ValuePath.ROOT.member("a.b");
        ValuePath path = array.element(3).member("c");
        assertThat(path.escaped()).isEqualTo("a&.b.3.c");
        assertThat(path.segment()).isEqualTo("c");
        assertThat(path.isElement()).isFalse();
        assertThat(path.parent().isElement()).isTrue();
        assertThat(path.parent().segment()).isEqualTo("3");
        assertThat(path.parent().parent()).isSameAs(array);
    }

    @Test
    public void testEmptyValuePath()
    {
        ValuePath empty = ValuePath.ROOT.member("");
        assertThat(ValuePath.ROOT.isEmpty()).isTrue();
        assertThat(empty.isEmpty()).isTrue();
        assertThat(empty.isRoot()).isFalse();
        assertThat(empty.member("x").escaped()).isEqualTo(".x");
        assertThat(empty.element(0).escaped()).isEqualTo(".0");
        assertThat(empty.member("").escaped()).isEqualTo(".");
        assertThat(empty.member("").isEmpty()).isFalse();
    }

    @Test
    public void testQuote()
    {
        assertThat(EscapedPaths.quote("a.\u20ac")).isEqualTo("'a.\u20ac'");
        assertThat(EscapedPaths.quote("x\nERROR\u001b[31m\u0085\u2028\u2029\u202e\u2066\u200f"))
        .isEqualTo("'x\\u000aERROR\\u001b[31m\\u0085\\u2028\\u2029\\u202e\\u2066\\u200f'");
    }

    @Test
    public void testQuoteOfALongPath()
    {
        String path = Strings.repeat("p", 200);
        assertThat(EscapedPaths.quote(path)).isEqualTo("'" + path + "'");
        assertThat(EscapedPaths.quote(path + 'x')).isEqualTo("'" + path + "...'");
        // a surrogate pair is not divided
        assertThat(EscapedPaths.quote(path.substring(1) + "\ud83d\ude00")).isEqualTo("'" + path.substring(1) + "...'");
        assertThat(EscapedPaths.quote(path.substring(2) + "\ud83d\ude00x"))
        .isEqualTo("'" + path.substring(2) + "\ud83d\ude00...'");
    }

    @Test
    public void testPathOfADeepValueOnASmallStack() throws Exception
    {
        ValuePath path = ValuePath.ROOT.member("a.b");
        for (int i = 0; i < 4_000; i++)
            path = path.element(i % 10);
        ValuePath deepest = path;
        AtomicReference<String> escaped = new AtomicReference<>();
        Thread thread = new Thread(null, () -> escaped.set(deepest.escaped()), "small-stack", 256 << 10);
        thread.start();
        thread.join();
        assertThat(escaped.get()).isEqualTo("a&.b" + Strings.repeat(".0.1.2.3.4.5.6.7.8.9", 400));
        // from the path of the parent, once it is known
        assertThat(deepest.member("").member("c").escaped()).isEqualTo(escaped.get() + "..c");
        assertThat(ValuePath.ROOT.escaped()).isEmpty();
        assertThat(ValuePath.ROOT.member("").member("x").escaped()).isEqualTo(".x");
    }

    private static void assertSegments(String path, String... segments)
    {
        assertThat(EscapedPaths.split(path)).containsExactly(segments);
        assertThat(EscapedPaths.join(List.of(segments))).isEqualTo(path);
    }
}
