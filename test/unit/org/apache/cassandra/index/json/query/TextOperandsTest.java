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

package org.apache.cassandra.index.json.query;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextScorer;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TextOperandsTest
{
    private static final TextPaths PATHS = new TextPaths(List.of(new TextPaths.Definition("title", "standard", null),
                                                                 new TextPaths.Definition("a.b", "standard", null),
                                                                 new TextPaths.Definition("a&.b", "standard", null),
                                                                 new TextPaths.Definition("body", "english", null)));

    private static QueryExpression parse(String expression) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(ByteBufferUtil.bytes(expression), 1000, PATHS);
    }

    private static void assertInvalid(String expression, String message)
    {
        assertThatThrownBy(() -> parse(expression)).as(expression).isInstanceOf(InvalidExpressionException.class).hasMessageContaining(message);
    }

    private static List<String> words(TextQuery query)
    {
        return query.words().stream()
                    .map(word -> word.terms().stream().map(term -> new String(term, StandardCharsets.UTF_8)).collect(Collectors.joining("|")))
                    .collect(Collectors.toList());
    }

    private static TextQuery match(String condition) throws InvalidExpressionException
    {
        Filter filter = parse("{\"filter\": " + condition + '}').filter();
        assertThat(filter.kind()).isEqualTo(Filter.Kind.TEXT);
        return ((Filter.TextMatch) filter).query();
    }

    private static TextQuery search(String sort) throws InvalidExpressionException
    {
        SortOrder order = parse("{\"sort\": " + sort + '}').sort();
        assertThat(order.isDescending()).isFalse();
        return order.search();
    }

    @Test
    public void testMatch() throws Exception
    {
        TextQuery query = match("{\" a.b,title \": {\"$match\": \"Red SHOES red\"}}");
        assertThat(words(query)).containsExactly("red", "shoes", "red");
        assertThat(query.isAll()).isTrue();
        assertThat(query.pathCount()).isEqualTo(2);
        assertThat(query.path(0)).isEqualTo(1);
        assertThat(query.path(1)).isEqualTo(0);

        query = match("{\"a&.b\": {\"$match\": {\"query\": \"red\", \"matchCriteria\": \"any\", \"prefix\": false}}}");
        assertThat(query.isAll()).isFalse();
        assertThat(query.path(0)).isEqualTo(2);
        assertThat(query.words().get(0).pattern()).isNull();

        query = match("{\"title\": {\"$match\": {\"query\": \"runing sho\", \"fuzzy\": {}, \"prefix\": true}}}");
        assertThat(query.words().get(0).pattern().matches("running")).isTrue();
        assertThat(query.words().get(0).pattern().matches("sunning")).isFalse();
        assertThat(query.words().get(1).pattern().matches("shoes")).isTrue();
        assertThat(match("{\"$not\": {\"$not\": {\"title\": {\"$match\": \"red\"}}}}").isAll()).isTrue();
    }

    @Test
    public void testPatternOfAWord() throws Exception
    {
        TextQuery query = match("{\"title, a.b\": {\"$match\": {\"like\": \"%DATA_!%\", \"escape\": \"!\"}}}");
        assertThat(query.pathCount()).isEqualTo(2);
        assertThat(query.words()).hasSize(1);
        assertThat(query.words().get(0).pattern().matches("metadata1%")).isTrue();
        assertThat(query.words().get(0).pattern().matches("data12")).isFalse();

        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"like\": \"\"}}}}", "The pattern is empty");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"like\": 1}}}}", "Not a string");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"like\": \"a\", \"escape\": \"\"}}}}", "one character");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"like\": \"%\", \"escape\": \"ab\"}}}}", "one character");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"like\": \"a\", \"query\": \"a\"}}}}", "Not beside like");
        assertInvalid("{\"filter\": {\"other\": {\"$match\": {\"like\": \"a\"}}}}", "'other'");
        assertInvalid("{\"sort\": {\"$search\": {\"like\": \"a%\", \"path\": \"title\"}}}", "Not an object with a query");
    }

    @Test
    public void testWordAsWritten() throws Exception
    {
        TextQuery query = match("{\"title, a.b\": {\"$match\": {\"word\": \"Red Shoes!\"}}}");
        assertThat(words(query)).containsExactly("Red Shoes!");
        assertThat(query.words().get(0).pattern()).isNull();
        query = match("{\"title\": {\"$match\": {\"word\": [\"Red\", \"a b\"]}}}");
        assertThat(words(query)).containsExactly("Red", "a b");
        assertThat(query.isAll()).isFalse();
        // a digit makes no difference, as nobody has typed the word into a search box
        query = match("{\"title\": {\"$match\": {\"word\": \"MX12\", \"fuzzy\": {\"maxEdits\": 1, \"prefixLength\": 0}}}}");
        assertThat(query.words().get(0).pattern().matches("MX13")).isTrue();
        assertThat(query.words().get(0).pattern().matches("mx12")).isFalse();
        query = search("{\"$search\": {\"word\": \"Red\", \"path\": {\"title\": 2, \"a.b\": 1}}}");
        assertThat(words(query)).containsExactly("Red");
        assertThat(query.weight(0)).isEqualTo(2);

        query = match("{\"title\": {\"$match\": {\"like\": \"%Ata\", \"asWritten\": true}}}");
        assertThat(query.words().get(0).pattern().matches("dAta")).isTrue();
        assertThat(query.words().get(0).pattern().matches("data")).isFalse();

        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"word\": \"\"}}}}", "1 to 1024 bytes");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"word\": 1}}}}", "Not a string");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"word\": \"a\", \"query\": \"a\"}}}}", "Unknown key");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"word\": \"" + "a".repeat(65) + "\", \"fuzzy\": {}}}}}", "1 to 64 characters");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"like\": \"a\", \"asWritten\": 1}}}}", "Not a boolean");
        assertInvalid("{\"sort\": {\"$search\": {\"word\": \"a\", \"path\": \"title\", \"fuzzy\": {}}}}", "Unknown key");
        assertInvalid("{\"sort\": {\"$search\": {\"word\": \"a\"}}}", "No path");
        assertInvalid("{\"sort\": {\"$search\": {\"word\": [\"a\"], \"path\": \"title\"}}}", "Not a string");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"word\": [1]}}}}", "Not a string");
    }

    @Test
    public void testNearAWord() throws Exception
    {
        TextQuery query = match("{\"title, a.b\": {\"$match\": {\"near\": \"(Shoes)\", \"maxEdits\": 1}}}");
        assertThat(query.words()).hasSize(1);
        assertThat(query.words().get(0).pattern().matches("shoe")).isTrue();
        assertThat(query.words().get(0).pattern().matches("sho")).isFalse();
        assertThat(match("{\"title\": {\"$match\": {\"near\": \"ab\"}}}").words().get(0).pattern().matches("cd")).isTrue();
        for (String text : List.of("", "red shoes", "!"))
            assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"near\": \"" + text + "\"}}}}", "doesn't make one word");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"near\": \"a\", \"maxEdits\": 3}}}}", "from 0 to 2");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"near\": \"a\", \"prefixLength\": 1}}}}", "Not beside near");
    }

    @Test
    public void testRegularExpressionOfAWord() throws Exception
    {
        TextQuery query = match("{\"title, a.b\": {\"$match\": {\"regex\": \"err(or)?\\\\d{3}\"}}}");
        assertThat(query.pathCount()).isEqualTo(2);
        assertThat(query.words()).hasSize(1);
        assertThat(query.words().get(0).pattern().matches("error404")).isTrue();
        assertThat(query.words().get(0).pattern().matches("error4041")).isFalse();
        assertThat(query.isAnyWord()).isFalse();
        for (String all : List.of(".*", ".+", "(.*a.*)?|[^a]*", ".*.*"))
            assertThat(match("{\"title\": {\"$match\": {\"regex\": \"" + all + "\"}}}").isAnyWord()).as(all).isTrue();
        for (String some : List.of("", "..+", ".", "[^a]*", "(.*a)?", "[\\u0000-\\uFFFF]+"))
            assertThat(match("{\"title\": {\"$match\": {\"regex\": \"" + some + "\"}}}").isAnyWord()).as(some).isFalse();

        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"regex\": 1}}}}", "Not a string");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"regex\": \"(a\"}}}}", "");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"regex\": \"(?i)a\"}}}}", "(?");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"regex\": \"(a|b)*a(a|b){20}\"}}}}", "too complex");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"regex\": \"a\", \"query\": \"a\"}}}}", "Not beside regex");
        assertInvalid("{\"sort\": {\"$search\": {\"regex\": \"a\", \"path\": \"title\"}}}", "Not an object with a query");
    }

    @Test
    public void testInvalidMatch()
    {
        for (String operand : List.of("null", "1", "true", "[]", "{}", "[\"red\"]", "{\"matchCriteria\": \"any\"}", "{\"$date\": 1}"))
            assertInvalid("{\"filter\": {\"title\": {\"$match\": " + operand + "}}}", "Neither a string nor an object with a query");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": 1}}}}", "Not a string");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"a\", \"matchCriteria\": \"ALL\"}}}}", "Neither \"any\" nor \"all\"");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"a\", \"path\": \"title\"}}}}", "Unknown key");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"a\", \"prefix\": 1}}}}", "Not a boolean");
        for (String minimum : List.of("1.5", "true", "null", "\"2\"", "\"-101%\"", "\"101%\"", "\"2<75%\"", "[2]"))
        {
            String error = "Neither an integer nor a share of the words from \"-100%\" to \"100%\"";
            assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"a\", \"minimumShouldMatch\": " + minimum + "}}}}", error);
            assertInvalid("{\"sort\": {\"$search\": {\"query\": \"a\", \"path\": \"title\", \"minimumShouldMatch\": " + minimum + "}}}", error);
        }
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"a\", \"minimumShouldMatch\": 1, \"matchCriteria\": \"any\"}}}}", "Not beside matchCriteria");
        for (String fuzzy : List.of("true", "{\"maxEdits\": 0}", "{\"maxEdits\": 3}", "{\"maxEdits\": 1.5}", "{\"maxEdits\": \"1\"}", "{\"prefixLength\": 21}",
                                    "{\"prefixLength\": -1}", "{\"maxExpansions\": 10}", "{\"edits\": 1}"))
            assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"a\", \"fuzzy\": " + fuzzy + "}}}}", "");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": \"a\", \"$exists\": true}}}", "$match must be the only operator");
        assertInvalid("{\"filter\": {\"title, title\": {\"$match\": \"a\"}}}", "Repeated path");
        assertInvalid("{\"filter\": {\"title,\": {\"$match\": \"a\"}}}", "Empty path");
        assertInvalid("{\"filter\": {\"a&\": {\"$match\": \"a\"}}}", "ampersand");
        for (String path : List.of("a", "a.b.c", "_id", "$lexical"))
            assertInvalid("{\"filter\": {\"" + path + "\": {\"$match\": \"a\"}}}", '\'' + path + '\'');
    }

    @Test
    public void testPhrase() throws Exception
    {
        for (String operand : List.of("\"Red shoes\"", "{\"query\": \"Red shoes\"}", "{\"query\": \"Red shoes\", \"slop\": 2}"))
        {
            String condition = "{\"title, body\": {\"$phrase\": " + operand + "}}";
            Filter filter = parse("{\"filter\": " + condition + '}').filter();
            assertThat(filter.kind()).isEqualTo(Filter.Kind.OR);
            List<Filter> members = ((Filter.Group) filter).members();
            assertThat(members).hasSize(2);
            assertThat(words(((Filter.PhraseMatch) members.get(0)).phrase().words())).containsExactly("red", "shoes");
            assertThat(words(((Filter.PhraseMatch) members.get(1)).phrase().words())).containsExactly("red", "shoe");

            for (String negated : List.of("{\"$not\": " + condition + '}', "{\"$nor\": [" + condition + "]}"))
            {
                Filter other = parse("{\"filter\": " + negated + '}').filter();
                assertThat(other.kind()).isEqualTo(Filter.Kind.AND);
                assertThat(((Filter.Group) other).members()).hasSize(2).allMatch(member -> ((Filter.PhraseMatch) member).isNegated());
            }
        }
    }

    @Test
    public void testPhraseWithAtMostOneWord() throws Exception
    {
        String empty = "{\"body\": {\"$phrase\": \"the and\"}}";
        assertThat(parse("{\"filter\": " + empty + '}').filter().kind()).isEqualTo(Filter.Kind.NOTHING);
        assertThat(parse("{\"filter\": {\"$not\": " + empty + "}}").filter().kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);

        TextQuery phrase = match("{\"body\": {\"$phrase\": \"the shoes\"}}");
        TextQuery query = match("{\"body\": {\"$match\": \"the shoes\"}}");
        assertThat(words(phrase)).isEqualTo(words(query));
        assertThat(phrase.path(0)).isEqualTo(query.path(0));
        assertThat(phrase.isAll()).isEqualTo(query.isAll());
    }

    @Test
    public void testInvalidPhrase()
    {
        for (String operand : List.of("null", "true", "1", "[]", "{}", "{\"slop\": 1}"))
            assertInvalid("{\"filter\": {\"title\": {\"$phrase\": " + operand + "}}}", "Neither a string nor an object with a query");
        assertInvalid("{\"filter\": {\"title\": {\"$phrase\": {\"query\": 1}}}}", "Not a string");
        for (String key : List.of("prefix", "fuzzy", "matchCriteria", "path"))
            assertInvalid("{\"filter\": {\"title\": {\"$phrase\": {\"query\": \"red shoes\", \"" + key + "\": true}}}}", "Unknown key");
        for (String slop : List.of("null", "true", "1.5", "\"2\"", "-1"))
            assertInvalid("{\"filter\": {\"title\": {\"$phrase\": {\"query\": \"red shoes\", \"slop\": " + slop + "}}}}", "Not an integer of 0 or more");
        assertInvalid("{\"filter\": {\"title\": {\"$phrase\": {\"query\": \"red shoes\", \"slop\": 101}}}}", "0 to 100");
        assertInvalid("{\"filter\": {\"title, title\": {\"$phrase\": \"red shoes\"}}}", "Repeated path");
        assertInvalid("{\"filter\": {\"title,\": {\"$phrase\": \"red shoes\"}}}", "Empty path");
        assertInvalid("{\"filter\": {\"title, other\": {\"$phrase\": \"red shoes\"}}}", "No index analyzes the path 'other'");
    }

    @Test
    public void testSearch() throws Exception
    {
        TextQuery query = search("{\"a.b\": \"red shoes\"}");
        assertThat(words(query)).containsExactly("red", "shoes");
        assertThat(query.isAll()).isFalse();
        assertThat(query.path(0)).isEqualTo(1);
        assertThat(query.weight(0)).isEqualTo(1);

        assertThat(search("{\"$search\": {\"query\": \"red\", \"path\": \"title\"}}").pathCount()).isEqualTo(1);
        assertThat(search("{\"$search\": {\"query\": \"red\", \"path\": [\"title\", \"a.b\"]}}").pathCount()).isEqualTo(2);
        query = search("{\"$search\": {\"query\": \"red\", \"path\": {\"title\": 3, \"a&.b\": 0.5}, \"matchCriteria\": \"all\", \"fuzzy\": {}, \"maxExpansions\": 7}}");
        assertThat(query.isAll()).isTrue();
        assertThat(query.weight(0)).isEqualTo(3);
        assertThat(query.weight(1)).isEqualTo(0.5f);
        assertThat(query.path(1)).isEqualTo(2);
        assertThat(query.maxExpansions(query.words().get(0))).isEqualTo(7);
        assertThat(query.isCrossFields()).isFalse();
        assertThat(search("{\"$search\": {\"query\": \"red\", \"path\": \"title\", \"type\": \"cross_fields\"}}").isCrossFields()).isTrue();
        assertThat(search("{\"$search\": {\"query\": \"red\", \"path\": \"title\", \"type\": \"best_fields_per_word\"}}").isCrossFields()).isFalse();
        assertThat(query.shareOfOtherPaths()).isEqualTo(0);
        String ofTwo = "{\"$search\": {\"query\": \"red\", \"path\": [\"title\", \"a.b\"], ";
        assertThat(search(ofTwo + "\"tie_breaker\": 0.3}}").shareOfOtherPaths()).isEqualTo(0.3f);
        assertThat(search(ofTwo + "\"tie_breaker\": 1, \"type\": \"cross_fields\", \"matchCriteria\": \"all\"}}").shareOfOtherPaths()).isEqualTo(1);
        assertThat(query.isOfOnePath()).isFalse();
        assertThat(search(ofTwo.replace("red", "red shoes") + "\"type\": \"best_fields\"}}").isOfOnePath()).isTrue();
        assertThat(search(ofTwo + "\"type\": \"most_fields\"}}").shareOfOtherPaths()).isEqualTo(1);
        assertThat(search(ofTwo + "\"type\": \"most_fields\", \"tie_breaker\": 0.3}}").shareOfOtherPaths()).isEqualTo(0.3f);
        assertThat(search(ofTwo + "\"type\": \"best_fields\", \"tie_breaker\": 0.3}}").shareOfOtherPaths()).isEqualTo(0.3f);
    }

    @Test
    public void testMinimumOfWords() throws Exception
    {
        String[] minimums = { "0", "1", "2", "3", "4", "-1", "-2", "-5", "\"0%\"", "\"49%\"", "\"50%\"", "\"75%\"", "\"99%\"", "\"100%\"", "\"-25%\"", "\"-50%\"", "\"-100%\"" };
        int[] expected = { 1, 1, 2, 3, 0, 3, 2, 1, 1, 1, 2, 3, 3, 0, 3, 2, 1 };
        for (int i = 0; i < minimums.length; i++)
        {
            TextQuery query = search("{\"$search\": {\"query\": \"red blue red green\", \"path\": \"title\", \"minimumShouldMatch\": " + minimums[i] + "}}");
            assertThat(query.isAll()).as(minimums[i]).isEqualTo(expected[i] == 0);
            assertThat(query.minWords()).as(minimums[i]).isEqualTo(Math.max(1, expected[i]));
        }
        // a positive number above the query word count finds nothing
        TextQuery impossible = search("{\"$search\": {\"query\": \"red blue red green\", \"path\": \"title\", \"minimumShouldMatch\": 9999999999}}");
        assertThat(impossible.matches(Texts.document(PATHS, "{\"title\": \"red blue green\"}"))).isFalse();

        List<TextDocument> docs = List.of(Texts.document(PATHS, "{\"title\": \"red blue\", \"a\": {\"b\": \"red blue\"}}"),
                                          Texts.document(PATHS, "{\"title\": \"red\", \"a\": {\"b\": \"blue\"}}"),
                                          Texts.document(PATHS, "{\"title\": \"red blue\"}"));
        String ofMost = "{\"$search\": {\"query\": \"red blue\", \"path\": [\"title\", \"a.b\"], \"type\": \"most_fields\", \"minimumShouldMatch\": ";
        TextScorer anyOfMost = scorer(search(ofMost + "1}}"), docs);
        assertThat(anyOfMost.score(docs.get(1))).isNotNaN();
        assertThat(anyOfMost.score(docs.get(0))).isGreaterThan(anyOfMost.score(docs.get(2)));
        for (String sort : List.of(ofMost + "2}}", ofMost + "\"100%\"}}",
                                   "{\"$search\": {\"query\": \"red blue\", \"path\": [\"title\", \"a.b\"], \"matchCriteria\": \"all\", \"type\": \"most_fields\"}}"))
        {
            TextScorer scorer = scorer(search(sort), docs);
            assertThat(scorer.score(docs.get(1))).as(sort).isNaN();
            assertThat(scorer.score(docs.get(0))).as(sort).isGreaterThan(scorer.score(docs.get(2)));
        }
    }

    private static TextScorer scorer(TextQuery query, List<TextDocument> docs) throws Exception
    {
        return new TextScorer(RankedText.of(query, TextStatistics.of(query, List.of(new Texts.CountedWords(docs)), steps -> {}), false));
    }

    @Test
    public void testInvalidSearch() throws Exception
    {
        for (String operand : List.of("\"red\"", "1", "{}", "{\"path\": \"title\"}"))
            assertInvalid("{\"sort\": {\"$search\": " + operand + "}}", "Not an object with a query and a path");
        assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\"}}}", "No path");
        for (String path : List.of("1", "[]", "{}", "[1]", "{\"title\": \"1\"}", "{\"title\": 0}", "{\"title\": 101}", "[\"title\", \"title\"]", "\"other\"", "\"\""))
            assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": " + path + "}}}", "");
        assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\", \"boost\": 1}}}", "does not support a boost");
        for (String type : new String[]{ "\"other\"", "true", "null" })
            assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\", \"type\": " + type + "}}}", "None of \"best_fields_per_word\", \"cross_fields\", \"best_fields\", \"most_fields\"");
        for (String share : new String[]{ "-0.1", "1.1", "\"0.1\"", "true", "null" })
            assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\", \"tie_breaker\": " + share + "}}}", "Not ");
        assertInvalid("{\"filter\": {\"title\": {\"$match\": {\"query\": \"red\", \"type\": \"cross_fields\"}}}}", "best_fields");
        assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\"}, \"price\": 1}}", "text score cannot have other fields");
        assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\", \"fuzzy\": {}, \"maxExpansions\": 201}}}", "from 1 to 200");
        TextQuery query = search("{\"$search\": {\"query\": \"green red\", \"path\": \"title\", \"fuzzy\": {}, \"prefix\": true, \"maxExpansions\": 1000}}");
        assertThat(query.maxExpansions(query.words().get(0))).isEqualTo(200);
        assertThat(query.maxExpansions(query.words().get(1))).isEqualTo(1000);
        assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\", \"maxExpansions\": 7}}}", "Only for fuzzy and prefix");
        assertInvalid("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 1001}}}", "");
        assertInvalid("{\"sort\": {\"other\": \"red\"}}", "'other'");
        assertInvalid("{\"sort\": {\"title\": \"" + "a ".repeat(513) + "\"}}", "512");
    }
}
