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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DataApiParserTest
{
    private String translate(String body)
    {
        ByteBuffer expression = SearchParser.translate(ByteBufferUtil.bytes(body.replace('\'', '"')), null,
                                                       () -> ColumnMetadata.regularColumn("ks", "t", "v", VectorType.getInstance(FloatType.instance, 2)),
                                                       2, false, List.of(), 0, null, false);
        return UTF8Type.instance.compose(expression);
    }

    private void check(String body, String expected)
    {
        assertThat(JsonUtils.decodeJson(translate(body))).as(body).isEqualTo(JsonUtils.decodeJson(expected.replace('\'', '"')));
    }

    private void filter(String input, String expected)
    {
        check("{'filter':{" + input + "}}", "{'filter':{" + expected + "}}");
    }

    private void reject(String body, String message)
    {
        assertThatThrownBy(() -> translate(body)).as(body).isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    @Test
    public void testValues()
    {
        check("{}", "{}");
        check("{'filter':{}}", "{}");
        filter("'a&.b.c&&d':1", "'a&.b.c&&d':{'$eq':1}");
        filter("'title.keyword':'x'", "'title.keyword':{'$eq':'x'}");
        filter("'n':null", "'n':{'$null':true}");
        filter("'n':{'$ne':null}", "'n':{'$null':false}");
        filter("'a':[1,2]", "'a':{'$eq':[1,2]}");
        filter("'a':{'x':1}", "'a':{'$eq':{'x':1}}");
        filter("'n':{'$date':42}", "'n':{'$eq':{'$date':42}}");
        filter("'a':{'$all':[{'x':1}]}", "'a':{'$all':[{'x':1}]}");
        filter("'n':{'$gt':1,'$lte':3}", "'$and':[{'n':{'$gt':1}},{'n':{'$lte':3}}]");
        filter("'$or':[{'x':{'$in':[null]}},{'y':{'$nin':[1]}}]", "'$or':[{'x':{'$in':[null]}},{'y':{'$nin':[1]}}]");
        filter("'$and':[{'a':{'$exists':true}},{'b':{'$size':2}}]", "'$and':[{'a':{'$exists':true}},{'b':{'$size':2}}]");
    }

    @Test
    public void testNot()
    {
        filter("'$not':{'n':{'$gt':1,'$lte':3}}", "'$or':[{'n':{'$lte':1}},{'n':{'$gt':3}}]");
        filter("'$not':{'$or':[{'n':{'$lt':1}},{'n':{'$gte':3}}]}", "'$and':[{'n':{'$gte':1}},{'n':{'$lt':3}}]");
        filter("'$not':{'$not':{'n':{'$lt':1}}}", "'n':{'$lt':1}");
        filter("'$not':{'a':{'$in':[null]},'b':null}", "'$or':[{'a':{'$nin':[null]}},{'b':{'$null':false}}]");
        filter("'$not':{'a':{'$size':3}}", "'$not':{'a':{'$size':3}}");
        filter("'$not':{'a':{'$ne':2}}", "'a':{'$eq':2}");
    }

    @Test
    public void testSort()
    {
        check("{'sort':{'x':1,'a&.b':-1}}", "{'sort':{'x':1,'a&.b':-1}}");
        check("{'sort':{'$vector':[1,2]}}", "{'sort':{'$vector':[1.0,2.0]}}");
        check("{'sort':{'$vector':[0." + "1".repeat(200) + ",2]}}", "{'sort':{'$vector':[0.11111111,2.0]}}");
        reject("{'sort':{'$vector':[1,'a']}}", "Expected a number at sort.$vector[1]");
        check("{'sort':{'$vector':{'$binary':'P4AAAEAAAAA='}}}", "{'sort':{'$vector':{'$binary':'P4AAAEAAAAA='}}}");
        reject("{'filter':{},'sort':{'x':'asc'}}", "sort.x");
        reject("{'sort':{'x':0}}", "sort.x");
        reject("{'sort':{'$vector':[1,2],'x':1}}", "sort.$vector");
        reject("{'sort':{'$vector':[1]}}", "2 numbers");
        reject("{'sort':{'$vector':[1,1e80]}}", "sort.$vector[1]");
        reject("{'sort':{'$vector':{'$binary':'AAAAAA=='}}}", "2 floats");
        reject("{'sort':{'$key.id':1}}", "sort.$key.id");
        reject("{'sort':{'_id':1}}", "sort._id");
    }

    @Test
    public void testRefusals()
    {
        reject("{'filter':{},'query':{}}", "at filter");
        reject("{'filter':{},'limit':2}", "LIMIT");
        reject("{'skip':2}", "OFFSET");
        reject("{'projection':{}}", "Select the columns");
        reject("{'includeSimilarity':true}", "score()");
        reject("{'options':{}}", "at options");
        reject("{'filter':{'a&b':1}}", "filter.a&b");
        reject("{'filter':{'a..b':1}}", "filter.a..b");
        reject("{'filter':{'a.$b':1}}", "filter.a.$b");
        filter("'cost$':1", "'cost$':{'$eq':1}");
        reject("{'filter':{'a':{'$not':{'$gt':1}}}}", "$not goes around a condition");
        reject("{'filter':{'a':1,'a':2}}", "Duplicate member");
        reject("{'filter':{'a':{'$eq':[{'n':18014398509481985.1}]}}}", "filter.a.$eq.0.n");
        reject("{'filter':{'a':{'$eq':{'$gt':1}}}}", "filter.a.$eq.$gt");
        reject("{'filter':{'a':{'$exists':1}}}", "filter.a.$exists");
        reject("{'filter':{'a':{'$size':{'$gt':1}}}}", "filter.a.$size");
        reject("{'filter':{'a':{'$size':-1}}}", "filter.a.$size");
        reject("{'filter':{'$or':[{'a':1},{}]}}", "filter.$or[1]");
        for (String operator : List.of("$lexical", "$vectorize", "$search", "$hybrid"))
            reject("{'sort':{'" + operator + "':'text'}}", "sort." + operator);
        for (String operator : List.of("$match", "$phrase", "$like", "$null", "$hasValue", "$elemMatch", "$geoWithin", "$regexp", "$fuzzy", "$not"))
            reject("{'filter':{'x':{'" + operator + "':1}}}", "filter.x." + operator);
    }

    @Test
    public void testLimits()
    {
        String deep = "[".repeat(990) + "1" + "]".repeat(990);
        assertThat(translate("{'filter':{'a':" + deep + "}}")).contains(deep);
        String list = String.join(",", Collections.nCopies(1001, "1"));
        reject("{'filter':{'a':{'$in':[" + list + "]}}}", "1000 values");
        String clauses = String.join(",", Collections.nCopies(65, "{'n':1}"));
        reject("{'filter':{'$and':[" + clauses + "]}}", "64 clauses");
        reject("{'filter':" + "{'$not':".repeat(17) + "{'a':1}" + "}".repeat(18), "16 nested");
    }
}
