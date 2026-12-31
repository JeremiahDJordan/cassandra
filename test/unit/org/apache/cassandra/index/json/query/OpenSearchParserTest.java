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
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class OpenSearchParserTest
{
    private final TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("title", null, null),
                                                          new TextPaths.Definition("body", null, null),
                                                          new TextPaths.Definition("attrs.*", null, null)));

    private String translate(String body)
    {
        ByteBuffer expression = SearchParser.translate(ByteBufferUtil.bytes(body.replace('\'', '"')), paths,
                                                       () -> ColumnMetadata.regularColumn("ks", "t", "v", VectorType.getInstance(FloatType.instance, 2)),
                                                       2, false, List.of(), 0, null, false);
        return UTF8Type.instance.compose(expression);
    }

    private void check(String body, String expected)
    {
        assertThat(JsonUtils.decodeJson(translate(body))).as(body).isEqualTo(JsonUtils.decodeJson(expected.replace('\'', '"')));
    }

    private void clause(String query, String expected)
    {
        check("{'query':{" + query + "}}", "{'filter':{" + expected + "}}");
    }

    private void reject(String body, String message)
    {
        assertThatThrownBy(() -> translate(body)).as(body).isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    @Test
    public void testFilters()
    {
        check("{'query':{'match_all':{}}}", "{}");
        clause("'match_none':{}", "'$or':[]");
        clause("'bool':{'must_not':{'term':{'a':1}},'minimum_should_match':1}", "'$or':[]");
        check("{'query':{'bool':{'minimum_should_match':1}}}", "{}");
        clause("'term':{'a&b.c':1}", "'a&&b.&+.c':{'$eq':1}");
        clause("'terms':{'title.keyword':['A','B']}", "'title':{'$in':['A','B']}");
        clause("'term':{'name.keyword':{'value':false}}", "'name.&+.keyword':{'$eq':false}");
        clause("'range':{'n':{'gte':1,'lt':5}}", "'$or':[{'n':{'$gte':1,'$lt':5}},{'n':{'$elemMatch':{'$gte':1,'$lt':5}}}]");
        clause("'range':{'n':{'gt':null}}", "'n':{'$hasValue':true}");
        clause("'exists':{'field':'a.b'}", "'a.&+.b':{'$hasValue':true}");
        clause("'ids':{'values':['a','b']}", "'_id':{'$in':['a','b']}");
        clause("'bool':{'must':{'term':{'a':1}},'filter':null,'must_not':[{'exists':{'field':'b'}}],'should':{'term':{'c':true}},'minimum_should_match':'1'}",
               "'$and':[{'a':{'$eq':1}},{'$not':{'b':{'$hasValue':true}}},{'c':{'$eq':true}}]");
        clause("'bool':{'should':[{'term':{'x':1}},{'term':{'x':2}}]}", "'$or':[{'x':{'$eq':1}},{'x':{'$eq':2}}]");
    }

    /**
     * A name goes through objects and arrays of objects, and each clause is by itself, but for those in a nested query.
     */
    @Test
    public void testArraysOfObjects()
    {
        clause("'term':{'items.color':'red'}", "'items.&+.color':{'$eq':'red'}");
        clause("'term':{'items.0.color':'red'}", "'items.0.&+.color':{'$eq':'red'}");
        clause("'range':{'items.size':{'gte':1,'lt':5}}", "'items.&+':{'$elemMatch':{'$or':[{'size':{'$gte':1,'$lt':5}},{'size':{'$elemMatch':{'$gte':1,'$lt':5}}}]}}");
        clause("'range':{'items.size':{'gte':1}}", "'$or':[{'items.&+.size':{'$gte':1}},{'items.&+.size':{'$elemMatch':{'$gte':1}}}]");
        clause("'bool':{'filter':{'nested':{'path':'items','query':{'term':{'items.color':'red'}}}}}", "'items.&+':{'$elemMatch':{'color':{'$eq':'red'}}}");
        clause("'bool':{'filter':{'nested':{'path':'a.items','query':{'bool':{'must_not':{'term':{'a.items.b.c':1}}}}}}}", "'a.&+.items.&+':{'$elemMatch':{'$not':{'b.&+.c':{'$eq':1}}}}");
        clause("'bool':{'filter':{'nested':{'path':'a','query':{'nested':{'path':'a.b','query':{'exists':{'field':'a.b.c'}}}}}}}", "'a.&+':{'$elemMatch':{'b.&+':{'$elemMatch':{'c':{'$hasValue':true}}}}}");
        clause("'bool':{'filter':{'nested':{'path':'a','query':{'match_all':{}}}}}", "'a.&+':{'$elemMatch':{'$and':[]}}");
        reject("{'query':{'bool':{'filter':{'nested':{'path':'a','query':{'ids':{'values':['x']}}}}}}}", "Move ids out of the nested query");
        for (String[] refused : new String[][]{ { "'path':'a','query':{'term':{'b':1}}", "begin with its path, as in a.name" }, { "'path':'a','query':{'term':{'ab.c':1}}", "begin with its path" },
                                                { "'path':'a','query':{'nested':{'path':'b','query':{'match_all':{}}}}", "begins with the path of that one" },
                                                { "'path':'a','query':{'match_all':{}},'inner_hits':{}", "inner_hits" }, { "'path':'a'", "Expected a query" } })
            reject("{'query':{'bool':{'filter':{'nested':{" + refused[0] + "}}}}}", refused[1]);
        clause("'nested':{'path':'a','query':{'term':{'a.b':1}}}", "'a.&+':{'$elemMatch':{'b':{'$eq':1}}}");
        reject("{'query':{'nested':{'path':'attrs','query':{'match':{'attrs.b':'red'}}}}}", "A nested query can't rank");
        reject("{'query':{'nested':{'path':'a','score_mode':'sum','query':{'term':{'a.b':1}}}}}", "A nested query can't rank");
        clause("'nested':{'path':'attrs','score_mode':'none','query':{'match':{'attrs.b':'red'}}}", "'attrs.&+':{'$elemMatch':{'attrs.b':{'$match':{'query':'red','matchCriteria':'any'}}}}");
    }

    @Test
    public void testWords()
    {
        check("{'query':{'term':{'attrs.color':'red'}}}", "{'sort':{'$search':{'word':'red','path':'attrs.color'}}}");
        clause("'terms':{'title':['red','blue']}", "'title':{'$match':{'word':['red','blue']}}");
        clause("'prefix':{'code':{'prefix':'ab'}}", "'code':{'$like':'ab%','$escape':'\\\\'}");
        clause("'prefix':{'title':'a*'}", "'title':{'$match':{'like':'a*%','escape':'\\\\','asWritten':true}}");
        clause("'wildcard':{'code':{'wildcard':'ab?_%*'}}", "'code':{'$like':'ab_\\\\_\\\\%%','$escape':'\\\\'}");
        clause("'regexp':{'title':{'value':'a.*'}}", "'title':{'$match':{'regex':'a.*'}}");
        clause("'bool':{'filter':{'fuzzy':{'title':{'term':'rivr','fuzziness':1}}}}",
               "'title':{'$match':{'word':'rivr','fuzzy':{'maxEdits':1,'prefixLength':0,'exactEdits':true}}}");
        clause("'match':{'code':'A B'}", "'code':{'$eq':'A B'}");
        clause("'bool':{'filter':{'match_phrase':{'title':{'query':'a b','slop':2}}}}", "'title':{'$phrase':{'query':'a b','slop':2}}");
        check("{'query':{'match_bool_prefix':{'title':'river wa'}}}", "{'sort':{'$search':{'path':'title','query':'river wa','matchCriteria':'any','prefix':true}}}");
        check("{'query':{'match':{'title':{'query':'a b','fuzziness':'AUTO','operator':'and'}}},'sort':'_score'}",
              "{'sort':{'$search':{'path':'title','query':'a b','matchCriteria':'all','fuzzy':{'maxEdits':2,'prefixLength':0}}}}");
        check("{'query':{'multi_match':{'query':'a b','fields':['title^2','body'],'type':'best_fields_per_word','tie_breaker':0.3}}}",
              "{'sort':{'$search':{'path':{'title':2.0,'body':1.0},'query':'a b','type':'best_fields_per_word','tie_breaker':0.3,'matchCriteria':'any'}}}");
        check("{'query':{'match':{'title':'a b'}},'sort':[{'price':'desc'},{'title.keyword':{'missing':'_first'}}]}",
              "{'filter':{'title':{'$match':{'query':'a b','matchCriteria':'any'}}},'sort':{'price':{'order':'desc','missing':'_last'},'title':{'order':'asc','missing':'_first'}}}");
        clause("'bool':{'filter':{'match':{'title':{'query':'ab2024','fuzziness':1}}}}",
               "'title':{'$match':{'query':'ab2024','matchCriteria':'any','fuzzy':{'maxEdits':1,'prefixLength':0,'exactEdits':true}}}");
        check("{'query':{'match_bool_prefix':{'title':'kestrel p'}}}",
              "{'sort':{'$search':{'path':'title','query':'kestrel p','matchCriteria':'any','prefix':true}}}");
        check("{'query':{'multi_match':{'query':'a b','fields':['title','body'],'type':'most_fields','operator':'and'}}}",
              "{'sort':{'$search':{'path':{'title':1.0,'body':1.0},'query':'a b','type':'most_fields','matchCriteria':'all'}}}");
        clause("'bool':{'filter':{'multi_match':{'query':'a b','fields':['title','body'],'type':'most_fields','operator':'and'}}}",
               "'title,body':{'$match':{'query':'a b','matchCriteria':'all','type':'best_fields'}}");
        check("{'query':{'multi_match':{'query':'a b','fields':['title','body'],'type':'bool_prefix','operator':'and'}}}",
              "{'sort':{'$search':{'path':{'title':1.0,'body':1.0},'query':'a b','type':'most_fields','matchCriteria':'all','prefix':true}}}");
        clause("'bool':{'filter':{'multi_match':{'query':'a b','fields':['title','body'],'type':'bool_prefix','operator':'and'}}}",
               "'title,body':{'$match':{'query':'a b','matchCriteria':'all','prefix':true,'type':'best_fields'}}");
        check("{'query':{'multi_match':{'query':'a b c','fields':['title','body'],'type':'most_fields','minimum_should_match':-1}}}",
              "{'sort':{'$search':{'path':{'title':1.0,'body':1.0},'query':'a b c','type':'most_fields','minimumShouldMatch':-1}}}");
        clause("'bool':{'filter':{'multi_match':{'query':'a b c','fields':['title','body'],'type':'most_fields','minimum_should_match':'-50%'}}}",
               "'title,body':{'$match':{'query':'a b c','minimumShouldMatch':'-50%','type':'best_fields'}}");
    }

    @Test
    public void testGeoAndVectors()
    {
        clause("'geo_distance':{'distance':'2km','p':[1,2]}", "'p':{'$geoWithin':{'circle':{'center':{'lon':1.0,'lat':2.0},'radius':2000.0}}}");
        clause("'geo_bounding_box':{'p':{'top_left':'4,1','bottom_right':[3,2]}}",
               "'p':{'$geoWithin':{'box':{'southwest':{'lon':1.0,'lat':2.0},'northeast':{'lon':3.0,'lat':4.0}}}}");
        clause("'geo_polygon':{'p':{'points':[[1,2],[1,3],[2,2]]}}",
               "'p':{'$geoWithin':{'polygon':{'type':'Polygon','coordinates':[[[1.0,2.0],[1.0,3.0],[2.0,2.0],[1.0,2.0]]]}}}");
        clause("'geo_distance':{'distance':'2km','p':{'lat':59.91386880000000123,'lon':1}}", "'p':{'$geoWithin':{'circle':{'center':{'lon':1.0,'lat':59.9138688},'radius':2000.0}}}");
        check("{'query':{'knn':{'v':{'vector':[0.1234567890123456789,2],'k':2}}}}", "{'sort':{'$vector':[0.12345679,2.0]}}");
        check("{'query':{'knn':{'v':{'vector':[1,2],'k':3,'filter':{'term':{'n':1}}}}}}", "{'filter':{'n':{'$eq':1}},'sort':{'$vector':[1.0,2.0]}}");
    }

    @Test
    public void testWarnings()
    {
        ClientWarn.instance.captureWarnings();
        try
        {
            translate("{'query':{'bool':{'filter':[{'terms':{'title':['River','river walk']}},{'wildcard':{'title':'Riv*'}},{'prefix':{'body':'Ri'}}]}}}");
            assertThat(ClientWarn.instance.getWarnings()).hasSize(2);
            assertThat(ClientWarn.instance.getWarnings().get(0)).contains("title.keyword", "match");
            assertThat(ClientWarn.instance.getWarnings().get(1)).contains("body.keyword", "match");
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
    }

    @Test
    public void testRefusals()
    {
        check("{'query':{'match_all':{'_name':'all'}},'track_scores':false}", "{}");
        reject("{'query':{'match_all':{}},'_name':'all'}", "_name");
        reject("{'query':{'match_all':{'_name':1}}}", "at query.match_all._name");
        reject("{'query':{'match_all':{}},'track_scores':true}", "track_scores");
        reject("{'query':{'match_all':{}},'track_scores':'x'}", "track_scores");
        check("{'query':{'multi_match':{'query':'a','fields':['title','body'],'tie_breaker':0.5}}}",
              "{'sort':{'$search':{'path':{'title':1.0,'body':1.0},'query':'a','type':'best_fields','tie_breaker':0.5,'matchCriteria':'any'}}}");
        check("{'query':{'multi_match':{'query':'a','fields':['title','body'],'tie_breaker':0.0}}}",
              "{'sort':{'$search':{'path':{'title':1.0,'body':1.0},'query':'a','type':'best_fields','tie_breaker':0.0,'matchCriteria':'any'}}}");
        check("{'query':{'multi_match':{'query':'a','fields':['title','body'],'type':'most_fields','tie_breaker':0.0}}}",
              "{'sort':{'$search':{'path':{'title':1.0,'body':1.0},'query':'a','type':'most_fields','tie_breaker':0.0,'matchCriteria':'any'}}}");
        reject("{'query':{'multi_match':{'query':'a','fields':['title','body'],'tie_breaker':1.5}}}", "tie_breaker");
        check("{'sort':{'n':'desc'}}", "{'sort':{'n':{'order':'desc','missing':'_last'}}}");
        reject("{'query':{},'size':10}", "LIMIT");
        reject("{'query':{},'filter':{}}", "at filter");
        reject("{'query':{},'query':{}}", "Duplicate member");
        reject("{'query':{'term':{'a':'\\uD800'}}}", "lone surrogate");
        reject("{'query':{'bool':{'must':[{'match_all':{}},{'match':{'title':{'query':'a','boost':2}}}]}}}", "at query.bool.must[1].match.title.boost");
        reject("{'query':{'term':{'a':{'value':{'x':1}}}}}", "scalar");
        reject("{'query':{'term':{'a':18014398509481985.1}}}", "digits");
        reject("{'query':{'term':{'a.$b':1}}}", "at query.term.a.$b");
        clause("'term':{'cost$':1}", "'cost$':{'$eq':1}");
        reject("{'query':{'bool':{'must':{'bool':{'must':{'match':{'title':'a'}}}}}}}", "Move it to filter");
        reject("{'query':{'bool':{'should':[{'match':{'title':'a'}},{'term':{'n':1}}]}}}", "Move it to filter");
        String alternatives = "'bool':{'should':[{'term':{'n':1}},{'term':{'n':2}}]}";
        reject("{'query':{'bool':{'must':[{'match':{'title':'a'}},{" + alternatives + "}]}}}", "add to its score. Move them to filter, or add a sort at query.bool.must[1].bool.should");
        check("{'query':{'bool':{'must':{'match':{'title':'a'}},'filter':{" + alternatives + "}}}}",
              "{'filter':{'$or':[{'n':{'$eq':1}},{'n':{'$eq':2}}]},'sort':{'$search':{'path':'title','query':'a','matchCriteria':'any'}}}");
        clause("'bool':{'filter':{'multi_match':{'query':'a b','fields':['title','body']}}}", "'title,body':{'$match':{'query':'a b','matchCriteria':'any','type':'best_fields'}}");
        clause("'bool':{'filter':{'multi_match':{'query':'a b','fields':['title','body'],'operator':'and'}}}",
               "'title,body':{'$match':{'query':'a b','matchCriteria':'all','type':'best_fields'}}");
        reject("{'query':{'range':{'title':{}}}}", "title.keyword");
        reject("{'query':{'match':{'title':{'query':'river','fuzziness':1,'max_expansions':201}}}}", "at query.match.title.max_expansions");
        reject("{'query':{'match_bool_prefix':{'title':{'query':'river ','max_expansions':5}}}}", "at query.match_bool_prefix.title.max_expansions");
        reject("{'query':{'prefix':{'title':{'value':'r','case_insensitive':true}}}}", "at query.prefix.title.case_insensitive");
        reject("{'query':{'geo_distance':{'distance':'2m','p':{'lat':3,'lon':4,'extra':0}}}}", "at query.geo_distance.p.extra");
        reject("{'sort':[{'n':{'mode':'min'}}]}", "at sort[0].n.mode");
        reject("{'sort':['a','b','c','d','e','f','g','h','i']}", "8 sort fields");
    }

    @Test
    public void testLimits()
    {
        String terms = String.join(",", Collections.nCopies(1001, "1"));
        reject("{'query':{'terms':{'a':[" + terms + "]}}}", "1000 values");
        String clauses = String.join(",", Collections.nCopies(64, "{'term':{'a':1}}"));
        reject("{'query':{'bool':{'must':[" + clauses + "]}}}", "64 clauses");
        reject("{'query':" + "{'bool':{'filter':".repeat(17) + "{'match_all':{}}" + "}}".repeat(17) + "}", "16 nested");
    }
}
