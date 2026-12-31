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

package org.apache.cassandra.index.sai.json;

import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index with keys for patterns on the paths of the random tests.
 */
public class PatternPathsJsonIndexTest extends JsonIndexTester
{
    @Override
    protected String indexOptions()
    {
        return "{'pattern_paths': 'status, name, name.first, name.last, tags, price, address.a, address.c&.d, items, sku, t'}";
    }

    @Test
    public void testRandomWritesAndQueries()
    {
        checkRandomWritesAndQueries();
    }

    /**
     * A segment that was made without the keys of the paths, or with those of others, isn't used.
     */
    @Test
    public void testFilesOfAnIndexWithOtherPaths() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"sku\": \"MX-" + i + "-B\", \"title\": \"MX-" + i + "-B\"}");
        flush();
        String[] options = { "", " WITH OPTIONS = {'pattern_paths': 'title'}", " WITH OPTIONS = {'pattern_paths': 'sku'}", " WITH OPTIONS = {'pattern_paths': 'title, sku'}", "" };
        Map<File, byte[]> left = new LinkedHashMap<>();
        for (String option : options)
        {
            // as if a drop hadn't deleted them
            for (Map.Entry<File, byte[]> file : left.entrySet())
                Files.write(file.getKey().toPath(), file.getValue());
            createIndex("CREATE CUSTOM INDEX patterns ON %s (doc) USING '" + indexClass() + '\'' + option);
            for (String path : new String[]{ "sku", "title" })
            {
                UntypedResultSet rows = executeSearch("SELECT id FROM %s WHERE expr(patterns, '{\"filter\": {\"" + path + "\": {\"$like\": \"%%-7_-%%\"}}}')");
                assertThat(rows.size()).as(path + option).isEqualTo(10);
            }
            left.clear();
            for (File file : getCurrentColumnFamilyStore().getDirectories().getCFDirectories().get(0).tryList(file -> file.name().contains("SAI+")))
                left.put(file, Files.readAllBytes(file.toPath()));
            assertThat(left).isNotEmpty();
            dropIndex("DROP INDEX %s.patterns");
        }
    }
}
