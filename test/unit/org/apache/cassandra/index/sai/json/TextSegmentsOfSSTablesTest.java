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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The files with the words of an analyzed path live and are damaged as the others of a segment.
 */
public class TextSegmentsOfSSTablesTest extends SegmentsOfSSTablesTester
{
    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'text'}";
    }

    @Override
    protected String filter()
    {
        return "{\"text\": {\"$match\": {\"query\": \"kind3 kind1\", \"matchCriteria\": \"any\"}}}";
    }

    /**
     * Each file is mapped into memory once, by the open segment, and no longer when nobody uses it.
     */
    @Test
    public void testFilesAreUnmapped()
    {
        Assume.assumeTrue(FBUtilities.isLinux);
        createTableWithSegments(2);
        String table = '/' + currentTable() + '-';
        // opens the words
        assertThat(ids("{\"filter\": " + filter() + '}')).isNotEmpty();
        assertThat(mappedFiles(table)).isNotEmpty().doesNotHaveDuplicates();
        compact();
        execute("DROP INDEX " + KEYSPACE + '.' + currentIndex());
        waitForAssert(() -> assertThat(mappedFiles(table)).isEmpty());
        waitForAssert(() -> assertThat(openFiles(table)).isEmpty());
    }

    static List<String> mappedFiles(String table)
    {
        try
        {
            return Files.readAllLines(Paths.get("/proc/self/maps")).stream()
                        .filter(line -> line.contains(table) && line.contains("+Text"))
                        .map(line -> line.substring(line.indexOf('/')))
                        .collect(Collectors.toList());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    static List<String> openFiles(String table)
    {
        List<String> open = new ArrayList<>();
        for (File descriptor : new File("/proc/self/fd").tryList())
        {
            try
            {
                String name = Files.readSymbolicLink(descriptor.toPath()).toString();
                if (name.contains(table) && name.contains("-SAI+"))
                    open.add(name);
            }
            catch (IOException e)
            {
                // closed meanwhile
            }
        }
        return open;
    }

    /**
     * The words of another segment, which has fewer rows, are none of this one.
     */
    @Test
    public void testWordsOfAnotherSegment() throws Exception
    {
        createTableWithSegments(2);
        Map<String, byte[]> ofOther = new HashMap<>();
        String sstable = files().iterator().next().name().split("SAI")[0];
        for (File file : files())
        {
            if (file.name().startsWith(sstable))
                ofOther.put(component(file), Files.readAllBytes(file.toPath()));
        }

        createTableWithSegments(1);
        Index stopped = stopIndex();
        for (File file : files())
        {
            if (component(file).startsWith("Text"))
                Files.write(file.toPath(), ofOther.get(component(file)));
        }
        startIndex(stopped);
        assertAnswersInTheEnd("words of another segment");
    }

    private static String component(File file)
    {
        return file.name().substring(file.name().lastIndexOf('+') + 1);
    }
}
