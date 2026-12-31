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

import java.util.List;

import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Finished files can only be read through the handles of the storage provider, and not mapped, changed or opened by their paths.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class JsonIndexOnRemoteStorageTest
{
    public static class WithServer extends JsonIndexTest
    {
        @Override
        protected byte[] bytes(File file)
        {
            return super.bytes(new File(NetworkStorageProvider.fileSystem().ofHandle(file.toPath())));
        }

        /**
         * The readers of vectors keep their chunks until the index is closed.
         */
        @After
        @Override
        public void checkNoChunksAreInUse()
        {
            dropTable("DROP TABLE IF EXISTS %s");
            super.checkNoChunksAreInUse();
        }

        @Test
        public void testSearchAsksForKeysAhead() throws Exception
        {
            createTableWithIndex();
            execute("INSERT INTO %s (id, doc) VALUES ('first', '{\"n\":1}')");
            execute("INSERT INTO %s (id, doc) VALUES ('second', '{\"n\":2}')");
            flush();

            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            StorageReads reads = NetworkStorageProvider.fileSystem().reads;
            long before = reads.counts().getOrDefault("SAI RowKeys.db", 0L);
            StorageReads.Recording search = NetworkStorageProvider.readsOf(() -> {
                try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
                {
                    view.askForKeys(view.segments(), List.of(new int[]{ 0, 1 }));
                    Awaitility.await().until(() -> reads.counts().getOrDefault("SAI RowKeys.db", 0L) > before);
                    JsonIndexView.Segment segment = view.segments().get(0);
                    assertThat(List.of(segment.key(0), segment.key(1))).containsExactlyInAnyOrder(ByteBufferUtil.bytes("first"), ByteBufferUtil.bytes("second"));
                }
                return null;
            });
            assertThat(search.reads()).filteredOn(read -> read.kind.equals("SAI RowKeys.db")).hasSize(1);
        }

        @Test
        public void testDamagedTransferIsReadAgain() throws Exception
        {
            createTableWithIndex();
            execute("INSERT INTO %s (id, doc) VALUES ('first', '{\"n\":1}')");
            flush();

            for (String kind : new String[]{ "SAI Keys.db", "SAI RowKeys.db" })
            {
                NetworkStorageProvider.fileSystem().damageNextReadOf(kind);
                try
                {
                    StorageReads.Recording search = NetworkStorageProvider.readsOf(() -> {
                        assertRows(execute("SELECT id FROM %s WHERE expr(" + currentIndex() + ", '{\"filter\":{\"n\":1}}')"), row("first"));
                        return null;
                    });
                    assertThat(search.reads()).filteredOn(read -> read.kind.equals(kind)).hasSize(2);
                }
                finally
                {
                    NetworkStorageProvider.fileSystem().damageNextReadOf(null);
                }
            }
        }

        /**
         * Each request takes about as long as a read.
         */
        @Test
        public void testSearchesAskForNoFile() throws Exception
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
            disableCompaction();
            String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title', 'pattern_paths': 'sku'}");
            for (int i = 0; i < 2000; i++)
            {
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", i, "{\"price\": " + i % 700 + ", \"sku\": \"a" + i + "\", \"title\": \"red shoe" + i % 90 + "\"}");
                if (i % 1000 == 999)
                    flush();
            }
            String[] expressions = { "{\"filter\": {\"price\": 7}}", "{\"filter\": {\"price\": {\"$lt\": 70}}, \"sort\": {\"price\": 1}}", "{\"filter\": {\"sku\": {\"$like\": \"%%19%%\"}}}",
                                     "{\"sort\": {\"title\": \"shoe7\"}}", "{\"filter\": {\"title\": {\"$match\": \"shoe7\"}}, \"sort\": {\"price\": 1}}" };
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
            {
                StorageReads.Recording opening = NetworkStorageProvider.readsOf(() -> {
                    try (SegmentReader segment = new SegmentReader(view.segments().get(0).segment.files); RowKeysReader keys = new RowKeysReader(segment))
                    {
                        assertThat(keys.rowCount()).isEqualTo(1000);
                    }
                    return null;
                });
                // of the file that has the lengths of the others
                assertThat(opening.requests(StorageReads.Request.LENGTH)).as("%s", opening).isEqualTo(1);
                assertThat(opening.requests(StorageReads.Request.EXISTS)).as("%s", opening).isZero();
            }
            // each of them for the first time, too
            for (int round = 0; round < 2; round++)
            {
                for (String expression : expressions)
                {
                    StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                        UntypedResultSet found = executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 100");
                        assertThat(found.size()).as(expression).isPositive();
                        return null;
                    });
                    assertThat(reads.reads()).as(expression).isNotEmpty();
                    for (StorageReads.Request request : StorageReads.Request.values())
                        assertThat(reads.requests(request)).as("%s of a file for %s, %s", request, expression, reads).isZero();
                }
            }
        }
    }
}
