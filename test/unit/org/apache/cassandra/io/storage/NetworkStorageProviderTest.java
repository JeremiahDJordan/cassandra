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

package org.apache.cassandra.io.storage;

import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(NetworkStorageProvider.Runner.class)
public class NetworkStorageProviderTest
{
    public static class WithServer extends SAITester
    {
        @Test
        public void testReadsOfASearch() throws Throwable
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s (a) USING 'StorageAttachedIndex'");
            for (int id = 0; id < 100; id++)
                execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id % 50);
            flush();

            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE a = 7"), row(7), row(57));
                return null;
            });
            assertThat(reads.reads()).extracting(read -> read.kind).contains("Data.db", "SAI KDTree.db");
        }

        @Test
        public void testComponentsCantBeMappedOrOpenedByTheirPaths() throws Exception
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
            createIndex("CREATE CUSTOM INDEX ON %s (a) USING 'StorageAttachedIndex'");
            execute("INSERT INTO %s (id, a) VALUES (1, 2)");
            flush();
            SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
            assertThat(sstable.components()).anyMatch(component -> component.name.startsWith("SAI"));
            for (Component component : sstable.components())
            {
                File file = sstable.descriptor.fileFor(component);
                boolean isOfIndex = component.name.startsWith("SAI");
                Path path = isOfIndex ? NetworkStorageProvider.fileSystem().ofHandle(file.toPath()) : file.toPath();
                try (FileChannel channel = FileChannel.open(path))
                {
                    assertThatThrownBy(() -> channel.map(FileChannel.MapMode.READ_ONLY, 0, 1)).as(component.name).hasMessageContaining("The storage can't map");
                }
                // neither by a path that a handle had
                if (isOfIndex && !component.name.endsWith("Complete.db"))
                {
                    assertThatThrownBy(() -> FileChannel.open(path)).as(component.name).hasMessageContaining("The storage can't open by its path");
                    assertThatThrownBy(() -> Files.readAllBytes(file.toPath())).as(component.name).hasMessageContaining("The storage can't open by its path");
                }
            }
        }

        @Test
        public void testFilesOfAnUnfinishedSSTable() throws Exception
        {
            File directory = new File(Files.createTempDirectory("unfinished"));
            Descriptor descriptor = new Descriptor(directory, "ks", "table", new SequenceBasedSSTableId(1));
            IndexComponents.ForWrite build = IndexDescriptor.empty(descriptor)
                                                          .newPerIndexComponentsForWrite(createIndexContext("idx", UTF8Type.instance),
                                                                                         ComponentsBuildId.of(Version.GA, 1));
            build.addOrGet(IndexComponentType.JSON_KEYS);
            IndexComponent.ForRead component = build.get(IndexComponentType.JSON_KEYS);
            File file = component.file();
            Files.write(file.toPath(), new byte[]{ 7 });
            File log = new File(directory, "bti-da_txn_flush_1.log");
            String added = "ADD:[" + descriptor.baseFile().absolutePath() + "-,0,8][1]";
            NetworkStorageProvider provider = (NetworkStorageProvider) StorageProvider.instance;

            Files.write(log.toPath(), List.of(added));
            assertThatThrownBy(() -> provider.fileHandleBuilderFor(component)).isInstanceOf(UnsupportedOperationException.class).hasMessageContaining(file.name());
            long reads = NetworkStorageProvider.fileSystem().reads.counts().getOrDefault("SAI Keys.db", 0L);
            try (FileHandle handle = provider.indexBuildTimeFileHandleBuilderFor(component).complete())
            {
                try (RandomAccessReader reader = handle.createReader())
                {
                    assertThat(reader.readByte()).isEqualTo((byte) 7);
                }
            }
            assertThat(NetworkStorageProvider.fileSystem().reads.counts().getOrDefault("SAI Keys.db", 0L)).isEqualTo(reads);
            Files.write(provider.withOpenOptions(file, null).toPath(), new byte[]{ 8 });

            Files.write(log.toPath(), List.of(added, "COMMIT:[,0,0][1]"));
            assertThatThrownBy(() -> provider.fileHandleBuilderFor(component)).isInstanceOf(UnsupportedOperationException.class);
            build.markComplete();
            assertThatThrownBy(() -> Files.write(provider.withOpenOptions(file, null).toPath(), new byte[]{ 9 })).hasMessageContaining("existing file");
            try (FileHandle handle = provider.fileHandleBuilderFor(component).complete();
                 RandomAccessReader reader = handle.createReader())
            {
                assertThat(reader.readByte()).isEqualTo((byte) 8);
            }
            assertThat(NetworkStorageProvider.fileSystem().reads.counts().get("SAI Keys.db")).isGreaterThan(reads);
        }
    }
}
