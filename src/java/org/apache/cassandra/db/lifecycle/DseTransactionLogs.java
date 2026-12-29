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

package org.apache.cassandra.db.lifecycle;

import java.util.List;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

/**
 * DSE compatibility: the names and the remove records of the transaction logs written while the node, or a tool,
 * writes the sstables DSE 6 or DSE 5.1 reads, so that DSE, after a rollback, completes a transaction this software left
 * unfinished. DSE reads a log only with the name {@code <version>_txn_<type>_<id>.log} and refuses to start on a type
 * it does not know, so the type is always {@code compaction}: the records alone say which files a start deletes. The
 * time of a remove record includes the stats file, as DSE requires. After the mode such a record is accepted only
 * while its time is still the latest of the sstable's files: leave the mode on a drained node. In a DSE mode a record
 * names the sstable by its absolute path, as DSE does ({@link #recordPath}); in every mode the files of such a record
 * are found by the URI of that path ({@link #uriOfRecordPath}).
 */
final class DseTransactionLogs
{
    private static final Logger logger = LoggerFactory.getLogger(DseTransactionLogs.class);

    /** The only type DSE is given in a log name: it accepts it, and the type is only a label. */
    private static final String DSE_TYPE = "compaction";

    private DseTransactionLogs()
    {
    }

    /** {@code <version>_txn_compaction_<id>.log}. */
    static String fileName(Version version, TimeUUID id)
    {
        return StringUtils.join(version.toString(), LogFile.SEP,
                                "txn", LogFile.SEP,
                                DSE_TYPE, LogFile.SEP,
                                id.toString(), LogFile.EXT);
    }

    /**
     * Whether a remove record's time, which differs from that of the files without the stats file, is one this mode
     * writes: the latest time of the files with the stats file, or between the other files' latest and the stats
     * file's, the stats file having been rewritten since (CASSANDRA-18119). Other times, as restored files give, fail.
     * Without a DSE mode the second case fails for files with a number, which could be those of another sstable.
     */
    static boolean isDseRemoveRecord(LogRecord record, List<File> existingFiles)
    {
        long others = 0;
        long stats = 0;
        for (File file : existingFiles)
        {
            if (file.name().endsWith(Descriptor.TMP_EXT))
                continue;
            if (Descriptor.componentFromFile(file) == SSTableFormat.Components.STATS)
                stats = Math.max(stats, file.lastModified());
            else
                others = Math.max(others, file.lastModified());
        }
        long time = LogFile.truncateMillis(record.updateTime);
        if (time == LogFile.truncateMillis(Math.max(others, stats)))
        {
            logger.debug("Found a log record {} with updateTime based on the stats file, as DataStax 4.0, " +
                         "DSE and this software in their modes write it", record);
            return true;
        }
        boolean canBeWrittenAgain = DseCompat.writesForDse() || !LogFile.hasNumber(existingFiles);
        if (canBeWrittenAgain && LogFile.truncateMillis(others) < time && time < LogFile.truncateMillis(stats))
        {
            logger.debug("Found a log record {} with updateTime based on the stats file, which was written again since",
                         record);
            return true;
        }
        return false;
    }

    static boolean writesForApache()
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
        return mode == StorageCompatibilityMode.CASSANDRA_4 || mode == StorageCompatibilityMode.CASSANDRA_5
               || mode == StorageCompatibilityMode.CASSANDRA_6;
    }

    /**
     * Apache Cassandra and DSE find no files by URI and would delete only the log on rollback. Both read the
     * absolute path with the trailing component separator, except DSE 5.1 which reads it without the separator. Apache
     * Cassandra writes it without symbolic links, so that it finds the files also if a link is gone.
     */
    static String recordPath(String uri)
    {
        if (!uri.startsWith("file:") || !(DseCompat.writesForDse() || writesForApache()))
            return uri;
        String path = (writesForApache() ? PathUtils.toCanonicalPath(PathUtils.getPath(uri)) : PathUtils.getPath(uri)).toString();
        if (DseCompat.writesForDse51() && path.endsWith(String.valueOf(Component.SEPARATOR)))
            return path.substring(0, path.length() - 1);
        return path;
    }

    /** Whether a record names its sstable by a path, as DSE and Apache Cassandra do ({@link #recordPath}). */
    static boolean isPathRecord(String path)
    {
        return !path.isEmpty() && !path.startsWith("file:");
    }

    /** The URI by which {@link LogRecord#getExistingFiles(java.util.Set)} finds the files of a record path. */
    static String uriOfRecordPath(String path)
    {
        return PathUtils.getPath(path).toUri().toString();
    }
}
