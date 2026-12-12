/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db.commitlog;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.SyncUtil;

/**
 * After recovery of commit logs is performed, this class is responsible for handling the commit log files that were
 * replayed.
 */
public class CommitLogSegmentHandler
{
    private static final Logger logger = LoggerFactory.getLogger(CommitLogSegmentHandler.class);

    public void handleReplayedSegment(final File file, boolean hasInvalidMutations, boolean hasFailedMutations)
    {
        if (!hasFailedMutations && !hasInvalidMutations)
        {
            // (don't decrease managed size, since this was never a "live" segment)
            logger.trace("(Unopened) segment {} is no longer needed and will be deleted now", file);
            FileUtils.deleteWithConfirm(file);
        }
        else
        {
            logger.debug("File {} should not be deleted as it contains invalid or failed mutations", file.name());
        }
    }

    /**
     * Handles a replayed segment as {@link #handleReplayedSegment(File, boolean, boolean)} does, except that after a
     * failed flush of replayed data a segment without failed mutations is moved with
     * {@link #moveToUnflushedReplayDirectory}, even if it has invalid mutations. A subclass that overrides only
     * {@link #handleReplayedSegment(File, boolean, boolean)} isn't called for the segments this moves.
     *
     * @param flushFailed whether a flush of a table of a replayed keyspace, of one of its indexes or of the batchlog,
     *                    failed during the replay
     * @return the file the segment was moved to, or null if it wasn't moved
     */
    public File handleReplayedSegment(final File file, boolean hasInvalidMutations, boolean hasFailedMutations, boolean flushFailed)
    {
        if (flushFailed && !hasFailedMutations)
            return moveToUnflushedReplayDirectory(file);

        handleReplayedSegment(file, hasInvalidMutations, hasFailedMutations);
        return null;
    }

    /**
     * Move a segment file into the {@link CommitLog#UNFLUSHED_REPLAY_DIRECTORY} subdirectory of its directory, with a
     * numeric suffix if a file of its name is already there; never replaces a file or copies the segment
     *
     * @return the file the segment was moved to
     */
    protected static File moveToUnflushedReplayDirectory(File file)
    {
        File directory = new File(file.toAbsolute().parent(), CommitLog.UNFLUSHED_REPLAY_DIRECTORY);
        if (!directory.exists())
        {
            directory.createDirectoriesIfNotExists();
            SyncUtil.trySyncDir(directory.parent());
        }
        for (int i = 0; ; i++)
        {
            File target = new File(directory, i == 0 ? file.name() : file.name() + '.' + i);
            try
            {
                // fails if the target exists, unlike a move, and across file systems, where a move would copy
                Files.createLink(target.toPath(), file.toPath());
            }
            catch (FileAlreadyExistsException e)
            {
                // a segment of the same name was moved here before
                continue;
            }
            catch (IOException | UnsupportedOperationException e)
            {
                throw new FSWriteError(new IOException("Could not link replayed commit log segment " + file + " to " + target +
                                                       "; it was left in place", e), target);
            }
            // the new name must survive a power loss that keeps the delete
            SyncUtil.trySyncDir(directory);
            try
            {
                Files.delete(file.toPath());
            }
            catch (IOException e)
            {
                throw new FSWriteError(new IOException("Linked replayed commit log segment " + file + " to " + target +
                                                       " but could not delete it", e), file);
            }
            logger.trace("(Unopened) segment {} was moved to {}", file, target);
            return target;
        }
    }
}
