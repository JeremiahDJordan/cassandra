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

package org.apache.cassandra.service.reads;

import java.util.Map;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.utils.Closeable;

/**
 * The thread-local state of a client request ({@link ExecutorLocals} and {@link CoordinatorWarnings}), for running
 * the rest of the request on the thread that completes its read.
 */
public final class RequestContext
{
    private final ExecutorLocals locals;
    private final Map<ReadCommand, WarningsSnapshot> warnings;

    private RequestContext(ExecutorLocals locals, Map<ReadCommand, WarningsSnapshot> warnings)
    {
        this.locals = locals;
        this.warnings = warnings;
    }

    public static RequestContext capture()
    {
        return new RequestContext(ExecutorLocals.current(), CoordinatorWarnings.capture());
    }

    public void run(Runnable task)
    {
        Map<ReadCommand, WarningsSnapshot> previous = CoordinatorWarnings.install(warnings);
        try (Closeable ignored = locals.get())
        {
            task.run();
        }
        finally
        {
            CoordinatorWarnings.install(previous);
        }
    }
}
