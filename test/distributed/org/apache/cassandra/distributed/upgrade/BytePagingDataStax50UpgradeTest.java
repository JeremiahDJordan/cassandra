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
package org.apache.cassandra.distributed.upgrade;

import org.junit.Test;

import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;

/**
 * Byte paging along the upgrade from DataStax 5.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}: to 6.0 in HCD_2, then UPGRADING, then NONE, and back from HCD_2.
 */
public class BytePagingDataStax50UpgradeTest extends BytePagingUpgradeTestBase
{
    @Test
    public void testUpgrade() throws Throwable
    {
        Version earlier = version(TEST_DATASTAX_50_DTEST_JAR_DIR, BytePagingReads.class);
        run(earlier, cluster -> upgrade(cluster, earlier, this::restarted));
    }

    @Test
    public void testRollback() throws Throwable
    {
        Version earlier = version(TEST_DATASTAX_50_DTEST_JAR_DIR, BytePagingReads.class);
        run(earlier, cluster -> {
            rollingRestart(cluster, CURRENT_VERSION, "HCD_2", this::restarted);
            rollBack(cluster, earlier, this::restarted);
        });
    }
}
