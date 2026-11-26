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

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_40_DTEST_JAR_DIR;

/**
 * Byte paging along the upgrade from DataStax 4.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_40_dtest_jar_dir}: to 6.0 in HCD_1, and back from HCD_1.
 */
public class BytePagingDataStax40UpgradeTest extends BytePagingUpgradeTestBase
{
    private static final String DATASTAX_40 = "4.0";

    @Override
    protected String earlierMode()
    {
        return null;
    }

    @Override
    protected String earlierName()
    {
        return DATASTAX_40;
    }

    @Test
    public void testUpgradeAndRollback() throws Throwable
    {
        run(version(TEST_DATASTAX_40_DTEST_JAR_DIR),
            3, "HCD_1", 2, "HCD_1", 1, "HCD_1",
            3, DATASTAX_40, 2, DATASTAX_40, 1, DATASTAX_40);
    }
}
