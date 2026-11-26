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

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;

/**
 * Byte paging along the upgrade from DataStax 5.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}: to 6.0 in HCD_2, then UPGRADING, then NONE, and back from HCD_2.
 */
public class BytePagingDataStax50UpgradeTest extends BytePagingUpgradeTestBase
{
    private static final String DATASTAX_50 = "5.0";

    @Override
    protected String earlierMode()
    {
        return "NONE";
    }

    @Override
    protected String earlierName()
    {
        return DATASTAX_50;
    }

    @Test
    public void testUpgrade() throws Throwable
    {
        run(version(TEST_DATASTAX_50_DTEST_JAR_DIR),
            3, "HCD_2", 2, "HCD_2", 1, "HCD_2",
            3, "UPGRADING", 2, "UPGRADING", 1, "UPGRADING",
            3, "NONE", 2, "NONE", 1, "NONE");
    }

    @Test
    public void testRollback() throws Throwable
    {
        run(version(TEST_DATASTAX_50_DTEST_JAR_DIR),
            3, "HCD_2", 2, "HCD_2", 1, "HCD_2",
            3, DATASTAX_50, 2, DATASTAX_50, 1, DATASTAX_50);
    }
}
