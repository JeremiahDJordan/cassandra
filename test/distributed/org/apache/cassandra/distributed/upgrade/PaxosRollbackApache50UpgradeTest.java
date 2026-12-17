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

/**
 * Lightweight transactions along the move from Apache Cassandra 5.0 to 6.0 in CASSANDRA_5 and back.
 */
public class PaxosRollbackApache50UpgradeTest extends PaxosRollbackUpgradeTestBase
{
    @Test
    public void testRollbackFromCassandra5() throws Throwable
    {
        // Apache 5.0 reads back the sstables this release writes with UUID identifiers only with the setting on
        upgradeAndRollBack(ApacheMixedClusterTestBase.apacheVersion(), "CASSANDRA_5", config -> config.set("uuid_sstable_identifiers_enabled", true));
    }
}
