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

import static org.apache.cassandra.distributed.upgrade.ClusterMetadataUpgradeUnexpectedFailureTest.testCMSInitializationError;

public class ClusterMetadataUpgradeUnexpectedFailureBeforeInitializeTest extends UpgradeTestBase
{
    @Test
    public void upgradeFailsUnexpectedlyBeforeInitialize() throws Throwable
    {
        testCMSInitializationError(false, true, "stopped between its two metadata log entries; restart this node and follow the steps it logs");
    }
}
