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

package org.apache.cassandra.distributed.test.sai;

import org.junit.AfterClass;
import org.junit.BeforeClass;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE;

/**
 * Tests of JSON indexes, which can't be created in the default storage_compatibility_mode of the tests.
 */
public abstract class JsonIndexTestBase extends TestBaseImpl
{
    private static final WithProperties properties = new WithProperties();

    @BeforeClass
    public static void setStorageMode()
    {
        properties.set(TEST_STORAGE_COMPATIBILITY_MODE, StorageCompatibilityMode.NONE.name());
    }

    @AfterClass
    public static void restoreStorageMode()
    {
        properties.close();
    }
}
