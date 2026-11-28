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
package org.apache.cassandra.schema;

import org.junit.BeforeClass;

import org.apache.cassandra.exceptions.ConfigurationException;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOREPAIR_ENABLE;

/**
 * {@link SchemaKeyspaceTest} with the auto_repair column in the 5.0 layouts.
 */
public class SchemaKeyspaceAutoRepairEnabledTest extends SchemaKeyspaceTest
{
    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        // the layouts are built when SchemaKeyspace is loaded
        AUTOREPAIR_ENABLE.setBoolean(true);
        SchemaKeyspaceTest.defineSchema();
    }
}
