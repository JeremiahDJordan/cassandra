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

package org.apache.cassandra.config;

import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A client whose configuration sets storage_compatibility_mode DSE_6_8 can't select the big format, of which DSE reads
 * only older versions.
 */
public class DseModeClientFormatTest
{
    @Test
    public void testBigFormatRefused()
    {
        Config config = new Config();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
        config.sstable.selected_format = BigFormat.NAME;
        assertThatThrownBy(() -> DatabaseDescriptor.clientInitialization(true, () -> config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("Selected sstable format 'big' is not available when in storage compatibility mode 'DSE_6_8'");
    }
}
