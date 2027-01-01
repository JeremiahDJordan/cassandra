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

package org.apache.cassandra.index.sai.json;

import org.junit.BeforeClass;

/**
 * The same filters with an index that has no paths for patterns.
 */
public class JsonIndexFilterWithoutPatternPathsTest extends JsonIndexFilterTest
{
    @BeforeClass
    public static void skip()
    {
        skipWithLatestConfig();
    }

    @Override
    protected String options()
    {
        return "{'text_paths': 'title, b.*, all', 'sources.all': 'title, sku, price, b.*'}";
    }

    @Override
    protected boolean isMapped()
    {
        return false;
    }
}
