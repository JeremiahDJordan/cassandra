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
package org.apache.cassandra.stress.generate.values;

import java.util.HashMap;
import java.util.Map;

import org.apache.cassandra.db.marshal.MapType;

public class Maps<K, V> extends Generator<Map<K, V>>
{
    private final Generator<K> keys;
    private final Generator<V> values;

    public Maps(String name, Generator<K> keys, Generator<V> values, GeneratorConfig config)
    {
        super(MapType.getInstance(keys.type, values.type, true), config, name, Map.class);
        this.keys = keys;
        this.values = values;
    }

    @Override
    public void setSeed(long seed)
    {
        super.setSeed(seed);
        sizeDistribution.setSeed(seed ^ salt);
        keys.setSeed(seed * 31);
        values.setSeed(seed * 37);
    }

    @Override
    public Map<K, V> generate()
    {
        Map<K, V> map = new HashMap<>();
        int size = (int) sizeDistribution.next();
        for (int i = 0; i < size; i++)
            map.put(keys.generate(), values.generate());
        return map;
    }
}
