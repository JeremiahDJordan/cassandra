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

import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.stress.generate.FasterRandom;

/** Vectors of floats between -1 and 1. */
public class Vectors extends Generator<List<Float>>
{
    private final int dimension;
    private final FasterRandom random = new FasterRandom();

    public Vectors(String name, int dimension, GeneratorConfig config)
    {
        super(VectorType.getInstance(FloatType.instance, dimension), config, name, List.class);
        this.dimension = dimension;
    }

    @Override
    public List<Float> generate()
    {
        random.setSeed(identityDistribution.next());
        List<Float> vector = new ArrayList<>(dimension);
        for (int i = 0; i < dimension; i++)
            vector.add((random.nextLong() >>> 40) * 0x1p-23f - 1);
        return vector;
    }
}
