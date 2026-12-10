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

package org.apache.cassandra.sensors;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;

public class ContextTest
{
    // -----------------------------------------------------------------------
    // Context.request(RequestSensors)
    // -----------------------------------------------------------------------

    @Test
    public void testRequestContextIsFromContext()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        assertThat(Context.from(sensors).isRequestContext()).isTrue();
    }

    @Test
    public void testFromContextGettersReturnEmpty()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        Context ctx = Context.from(sensors);
        assertThat(ctx.getKeyspace()).isEmpty();
        assertThat(ctx.getTable()).isEmpty();
        assertThat(ctx.getTableId()).isEmpty();
    }

    @Test
    public void testRequestContextFromOwnerIsPresent()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        assertThat(Context.from(sensors).getRequestOwner())
                .hasValue(sensors.getRequestOwner());
    }

    @Test
    public void testFromContextToString()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        assertThat(Context.from(sensors).toString())
                .isEqualTo("Context{requestOwner='" + sensors.getRequestOwner() + "'}");
    }

    @Test
    public void testFromContextEqualityWithSameOwner()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        assertThat(Context.from(sensors)).isEqualTo(Context.from(sensors));
    }

    @Test
    public void testFromContextHashCodeIsStable()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        assertThat(Context.from(sensors).hashCode())
                .isEqualTo(Context.from(sensors).hashCode());
    }

    // -----------------------------------------------------------------------
    // Table context
    // -----------------------------------------------------------------------

    @Test
    public void testTableContextIsNotFromContext()
    {
        Context ctx = new Context("ks", "tbl", "uuid-1");
        assertThat(ctx.isRequestContext()).isFalse();
    }

    @Test
    public void testTableContextGettersReturnValues()
    {
        Context ctx = new Context("ks", "tbl", "uuid-1");
        assertThat(ctx.getKeyspace()).hasValue("ks");
        assertThat(ctx.getTable()).hasValue("tbl");
        assertThat(ctx.getTableId()).hasValue("uuid-1");
    }

    @Test
    public void testTableContextToString()
    {
        Context ctx = new Context("ks", "tbl", "uuid-1");
        assertThat(ctx.toString()).contains("ks").contains("tbl").contains("uuid-1");
    }

    @Test
    public void testTableContextEqualityAndHashCode()
    {
        Context a = new Context("ks", "tbl", "uuid-1");
        Context b = new Context("ks", "tbl", "uuid-1");
        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @Test
    public void testTableContextFromTableMetadata()
    {
        TableMetadata table = tableMetadata(TableId.generate());
        Context ctx = Context.from(table);
        assertThat(ctx).isEqualTo(new Context("ks", "tbl", table.id.toString()));
        assertThat(Context.from(table)).isSameAs(ctx);

        // a table dropped and re-created with the same name has a new id
        TableMetadata recreated = tableMetadata(TableId.generate());
        assertThat(Context.from(recreated)).isEqualTo(new Context("ks", "tbl", recreated.id.toString()))
                                           .isNotEqualTo(ctx);
    }

    @Test
    public void testTableContextNotEqualToFromContext()
    {
        RequestSensors sensors = new ActiveRequestSensors();
        Context tableCtx = new Context("ks", "tbl", "uuid-1");
        assertThat(tableCtx).isNotEqualTo(Context.from(sensors));
        assertThat(Context.from(sensors)).isNotEqualTo(tableCtx);
    }

    private static TableMetadata tableMetadata(TableId id)
    {
        return TableMetadata.builder("ks", "tbl", id)
                            .partitioner(Murmur3Partitioner.instance)
                            .addPartitionKeyColumn("k", Int32Type.instance)
                            .build();
    }
}
