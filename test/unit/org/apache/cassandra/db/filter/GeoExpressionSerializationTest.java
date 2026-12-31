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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The bytes of the geo functions that are sent to replicas, which other versions have to read.
 */
public class GeoExpressionSerializationTest
{
    private static final int VERSION = MessagingService.VERSION_DS_24;

    // the kind (101), the column loc and the operator (114, 131 for a negation, or 115 for an order)
    private static final String PREFIX = "65" + "00036c6f63" + "00000072";
    private static final String NOT_PREFIX = "65" + "00036c6f63" + "00000083";
    private static final String ORDER_PREFIX = "65" + "00036c6f63" + "00000073";

    private static TableMetadata table;

    @BeforeClass
    public static void setUp()
    {
        SchemaLoader.prepareServer();
        table = TableMetadata.builder("geo_ks", "t")
                             .addPartitionKeyColumn("k", Int32Type.instance)
                             .addRegularColumn("loc", PointType.instance)
                             .build();
        SchemaLoader.createKeyspace("geo_ks", KeyspaceParams.simple(1), table);
    }

    @Test
    public void testDistance() throws IOException
    {
        ByteBuffer radius = DoubleType.instance.decompose(1000.0);
        String arguments = "4013000000000000" + "404a000000000000" + "408f400000000000";
        assertSerialized(PREFIX + "19" + "01" + arguments, GeoPredicate.distance(point("POINT(4.75 52)"), radius, false),
                         "GEO_DISTANCE(loc, 'POINT (4.75 52)') < 1000.0");
        assertSerialized(PREFIX + "19" + "02" + arguments, GeoPredicate.distance(point("POINT(4.75 52)"), radius, true),
                         "GEO_DISTANCE(loc, 'POINT (4.75 52)') <= 1000.0");
    }

    @Test
    public void testBox() throws IOException
    {
        assertSerialized(PREFIX + "21" + "04" + "c000000000000000" + "bff0000000000000" + "4000000000000000" + "3ff0000000000000",
                         GeoPredicate.withinBox(point("POINT(-2 -1)"), point("POINT(2 1)")),
                         "GEO_WITHIN_BOX(loc, 'POINT (-2 -1)', 'POINT (2 1)')");
    }

    @Test
    public void testPolygon() throws IOException
    {
        String polygon = "0103000000" + "01000000" + "04000000" +
                         "0000000000000000" + "0000000000000000" +
                         "000000000000f03f" + "0000000000000000" +
                         "0000000000000000" + "000000000000f03f" +
                         "0000000000000000" + "0000000000000000";
        ByteBuffer value = PolygonType.instance.fromString("POLYGON((0 0, 1 0, 0 1, 0 0))");
        assertSerialized(PREFIX + "4e" + "03" + polygon, GeoPredicate.withinPolygon(value), "GEO_WITHIN(loc, 'POLYGON ((0 0, 1 0, 0 1, 0 0))')");
        assertSerialized(PREFIX + "4e" + "05" + polygon, GeoPredicate.intersects(value), "GEO_INTERSECTS(loc, 'POLYGON ((0 0, 1 0, 0 1, 0 0))')");
    }

    @Test
    public void testContains() throws IOException
    {
        assertSerialized(PREFIX + "11" + "06" + "4013000000000000" + "404a000000000000",
                         GeoPredicate.contains(point("POINT(4.75 52)")), "GEO_CONTAINS(loc, 'POINT (4.75 52)')");
    }

    @Test
    public void testNegation() throws IOException
    {
        String point = "11" + "06" + "4013000000000000" + "404a000000000000";
        RowFilter.Expression negated = deserialize(NOT_PREFIX + point);
        assertThat(negated.toCQLString(Redaction.NONE)).isEqualTo("NOT (GEO_CONTAINS(loc, 'POINT (4.75 52)'))");
        assertThat(negated).isNotEqualTo(deserialize(PREFIX + point)).isEqualTo(filter(GeoPredicate.contains(point("POINT(4.75 52)")), true).expressions().get(0));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.Expression.serializer.serialize(negated, out, VERSION);
            assertThat(ByteBufferUtil.bytesToHex(out.asNewBuffer())).isEqualTo(NOT_PREFIX + point);
        }
        // the negation of an order
        assertThatThrownBy(() -> deserialize(NOT_PREFIX + "11" + "07" + "4013000000000000" + "404a000000000000")).hasMessageContaining("Unexpected operator of a geo function: NOT GEO");
    }

    @Test
    public void testOrder() throws IOException
    {
        assertSerialized(ORDER_PREFIX + "11" + "07" + "4013000000000000" + "404a000000000000",
                         GeoPredicate.nearest(point("POINT(4.75 52)")), "ORDER BY GEO_DISTANCE(loc, 'POINT (4.75 52)')");
        // an order as a filter, and the other way round
        assertThatThrownBy(() -> deserialize(PREFIX + "11" + "07" + "4013000000000000" + "404a000000000000")).hasMessageContaining("Unexpected operator of a geo function: GEO");
        assertThatThrownBy(() -> deserialize(ORDER_PREFIX + "19" + "01" + "4013000000000000" + "404a000000000000" + "408f400000000000"))
        .hasMessageContaining("Unexpected operator of a geo function: GEO_DISTANCE");
    }

    @Test
    public void testMalformed()
    {
        assertThatThrownBy(() -> deserialize(PREFIX + "01" + "63")).isInstanceOf(MarshalException.class).hasMessageContaining("Unknown geo function: 99");
        assertThatThrownBy(() -> deserialize(PREFIX + "00")).isInstanceOf(MarshalException.class);
        assertThatThrownBy(() -> deserialize(PREFIX + "09" + "01" + "4013000000000000")).isInstanceOf(MarshalException.class);
        // a polygon with more rings and points than there are bytes
        assertThatThrownBy(() -> deserialize(PREFIX + "0a" + "03" + "0103000000" + "ffffff7f")).isInstanceOf(MarshalException.class);
        assertThatThrownBy(() -> deserialize(PREFIX + "0e" + "03" + "0103000000" + "01000000" + "ffffff7f")).isInstanceOf(MarshalException.class);
    }

    @Test
    public void testInvalidArguments()
    {
        String longitude = "4013000000000000"; // 4.75
        String latitude = "404a000000000000"; // 52
        String radius = "408f400000000000"; // 1000
        String outOfRange = radius;
        String nan = "7ff8000000000000";
        String infinity = "7ff0000000000000";
        assertInvalidArguments("01" + outOfRange + latitude + radius);
        assertInvalidArguments("01" + longitude + nan + radius);
        assertInvalidArguments("02" + longitude + latitude + "bff0000000000000");
        assertInvalidArguments("02" + longitude + latitude + nan);
        assertInvalidArguments("02" + longitude + latitude + infinity);
        assertInvalidArguments("04" + longitude + latitude + longitude + outOfRange);
        assertInvalidArguments("07" + longitude + outOfRange);
        assertInvalidArguments("07" + longitude);
        assertInvalidArguments("06" + longitude + outOfRange);
        assertInvalidArguments("06" + longitude);
        // the second corner is south of the first one
        assertInvalidArguments("04" + longitude + latitude + longitude + longitude);

        String corners = "0000000000000000" + "0000000000000000" +
                         "000000000000f03f" + "0000000000000000" +
                         "0000000000000000" + "000000000000f03f";
        String corner = "0000000000000000" + "0000000000000000";
        String triangle = "03" + "0103000000" + "01000000" + "04000000" + corners + corner;
        assertInvalidArguments(triangle + "00");
        assertInvalidArguments("05" + triangle.substring(2) + "00");
        // the other byte order, which the type refuses, and one that doesn't exist
        String bigEndian = "00000003" + "00000001" + "00000004" +
                           "0000000000000000" + "0000000000000000" +
                           "3ff0000000000000" + "0000000000000000" +
                           "0000000000000000" + "3ff0000000000000" + corner;
        assertInvalidArguments("03" + "00" + bigEndian);
        assertInvalidArguments("03" + "02" + bigEndian);
        // no ring, a ring without points or with too few, and one that isn't closed
        assertInvalidArguments("03" + "0103000000" + "00000000");
        assertInvalidArguments("03" + "0103000000" + "01000000" + "00000000");
        assertInvalidArguments("03" + "0103000000" + "01000000" + "03000000" + corners);
        assertInvalidArguments("03" + "0103000000" + "01000000" + "04000000" + corners + "000000000000f03f" + "000000000000f03f");
        assertInvalidArguments("03" + "0103000000" + "01000000" + "04000000" + corners.replace("f03f", "f0ff") + corner);
    }

    private static void assertInvalidArguments(String serialized)
    {
        assertThatThrownBy(() -> GeoPredicate.deserialize(ByteBufferUtil.hexToBytes(serialized))).isInstanceOf(MarshalException.class);
    }

    @Test
    public void testOlderVersions()
    {
        RowFilter filter = filter(GeoPredicate.withinBox(point("POINT(-2 -1)"), point("POINT(2 1)")));
        for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_30 })
            assertThatThrownBy(() -> RowFilter.serializer.serialize(filter, new DataOutputBuffer(), version))
            .hasMessageContaining("GEO_WITHIN_BOX");
    }

    private static void assertSerialized(String expected, GeoPredicate predicate, String cql) throws IOException
    {
        RowFilter.Expression expression = expression(predicate);
        assertThat(expression.toCQLString(Redaction.NONE)).isEqualTo(cql);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.Expression.serializer.serialize(expression, out, VERSION);
            assertThat(ByteBufferUtil.bytesToHex(out.asNewBuffer())).isEqualTo(expected);
            assertThat(RowFilter.Expression.serializer.serializedSize(expression, VERSION)).isEqualTo(out.getLength());
        }
        RowFilter.Expression read = deserialize(expected);
        assertThat(read).isEqualTo(expression);
        assertThat(read.toCQLString(Redaction.NONE)).isEqualTo(cql);
    }

    private static RowFilter.Expression deserialize(String hex) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(ByteBufferUtil.hexToBytes(hex), false))
        {
            return RowFilter.Expression.serializer.deserialize(in, VERSION, table, IndexHints.NONE);
        }
    }

    private static RowFilter.Expression expression(GeoPredicate predicate)
    {
        return filter(predicate).expressions().get(0);
    }

    private static RowFilter filter(GeoPredicate predicate)
    {
        return filter(predicate, false);
    }

    private static RowFilter filter(GeoPredicate predicate, boolean isNegated)
    {
        RowFilter.Builder builder = new RowFilter.Builder(false, null, IndexHints.NONE);
        builder.addGeoExpression(table.getColumn(ByteBufferUtil.bytes("loc")), predicate, isNegated);
        return builder.build();
    }

    private static ByteBuffer point(String text)
    {
        return PointType.instance.fromString(text);
    }
}
