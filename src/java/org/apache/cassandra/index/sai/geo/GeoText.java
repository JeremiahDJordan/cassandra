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

package org.apache.cassandra.index.sai.geo;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Places in a text column, such as {@code 52.37,4.9} with the latitude first. An index with the option
 * {@link #GEO_FORMAT} declares them, and indexes them as {@link PointType} values. Any other text is no place. It can be
 * written, isn't indexed, and matches no condition on a place.
 */
public final class GeoText
{
    public static final String GEO_FORMAT = "geo_format";
    public static final String LAT_LON = "lat_lon";

    /** Of a place in bytes, so that a long text isn't searched for one. */
    private static final int MAX_LENGTH = 100;
    private static final String NUMBER = " *([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?) *";
    private static final Pattern PLACE = Pattern.compile(NUMBER + ',' + NUMBER);

    private GeoText()
    {
    }

    public static boolean isText(AbstractType<?> type)
    {
        return type instanceof UTF8Type || type instanceof AsciiType;
    }

    /**
     * Whether an index with the given options has the places of a text column.
     */
    public static boolean hasPlaces(Map<String, String> indexOptions)
    {
        return indexOptions.containsKey(GEO_FORMAT);
    }

    /**
     * Whether an index declares that the given column is a text with places.
     */
    public static boolean hasPlaces(TableMetadata table, ColumnMetadata column)
    {
        if (!isText(column.type.unwrap()))
            return false;
        for (IndexMetadata index : table.indexes)
        {
            if (StorageAttachedIndex.class.getName().equals(index.getIndexClassName()) && hasPlaces(index.options)
                && TargetParser.parse(table, index).left.name.equals(column.name))
                return true;
        }
        return false;
    }

    /**
     * @return the {@link PointType} value of the place, or {@code null} if the text isn't one on the earth
     */
    @Nullable
    public static ByteBuffer toPoint(ByteBuffer text)
    {
        if (text.remaining() > MAX_LENGTH)
            return null;
        // the bytes of other characters match nothing
        Matcher place = PLACE.matcher(new String(ByteBufferUtil.getArray(text), StandardCharsets.ISO_8859_1));
        if (!place.matches())
            return null;
        double latitude = Double.parseDouble(place.group(1));
        double longitude = Double.parseDouble(place.group(2));
        return GeoUtils.isValid(longitude, latitude) ? GeoUtils.toPoint(longitude, latitude) : null;
    }
}
