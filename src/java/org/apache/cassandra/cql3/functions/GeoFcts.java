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

package org.apache.cassandra.cql3.functions;

import java.nio.ByteBuffer;

import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.geo.GeoUtils;
import org.apache.cassandra.transport.ProtocolVersion;

/**
 * Native functions on {@link PointType} values.
 */
public final class GeoFcts
{
    private GeoFcts()
    {
    }

    public static void addFunctionsTo(NativeFunctions functions)
    {
        functions.add(new GeoPointFct());
        functions.add(new GeoDistanceFct());
    }

    public static boolean isAnyIn(Iterable<Function> functions)
    {
        for (Function function : functions)
        {
            if (function instanceof GeoPointFct || function instanceof GeoDistanceFct)
                return true;
        }
        return false;
    }

    /**
     * Makes a point from a longitude and a latitude, for clients that don't know the type.
     */
    private static final class GeoPointFct extends NativeScalarFunction
    {
        private GeoPointFct()
        {
            super("geo_point", PointType.instance, DoubleType.instance, DoubleType.instance);
        }

        @Override
        public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
        {
            if (arguments.containsNulls())
                return null;

            double longitude = arguments.getAsDouble(0);
            double latitude = arguments.getAsDouble(1);
            if (!GeoUtils.isValid(longitude, latitude))
                throw new InvalidRequestException(String.format("geo_point needs a longitude between -180 and 180 degrees and a " +
                                                                "latitude between -90 and 90, got longitude %s and latitude %s",
                                                                longitude, latitude));
            return GeoUtils.toPoint(longitude, latitude);
        }
    }

    /**
     * The distance in meters between two points, or null if one of them isn't a place on the earth.
     */
    private static final class GeoDistanceFct extends NativeScalarFunction
    {
        private GeoDistanceFct()
        {
            super("geo_distance", DoubleType.instance, PointType.instance, PointType.instance);
        }

        @Override
        public Arguments newArguments(ProtocolVersion version)
        {
            return FunctionArguments.newNoopInstance(version, 2);
        }

        @Override
        public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
        {
            ByteBuffer point1 = arguments.get(0);
            ByteBuffer point2 = arguments.get(1);
            if (point1 == null || !point1.hasRemaining() || point2 == null || !point2.hasRemaining())
                return null;

            double longitude1 = GeoUtils.longitude(point1);
            double latitude1 = GeoUtils.latitude(point1);
            double longitude2 = GeoUtils.longitude(point2);
            double latitude2 = GeoUtils.latitude(point2);
            if (!GeoUtils.isValid(longitude1, latitude1) || !GeoUtils.isValid(longitude2, latitude2))
                return null;
            return DoubleType.instance.decompose(GeoUtils.distance(longitude1, latitude1, longitude2, latitude2));
        }
    }
}
