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

package org.apache.cassandra.index.sai.disk.v10.simd;

import java.lang.reflect.Method;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;

/**
 * Resolves the active {@link V10BlockKernels} implementation once at startup, falling back to
 * {@link ScalarV10BlockKernels} whenever native SIMD is disabled or unavailable.
 */
public final class V10KernelProvider
{
    private static final Logger logger = LoggerFactory.getLogger(V10KernelProvider.class);
    private static final String HIGHWAY_CLASS = "org.apache.cassandra.index.sai.disk.v10.simd.HighwayV10BlockKernels";

    private static final V10BlockKernels DETECTED = detectKernels();
    private static volatile V10BlockKernels active = DETECTED;

    private V10KernelProvider()
    {
    }

    public static V10BlockKernels kernels()
    {
        return active;
    }

    public static V10BlockKernels scalar()
    {
        return ScalarV10BlockKernels.INSTANCE;
    }

    @VisibleForTesting
    public static V10BlockKernels setOverride(V10BlockKernels override)
    {
        V10BlockKernels previous = active;
        active = override == null ? DETECTED : override;
        return previous;
    }

    @VisibleForTesting
    public static V10BlockKernels tryLoadNative(boolean enabled, String explicitPath)
    {
        if (!enabled)
            return ScalarV10BlockKernels.INSTANCE;

        try
        {
            Class<?> clazz = Class.forName(HIGHWAY_CLASS);
            Method tryLoad = clazz.getMethod("tryLoad", String.class);
            Object loaded = tryLoad.invoke(null, explicitPath);
            if (loaded instanceof V10BlockKernels)
            {
                V10BlockKernels kernels = (V10BlockKernels) loaded;
                logger.info("Loaded SAI JA native SIMD kernels: {}", kernels.name());
                return kernels;
            }
        }
        catch (ClassNotFoundException e)
        {
            logger.debug("SAI JA native Highway provider class not present, using pure-Java kernels");
        }
        catch (ReflectiveOperationException | LinkageError | RuntimeException t)
        {
            logger.info("Unable to load SAI JA native SIMD kernels ({}), falling back to pure-Java kernels",
                        t.getCause() != null ? t.getCause().toString() : t.toString());
        }
        return ScalarV10BlockKernels.INSTANCE;
    }

    private static V10BlockKernels detectKernels()
    {
        return tryLoadNative(CassandraRelevantProperties.SAI_JA_NATIVE_SIMD.getBoolean(),
                             CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PATH.getString());
    }
}
