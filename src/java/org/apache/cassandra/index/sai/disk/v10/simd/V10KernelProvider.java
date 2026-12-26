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
import java.util.Locale;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;

/**
 * Resolves the active {@link V10BlockKernels} implementation once at startup.
 * <p>
 * In {@code auto} mode (the default), prefers JDK 22+ Panama FFM ({@code Linker.Option.critical(true)})
 * over JNI, falling back to {@link ScalarV10BlockKernels} when native SIMD is disabled, native access is
 * denied, or the shared library is unavailable.
 */
public final class V10KernelProvider
{
    public static final String PROVIDER_AUTO = "auto";
    public static final String PROVIDER_FFM = "ffm";
    public static final String PROVIDER_JNI = "jni";
    public static final String PROVIDER_SCALAR = "scalar";

    private static final Logger logger = LoggerFactory.getLogger(V10KernelProvider.class);
    private static final String FFM_HIGHWAY_CLASS = "org.apache.cassandra.index.sai.disk.v10.simd.FfmHighwayV10BlockKernels";
    private static final String JNI_HIGHWAY_CLASS = "org.apache.cassandra.index.sai.disk.v10.simd.HighwayV10BlockKernels";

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
        return tryLoadNative(enabled, explicitPath, PROVIDER_AUTO);
    }

    @VisibleForTesting
    public static V10BlockKernels tryLoadNative(boolean enabled, String explicitPath, String provider)
    {
        String mode = provider == null || provider.isEmpty() ? PROVIDER_AUTO : provider.trim().toLowerCase(Locale.ROOT);
        if (!enabled || PROVIDER_SCALAR.equals(mode))
            return ScalarV10BlockKernels.INSTANCE;

        if (PROVIDER_AUTO.equals(mode) || PROVIDER_FFM.equals(mode))
        {
            V10BlockKernels ffm = tryLoadProviderClass(FFM_HIGHWAY_CLASS, explicitPath);
            if (ffm != null)
                return ffm;
            if (PROVIDER_FFM.equals(mode))
                return ScalarV10BlockKernels.INSTANCE;
        }

        if (PROVIDER_AUTO.equals(mode) || PROVIDER_JNI.equals(mode))
        {
            V10BlockKernels jni = tryLoadProviderClass(JNI_HIGHWAY_CLASS, explicitPath);
            if (jni != null)
                return jni;
            return ScalarV10BlockKernels.INSTANCE;
        }

        logger.warn("Unrecognized SAI JA SIMD provider '{}', falling back to pure-Java kernels", provider);
        return ScalarV10BlockKernels.INSTANCE;
    }

    private static V10BlockKernels tryLoadProviderClass(String className, String explicitPath)
    {
        try
        {
            Class<?> clazz = Class.forName(className);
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
            logger.debug("SAI JA native provider class {} not present", className);
        }
        catch (ReflectiveOperationException | LinkageError | RuntimeException t)
        {
            logger.info("Unable to load SAI JA native SIMD provider {} ({}), falling back",
                        className, t.getCause() != null ? t.getCause().toString() : t.toString());
        }
        return null;
    }

    private static V10BlockKernels detectKernels()
    {
        return tryLoadNative(CassandraRelevantProperties.SAI_JA_NATIVE_SIMD.getBoolean(),
                             CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PATH.getString(),
                             CassandraRelevantProperties.SAI_JA_NATIVE_SIMD_PROVIDER.getString());
    }
}
