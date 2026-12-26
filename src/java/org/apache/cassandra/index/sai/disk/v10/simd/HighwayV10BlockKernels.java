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

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.io.util.File;

/**
 * Native Google Highway JNI implementation of {@link V10BlockKernels}.
 */
public final class HighwayV10BlockKernels implements V10BlockKernels
{
    static final int REQUIRED_ABI = 1;
    static final String LIBRARY_NAME = "cassandra_sai_ja_hwy";

    private static volatile HighwayV10BlockKernels loadedInstance;
    private static volatile String loadedExplicitPath;

    private final String name;

    private HighwayV10BlockKernels(String targetName)
    {
        this.name = "highway-jni-" + targetName;
    }

    static String bundledResourceForPlatform()
    {
        String os = CassandraRelevantProperties.OS_NAME.getString().toLowerCase(Locale.ROOT);
        String arch = CassandraRelevantProperties.OS_ARCH.getString().toLowerCase(Locale.ROOT);
        String archNorm;
        if ("aarch64".equals(arch) || "arm64".equals(arch))
            archNorm = "aarch64";
        else if ("amd64".equals(arch) || "x86_64".equals(arch))
            archNorm = "x86_64";
        else
            return null;

        if (os.contains("linux"))
            return "/native/linux-" + archNorm + "/lib" + LIBRARY_NAME + ".so";
        if (os.contains("mac") || os.contains("darwin"))
            return "/native/osx-" + archNorm + "/lib" + LIBRARY_NAME + ".dylib";
        return null;
    }

    /**
     * Extracts a bundled native library for the current platform to a temporary file that stays on disk
     * until JVM shutdown so profilers (perf, async-profiler) can resolve native symbols.
     */
    static Path extractBundledLibrary(Class<?> loaderClass)
    {
        String resourcePath = bundledResourceForPlatform();
        if (resourcePath == null)
            return null;

        InputStream in = loaderClass.getResourceAsStream(resourcePath);
        if (in == null)
            return null;

        Path tempLib = null;
        try (InputStream stream = in)
        {
            String suffix = resourcePath.endsWith(".dylib") ? ".dylib" : ".so";
            tempLib = Files.createTempFile("cassandra_sai_ja_hwy_", suffix);
            Files.copy(stream, tempLib, StandardCopyOption.REPLACE_EXISTING);
            new File(tempLib).deleteOnExit();
            return tempLib.toAbsolutePath();
        }
        catch (IOException | RuntimeException ignored)
        {
            if (tempLib != null)
            {
                try
                {
                    Files.deleteIfExists(tempLib);
                }
                catch (IOException ignoredDelete)
                {
                    // Best-effort cleanup on extraction failure.
                }
            }
            return null;
        }
    }

    /**
     * Attempts to load the native Google Highway library from an explicit path (when non-empty), or from
     * {@code java.library.path} followed by a bundled platform classpath resource. Returns {@code null} when
     * unavailable, when native access is denied, or when the ABI version does not match.
     */
    public static V10BlockKernels tryLoad(String explicitPath)
    {
        boolean hasExplicit = explicitPath != null && !explicitPath.isEmpty();
        HighwayV10BlockKernels existing = loadedInstance;
        if (existing != null && (!hasExplicit || explicitPath.equals(loadedExplicitPath)))
            return existing;

        synchronized (HighwayV10BlockKernels.class)
        {
            existing = loadedInstance;
            if (existing != null && (!hasExplicit || explicitPath.equals(loadedExplicitPath)))
                return existing;

            boolean loaded = hasExplicit ? tryLoadExplicit(explicitPath) : tryLoadDefault();
            if (loaded)
            {
                try
                {
                    if (nativeSupportsAbi(REQUIRED_ABI) != 1)
                        return null;
                    String target = nativeTargetName();
                    if (target != null && !target.isEmpty())
                    {
                        loadedInstance = new HighwayV10BlockKernels(target);
                        if (hasExplicit)
                            loadedExplicitPath = explicitPath;
                        return loadedInstance;
                    }
                }
                catch (UnsatisfiedLinkError ignored)
                {
                    return null;
                }
            }
            return null;
        }
    }

    private static boolean tryLoadExplicit(String explicitPath)
    {
        try
        {
            System.load(explicitPath);
            return true;
        }
        catch (UnsatisfiedLinkError | SecurityException | IllegalCallerException ignored)
        {
            return false;
        }
    }

    private static boolean tryLoadDefault()
    {
        try
        {
            System.loadLibrary(LIBRARY_NAME);
            return true;
        }
        catch (IllegalCallerException | SecurityException denied)
        {
            // Do not retry bundled extraction once native access is denied.
            return false;
        }
        catch (UnsatisfiedLinkError ignored)
        {
            // Fall through to bundled classpath resource.
        }

        Path extracted = extractBundledLibrary(HighwayV10BlockKernels.class);
        if (extracted == null)
            return false;

        try
        {
            System.load(extracted.toString());
            return true;
        }
        catch (UnsatisfiedLinkError | SecurityException | IllegalCallerException ignored)
        {
            return false;
        }
    }

    @Override
    public String name()
    {
        return name;
    }

    @Override
    public boolean isNative()
    {
        return true;
    }

    @Override
    public void unpackBp128Delta(byte[] src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128)
    {
        if (bitWidth == 0)
        {
            checkBp128Bounds(0, 0, 0, out128.length);
            nativeUnpackBp128Delta(null, 0, 0, firstRowId, baseDelta, out128);
            return;
        }
        checkBp128Bounds(src.length, srcOff, bitWidth, out128.length);
        nativeUnpackBp128Delta(src, srcOff, bitWidth, firstRowId, baseDelta, out128);
    }

    @Override
    public void unpackBp128DeltaDirect(ByteBuffer src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128)
    {
        if (bitWidth == 0)
        {
            checkBp128Bounds(0, 0, 0, out128.length);
            nativeUnpackBp128Delta(null, 0, 0, firstRowId, baseDelta, out128);
            return;
        }
        if (src.isDirect())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            nativeUnpackBp128DeltaDirect(src, srcOff, bitWidth, firstRowId, baseDelta, out128);
        }
        else if (src.hasArray())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            int off = src.arrayOffset() + srcOff;
            byte[] arr = src.array();
            checkBp128Bounds(arr.length, off, bitWidth, out128.length);
            nativeUnpackBp128Delta(arr, off, bitWidth, firstRowId, baseDelta, out128);
        }
        else
        {
            ScalarV10BlockKernels.INSTANCE.unpackBp128DeltaDirect(src, srcOff, bitWidth, firstRowId, baseDelta, out128);
        }
    }

    @Override
    public void unpackBp128(byte[] src, int srcOff, int bitWidth, int baseVal, int[] out128)
    {
        if (bitWidth == 0)
        {
            checkBp128Bounds(0, 0, 0, out128.length);
            nativeUnpackBp128(null, 0, 0, baseVal, out128);
            return;
        }
        checkBp128Bounds(src.length, srcOff, bitWidth, out128.length);
        nativeUnpackBp128(src, srcOff, bitWidth, baseVal, out128);
    }

    @Override
    public void unpackBp128Direct(ByteBuffer src, int srcOff, int bitWidth, int baseVal, int[] out128)
    {
        if (bitWidth == 0)
        {
            checkBp128Bounds(0, 0, 0, out128.length);
            nativeUnpackBp128(null, 0, 0, baseVal, out128);
            return;
        }
        if (src.isDirect())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            nativeUnpackBp128Direct(src, srcOff, bitWidth, baseVal, out128);
        }
        else if (src.hasArray())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            int off = src.arrayOffset() + srcOff;
            byte[] arr = src.array();
            checkBp128Bounds(arr.length, off, bitWidth, out128.length);
            nativeUnpackBp128(arr, off, bitWidth, baseVal, out128);
        }
        else
        {
            ScalarV10BlockKernels.INSTANCE.unpackBp128Direct(src, srcOff, bitWidth, baseVal, out128);
        }
    }

    private static void checkBp128Bounds(int srcLen, int srcOff, int bitWidth, int outLen)
    {
        if (bitWidth < 0 || bitWidth > 32)
            throw new IllegalArgumentException("Invalid BP128 bitWidth: " + bitWidth);
        if (outLen < BP128_BLOCK_SIZE)
            throw new ArrayIndexOutOfBoundsException("out128 length < 128");
        if (bitWidth > 0 && (srcOff < 0 || srcOff > srcLen - (bitWidth * 16)))
            throw new ArrayIndexOutOfBoundsException("BP128 src bounds exceeded");
    }

    private static native int nativeSupportsAbi(int abi);

    private static native String nativeTargetName();

    private static native void nativeUnpackBp128(byte[] src, int srcOff, int bitWidth, int baseVal, int[] out128);

    private static native void nativeUnpackBp128Direct(ByteBuffer src, int srcOff, int bitWidth, int baseVal, int[] out128);

    private static native void nativeUnpackBp128Delta(byte[] src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128);

    private static native void nativeUnpackBp128DeltaDirect(ByteBuffer src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128);
}
