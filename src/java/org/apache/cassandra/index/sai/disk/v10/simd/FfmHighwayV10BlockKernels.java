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

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.ref.Reference;
import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.memory.MemoryUtil;

/**
 * JDK 22+ Panama FFM ({@code Linker.Option.critical(true)}) implementation of {@link V10BlockKernels}
 * calling the C ABI symbols exported by {@code libcassandra_sai_ja_hwy}.
 * <p>
 * Compiles on JDK 11 without compile-time references to {@code java.lang.foreign}. On JDK 22+, each composed
 * downcall {@link MethodHandle} is stored in a {@code static final} holder field and invoked via {@code invokeExact}
 * so C2 treats the target as constant and scalar-replaces transient heap {@code MemorySegment.ofArray} wrappers.
 */
public final class FfmHighwayV10BlockKernels implements V10BlockKernels
{
    private static final Logger logger = LoggerFactory.getLogger(FfmHighwayV10BlockKernels.class);

    private static volatile FfmHighwayV10BlockKernels loadedInstance;
    private static volatile String loadedExplicitPath;
    private static volatile MethodHandle[] stagedHandles;

    private final String name;

    private FfmHighwayV10BlockKernels(String targetName)
    {
        this.name = "highway-ffm-" + targetName;
    }

    /**
     * Static final holder initialized once on first successful FFM bind so C2 treats every
     * downcall {@link MethodHandle} as a compile-time constant at {@code invokeExact} call sites.
     */
    private static final class BoundHandles
    {
        static final MethodHandle UNPACK_BP128 = stagedHandles[0];
        static final MethodHandle UNPACK_BP128_DIRECT = stagedHandles[1];
        static final MethodHandle UNPACK_BP128_ADDR = stagedHandles[2];
        static final MethodHandle UNPACK_BP128_DELTA = stagedHandles[3];
        static final MethodHandle UNPACK_BP128_DELTA_DIRECT = stagedHandles[4];
        static final MethodHandle UNPACK_BP128_DELTA_ADDR = stagedHandles[5];
        static final boolean DIRECT_ADDRESS_AVAILABLE = checkDirectAddressAvailable();
    }

    private static boolean checkDirectAddressAvailable()
    {
        try
        {
            // MemoryUtil's static initializer invokes FileUtils.clean, which needs jdk.internal.ref.Cleaner exported;
            // check it first so standalone runs without --add-exports java.base/jdk.internal.ref do not fail MemoryUtil init.
            Class<?> cleaner = Class.forName("jdk.internal.ref.Cleaner");
            MethodHandles.lookup().unreflect(cleaner.getMethod("clean"));
            ByteBuffer buf = ByteBuffer.allocateDirect(1);
            return MemoryUtil.isDirectOrReadOnlyDirect(buf) && MemoryUtil.getDirectAddress(buf) != 0L;
        }
        catch (ReflectiveOperationException | LinkageError | RuntimeException ignored)
        {
            return false;
        }
    }

    /**
     * Attempts to bind the native Google Highway C symbols via Panama FFM {@code Linker.Option.critical(true)}.
     * Returns {@code null} on JDK 11-21, when native access is denied, when the library cannot be loaded, or
     * when the loaded library does not support {@link HighwayV10BlockKernels#REQUIRED_ABI}.
     */
    public static V10BlockKernels tryLoad(String explicitPath)
    {
        if (Runtime.version().feature() < 22)
            return null;

        boolean hasExplicit = explicitPath != null && !explicitPath.isEmpty();
        FfmHighwayV10BlockKernels existing = loadedInstance;
        if (existing != null && (!hasExplicit || explicitPath.equals(loadedExplicitPath)))
            return existing;

        synchronized (FfmHighwayV10BlockKernels.class)
        {
            existing = loadedInstance;
            if (existing != null && (!hasExplicit || explicitPath.equals(loadedExplicitPath)))
                return existing;

            if (existing != null)
                return null;

            try
            {
                return bindFfm(explicitPath, hasExplicit);
            }
            catch (Throwable t)
            {
                stagedHandles = null;
                Throwable cause = t instanceof InvocationTargetException && t.getCause() != null ? t.getCause() : t;
                if (cause instanceof IllegalCallerException)
                {
                    logger.info("SAI JA Panama FFM native access denied ({}); pass --enable-native-access=ALL-UNNAMED to enable FFM",
                                cause.getMessage());
                }
                else
                {
                    logger.debug("SAI JA Panama FFM provider unavailable ({})", cause.toString());
                }
                return null;
            }
        }
    }

    private static FfmHighwayV10BlockKernels bindFfm(String explicitPath, boolean hasExplicit) throws Throwable
    {
        Class<?> linkerClass = Class.forName("java.lang.foreign.Linker");
        Class<?> linkerOptionClass = Class.forName("java.lang.foreign.Linker$Option");
        Class<?> arenaClass = Class.forName("java.lang.foreign.Arena");
        Class<?> lookupClass = Class.forName("java.lang.foreign.SymbolLookup");
        Class<?> segmentClass = Class.forName("java.lang.foreign.MemorySegment");
        Class<?> layoutClass = Class.forName("java.lang.foreign.MemoryLayout");
        Class<?> valueLayoutClass = Class.forName("java.lang.foreign.ValueLayout");
        Class<?> descriptorClass = Class.forName("java.lang.foreign.FunctionDescriptor");

        Object linker = linkerClass.getMethod("nativeLinker").invoke(null);
        Object globalArena = arenaClass.getMethod("global").invoke(null);
        Object criticalOpt = linkerOptionClass.getMethod("critical", boolean.class).invoke(null, Boolean.TRUE);
        Object criticalOpts = Array.newInstance(linkerOptionClass, 1);
        Array.set(criticalOpts, 0, criticalOpt);
        Object emptyOpts = Array.newInstance(linkerOptionClass, 0);

        Object symbolLookup = loadSymbolLookup(lookupClass, arenaClass, globalArena, explicitPath, hasExplicit);
        if (symbolLookup == null)
            return null;

        Object addressLayout = valueLayoutClass.getField("ADDRESS").get(null);
        Object intLayout = valueLayoutClass.getField("JAVA_INT").get(null);
        Object longLayout = valueLayoutClass.getField("JAVA_LONG").get(null);

        Method findSymbol = lookupClass.getMethod("find", String.class);
        Method descOf = descriptorClass.getMethod("of", layoutClass, Array.newInstance(layoutClass, 0).getClass());
        Method descOfVoid = descriptorClass.getMethod("ofVoid", Array.newInstance(layoutClass, 0).getClass());
        Method downcall = linkerClass.getMethod("downcallHandle", segmentClass, descriptorClass, criticalOpts.getClass());

        // Verify ABI compatibility before binding kernels.
        MethodHandle abiMh = bindRet(findSymbol, symbolLookup, downcall, linker, descOf, layoutClass, emptyOpts,
                                     "sai_ja_hwy_supports_abi", intLayout, intLayout);
        int abiSupported = (int) abiMh.invokeExact(HighwayV10BlockKernels.REQUIRED_ABI);
        if (abiSupported != 1)
        {
            logger.warn("Loaded SAI JA Highway library does not support required ABI {}", HighwayV10BlockKernels.REQUIRED_ABI);
            return null;
        }

        // Read active Highway target name once via a standard downcall.
        Object targetSym = requireSymbol(findSymbol, symbolLookup, "sai_ja_hwy_target_name");
        Object targetDesc = descOf.invoke(null, addressLayout, makeLayoutArray(layoutClass));
        MethodHandle targetNameMh = (MethodHandle) downcall.invoke(linker, targetSym, targetDesc, emptyOpts);
        Object cStrSeg = targetNameMh.invoke();
        Object boundedSeg = segmentClass.getMethod("reinterpret", long.class).invoke(cStrSeg, Long.valueOf(Long.MAX_VALUE));
        String targetName = (String) segmentClass.getMethod("getString", long.class).invoke(boundedSeg, Long.valueOf(0L));
        if (targetName == null || targetName.isEmpty())
            return null;

        // Lookup MemorySegment.ofArray / ofBuffer adapters once.
        MethodHandles.Lookup pub = MethodHandles.publicLookup();
        MethodHandle ofByteArr = pub.findStatic(segmentClass, "ofArray", MethodType.methodType(segmentClass, byte[].class));
        MethodHandle ofIntArr = pub.findStatic(segmentClass, "ofArray", MethodType.methodType(segmentClass, int[].class));
        MethodHandle ofByteBuf = pub.findStatic(segmentClass, "ofBuffer", MethodType.methodType(segmentClass, Buffer.class))
                                    .asType(MethodType.methodType(segmentClass, ByteBuffer.class));

        MethodHandle[] handles = new MethodHandle[6];

        // 0, 1, 2: unpack_bp128 (heap byte[], ByteBuffer fallback, raw direct address / bw==0)
        MethodHandle rawUnpack = bindVoid(findSymbol, symbolLookup, downcall, linker, descOfVoid, layoutClass, criticalOpts,
                                          "sai_ja_hwy_unpack_bp128",
                                          addressLayout, intLayout, intLayout, intLayout, addressLayout);
        handles[0] = MethodHandles.filterArguments(rawUnpack, 0, ofByteArr, null, null, null, ofIntArr);
        handles[1] = MethodHandles.filterArguments(rawUnpack, 0, ofByteBuf, null, null, null, ofIntArr);
        MethodHandle rawUnpackAddr = bindVoid(findSymbol, symbolLookup, downcall, linker, descOfVoid, layoutClass, criticalOpts,
                                              "sai_ja_hwy_unpack_bp128_addr",
                                              longLayout, intLayout, intLayout, addressLayout);
        handles[2] = MethodHandles.filterArguments(rawUnpackAddr, 3, ofIntArr);

        // 3, 4, 5: unpack_bp128_delta (heap byte[], ByteBuffer fallback, raw direct address / bw==0)
        MethodHandle rawUnpackDelta = bindVoid(findSymbol, symbolLookup, downcall, linker, descOfVoid, layoutClass, criticalOpts,
                                               "sai_ja_hwy_unpack_bp128_delta",
                                               addressLayout, intLayout, intLayout, intLayout, intLayout, addressLayout);
        handles[3] = MethodHandles.filterArguments(rawUnpackDelta, 0, ofByteArr, null, null, null, null, ofIntArr);
        handles[4] = MethodHandles.filterArguments(rawUnpackDelta, 0, ofByteBuf, null, null, null, null, ofIntArr);
        MethodHandle rawUnpackDeltaAddr = bindVoid(findSymbol, symbolLookup, downcall, linker, descOfVoid, layoutClass, criticalOpts,
                                                   "sai_ja_hwy_unpack_bp128_delta_addr",
                                                   longLayout, intLayout, intLayout, intLayout, addressLayout);
        handles[5] = MethodHandles.filterArguments(rawUnpackDeltaAddr, 4, ofIntArr);

        stagedHandles = handles;
        if (BoundHandles.UNPACK_BP128 == null)
            return null;
        stagedHandles = null;

        FfmHighwayV10BlockKernels instance = new FfmHighwayV10BlockKernels(targetName);
        loadedInstance = instance;
        if (hasExplicit)
            loadedExplicitPath = explicitPath;
        return instance;
    }

    private static Object loadSymbolLookup(Class<?> lookupClass,
                                           Class<?> arenaClass,
                                           Object globalArena,
                                           String explicitPath,
                                           boolean hasExplicit) throws Throwable
    {
        Method byPath = lookupClass.getMethod("libraryLookup", Path.class, arenaClass);
        if (hasExplicit)
            return byPath.invoke(null, Path.of(explicitPath), globalArena);

        // Try the OS dynamic loader first, stopping immediately on native access denial.
        try
        {
            Method byName = lookupClass.getMethod("libraryLookup", String.class, arenaClass);
            return byName.invoke(null, System.mapLibraryName(HighwayV10BlockKernels.LIBRARY_NAME), globalArena);
        }
        catch (InvocationTargetException e)
        {
            Throwable cause = e.getCause();
            if (cause instanceof IllegalCallerException || cause instanceof SecurityException)
                throw cause;
        }

        // Fall back to the platform-specific bundled classpath resource.
        Path extracted = HighwayV10BlockKernels.extractBundledLibrary(FfmHighwayV10BlockKernels.class);
        if (extracted == null)
            return null;
        return byPath.invoke(null, extracted, globalArena);
    }

    private static Object requireSymbol(Method findSymbol, Object symbolLookup, String name) throws Throwable
    {
        Optional<?> opt = (Optional<?>) findSymbol.invoke(symbolLookup, name);
        if (!opt.isPresent())
            throw new UnsatisfiedLinkError("Missing symbol: " + name);
        return opt.get();
    }

    private static Object makeLayoutArray(Class<?> layoutClass, Object... layouts)
    {
        Object arr = Array.newInstance(layoutClass, layouts.length);
        for (int i = 0; i < layouts.length; i++)
            Array.set(arr, i, layouts[i]);
        return arr;
    }

    private static MethodHandle bindVoid(Method findSymbol, Object symbolLookup, Method downcall, Object linker,
                                         Method descOfVoid, Class<?> layoutClass, Object criticalOpts,
                                         String name, Object... argLayouts) throws Throwable
    {
        Object sym = requireSymbol(findSymbol, symbolLookup, name);
        Object desc = descOfVoid.invoke(null, makeLayoutArray(layoutClass, argLayouts));
        return (MethodHandle) downcall.invoke(linker, sym, desc, criticalOpts);
    }

    private static MethodHandle bindRet(Method findSymbol, Object symbolLookup, Method downcall, Object linker,
                                        Method descOf, Class<?> layoutClass, Object criticalOpts,
                                        String name, Object retLayout, Object... argLayouts) throws Throwable
    {
        Object sym = requireSymbol(findSymbol, symbolLookup, name);
        Object desc = descOf.invoke(null, retLayout, makeLayoutArray(layoutClass, argLayouts));
        return (MethodHandle) downcall.invoke(linker, sym, desc, criticalOpts);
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
            try
            {
                BoundHandles.UNPACK_BP128_DELTA_ADDR.invokeExact(0L, 0, firstRowId, baseDelta, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
            return;
        }
        checkBp128Bounds(src.length, srcOff, bitWidth, out128.length);
        try
        {
            BoundHandles.UNPACK_BP128_DELTA.invokeExact(src, srcOff, bitWidth, firstRowId, baseDelta, out128);
        }
        catch (Throwable t)
        {
            throw sneakyThrow(t);
        }
    }

    @Override
    public void unpackBp128DeltaDirect(ByteBuffer src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128)
    {
        if (bitWidth == 0)
        {
            checkBp128Bounds(0, 0, 0, out128.length);
            try
            {
                BoundHandles.UNPACK_BP128_DELTA_ADDR.invokeExact(0L, 0, firstRowId, baseDelta, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
            return;
        }
        if (BoundHandles.DIRECT_ADDRESS_AVAILABLE && MemoryUtil.isDirectOrReadOnlyDirect(src))
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            long addr = MemoryUtil.getDirectAddress(src) + srcOff;
            try
            {
                BoundHandles.UNPACK_BP128_DELTA_ADDR.invokeExact(addr, bitWidth, firstRowId, baseDelta, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
            finally
            {
                Reference.reachabilityFence(src);
            }
        }
        else if (src.isDirect())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            ByteBuffer full = fullBuffer(src);
            try
            {
                BoundHandles.UNPACK_BP128_DELTA_DIRECT.invokeExact(full, srcOff, bitWidth, firstRowId, baseDelta, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
        }
        else if (src.hasArray())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            int off = src.arrayOffset() + srcOff;
            byte[] arr = src.array();
            checkBp128Bounds(arr.length, off, bitWidth, out128.length);
            try
            {
                BoundHandles.UNPACK_BP128_DELTA.invokeExact(arr, off, bitWidth, firstRowId, baseDelta, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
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
            try
            {
                BoundHandles.UNPACK_BP128_ADDR.invokeExact(0L, 0, baseVal, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
            return;
        }
        checkBp128Bounds(src.length, srcOff, bitWidth, out128.length);
        try
        {
            BoundHandles.UNPACK_BP128.invokeExact(src, srcOff, bitWidth, baseVal, out128);
        }
        catch (Throwable t)
        {
            throw sneakyThrow(t);
        }
    }

    @Override
    public void unpackBp128Direct(ByteBuffer src, int srcOff, int bitWidth, int baseVal, int[] out128)
    {
        if (bitWidth == 0)
        {
            checkBp128Bounds(0, 0, 0, out128.length);
            try
            {
                BoundHandles.UNPACK_BP128_ADDR.invokeExact(0L, 0, baseVal, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
            return;
        }
        if (BoundHandles.DIRECT_ADDRESS_AVAILABLE && MemoryUtil.isDirectOrReadOnlyDirect(src))
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            long addr = MemoryUtil.getDirectAddress(src) + srcOff;
            try
            {
                BoundHandles.UNPACK_BP128_ADDR.invokeExact(addr, bitWidth, baseVal, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
            finally
            {
                Reference.reachabilityFence(src);
            }
        }
        else if (src.isDirect())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            ByteBuffer full = fullBuffer(src);
            try
            {
                BoundHandles.UNPACK_BP128_DIRECT.invokeExact(full, srcOff, bitWidth, baseVal, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
        }
        else if (src.hasArray())
        {
            checkBp128Bounds(src.limit(), srcOff, bitWidth, out128.length);
            int off = src.arrayOffset() + srcOff;
            byte[] arr = src.array();
            checkBp128Bounds(arr.length, off, bitWidth, out128.length);
            try
            {
                BoundHandles.UNPACK_BP128.invokeExact(arr, off, bitWidth, baseVal, out128);
            }
            catch (Throwable t)
            {
                throw sneakyThrow(t);
            }
        }
        else
        {
            ScalarV10BlockKernels.INSTANCE.unpackBp128Direct(src, srcOff, bitWidth, baseVal, out128);
        }
    }

    private static ByteBuffer fullBuffer(ByteBuffer src)
    {
        if (src.position() == 0)
            return src;
        ByteBuffer dup = src.duplicate();
        dup.position(0);
        return dup;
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

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> RuntimeException sneakyThrow(Throwable t) throws E
    {
        throw (E) t;
    }
}
