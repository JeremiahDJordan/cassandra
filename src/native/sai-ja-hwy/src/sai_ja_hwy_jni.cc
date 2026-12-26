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

#include <jni.h>

#include <cstdint>

#include "sai_ja_hwy_kernels.h"

#define SAI_JNI_EXPORT __attribute__((visibility("default"))) JNIEXPORT

extern "C"
{

SAI_JNI_EXPORT jint JNICALL
Java_org_apache_cassandra_index_sai_disk_v10_simd_HighwayV10BlockKernels_nativeSupportsAbi(
    JNIEnv*, jclass, jint abi)
{
    return abi == 1 ? 1 : 0;
}

SAI_JNI_EXPORT jstring JNICALL
Java_org_apache_cassandra_index_sai_disk_v10_simd_HighwayV10BlockKernels_nativeTargetName(
    JNIEnv* env, jclass)
{
    return env->NewStringUTF(cassandra::sai::v10::TargetName());
}

SAI_JNI_EXPORT void JNICALL
Java_org_apache_cassandra_index_sai_disk_v10_simd_HighwayV10BlockKernels_nativeUnpackBp128(
    JNIEnv* env, jclass, jbyteArray src, jint srcOff, jint bitWidth, jint baseVal, jintArray out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    alignas(64) int32_t outBuf[128];
    if (bitWidth == 0)
    {
        cassandra::sai::v10::UnpackBp128(nullptr, 0, baseVal, outBuf);
    }
    else
    {
        if (src == nullptr)
            return;
        alignas(64) uint8_t srcBuf[512];
        env->GetByteArrayRegion(src, srcOff, bitWidth * 16, reinterpret_cast<jbyte*>(srcBuf));
        cassandra::sai::v10::UnpackBp128(srcBuf, bitWidth, baseVal, outBuf);
    }
    env->SetIntArrayRegion(out128, 0, 128, reinterpret_cast<const jint*>(outBuf));
}

SAI_JNI_EXPORT void JNICALL
Java_org_apache_cassandra_index_sai_disk_v10_simd_HighwayV10BlockKernels_nativeUnpackBp128Direct(
    JNIEnv* env, jclass, jobject src, jint srcOff, jint bitWidth, jint baseVal, jintArray out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    const uint8_t* srcPtr = nullptr;
    if (bitWidth > 0)
    {
        if (src == nullptr)
            return;
        const auto* basePtr = static_cast<const uint8_t*>(env->GetDirectBufferAddress(src));
        if (basePtr == nullptr)
            return;
        srcPtr = basePtr + srcOff;
    }
    alignas(64) int32_t outBuf[128];
    cassandra::sai::v10::UnpackBp128(srcPtr, bitWidth, baseVal, outBuf);
    env->SetIntArrayRegion(out128, 0, 128, reinterpret_cast<const jint*>(outBuf));
}

SAI_JNI_EXPORT void JNICALL
Java_org_apache_cassandra_index_sai_disk_v10_simd_HighwayV10BlockKernels_nativeUnpackBp128Delta(
    JNIEnv* env, jclass, jbyteArray src, jint srcOff, jint bitWidth, jint firstRowId, jint baseDelta, jintArray out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    alignas(64) int32_t outBuf[128];
    if (bitWidth == 0)
    {
        cassandra::sai::v10::UnpackBp128Delta(nullptr, 0, firstRowId, baseDelta, outBuf);
    }
    else
    {
        if (src == nullptr)
            return;
        alignas(64) uint8_t srcBuf[512];
        env->GetByteArrayRegion(src, srcOff, bitWidth * 16, reinterpret_cast<jbyte*>(srcBuf));
        cassandra::sai::v10::UnpackBp128Delta(srcBuf, bitWidth, firstRowId, baseDelta, outBuf);
    }
    env->SetIntArrayRegion(out128, 0, 128, reinterpret_cast<const jint*>(outBuf));
}

SAI_JNI_EXPORT void JNICALL
Java_org_apache_cassandra_index_sai_disk_v10_simd_HighwayV10BlockKernels_nativeUnpackBp128DeltaDirect(
    JNIEnv* env, jclass, jobject src, jint srcOff, jint bitWidth, jint firstRowId, jint baseDelta, jintArray out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    const uint8_t* srcPtr = nullptr;
    if (bitWidth > 0)
    {
        if (src == nullptr)
            return;
        const auto* basePtr = static_cast<const uint8_t*>(env->GetDirectBufferAddress(src));
        if (basePtr == nullptr)
            return;
        srcPtr = basePtr + srcOff;
    }
    alignas(64) int32_t outBuf[128];
    cassandra::sai::v10::UnpackBp128Delta(srcPtr, bitWidth, firstRowId, baseDelta, outBuf);
    env->SetIntArrayRegion(out128, 0, 128, reinterpret_cast<const jint*>(outBuf));
}

}  // extern "C"
