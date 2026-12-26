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

#include <cstdint>

#include "sai_ja_hwy_kernels.h"

#define SAI_C_EXPORT __attribute__((visibility("default")))

extern "C"
{

// Stable ABI contract returning 1 when this shared library implements the requested ABI version.
SAI_C_EXPORT int32_t sai_ja_hwy_supports_abi(int32_t abi)
{
    return abi == 1 ? 1 : 0;
}

SAI_C_EXPORT const char* sai_ja_hwy_target_name(void)
{
    return cassandra::sai::v10::TargetName();
}

SAI_C_EXPORT void sai_ja_hwy_unpack_bp128(const uint8_t* src,
                                          int32_t srcOff,
                                          int32_t bitWidth,
                                          int32_t baseVal,
                                          int32_t* out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    if (bitWidth > 0 && src == nullptr)
        return;
    const uint8_t* ptr = bitWidth == 0 ? nullptr : (src + srcOff);
    cassandra::sai::v10::UnpackBp128(ptr, bitWidth, baseVal, out128);
}

SAI_C_EXPORT void sai_ja_hwy_unpack_bp128_addr(int64_t srcAddr,
                                               int32_t bitWidth,
                                               int32_t baseVal,
                                               int32_t* out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    if (bitWidth > 0 && srcAddr == 0)
        return;
    const uint8_t* ptr = bitWidth == 0
                         ? nullptr
                         : reinterpret_cast<const uint8_t*>(static_cast<uintptr_t>(srcAddr));
    cassandra::sai::v10::UnpackBp128(ptr, bitWidth, baseVal, out128);
}

SAI_C_EXPORT void sai_ja_hwy_unpack_bp128_delta(const uint8_t* src,
                                                int32_t srcOff,
                                                int32_t bitWidth,
                                                int32_t firstRowId,
                                                int32_t baseDelta,
                                                int32_t* out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    if (bitWidth > 0 && src == nullptr)
        return;
    const uint8_t* ptr = bitWidth == 0 ? nullptr : (src + srcOff);
    cassandra::sai::v10::UnpackBp128Delta(ptr, bitWidth, firstRowId, baseDelta, out128);
}

SAI_C_EXPORT void sai_ja_hwy_unpack_bp128_delta_addr(int64_t srcAddr,
                                                     int32_t bitWidth,
                                                     int32_t firstRowId,
                                                     int32_t baseDelta,
                                                     int32_t* out128)
{
    if (bitWidth < 0 || bitWidth > 32 || out128 == nullptr)
        return;
    if (bitWidth > 0 && srcAddr == 0)
        return;
    const uint8_t* ptr = bitWidth == 0
                         ? nullptr
                         : reinterpret_cast<const uint8_t*>(static_cast<uintptr_t>(srcAddr));
    cassandra::sai::v10::UnpackBp128Delta(ptr, bitWidth, firstRowId, baseDelta, out128);
}

}  // extern "C"
