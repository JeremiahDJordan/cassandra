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

#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "sai_ja_hwy_kernels-inl.h"
#include "hwy/foreach_target.h"  // IWYU pragma: keep
#include "hwy/highway.h"
#include "sai_ja_hwy_kernels-inl.h"
#include "sai_ja_hwy_kernels.h"

#if HWY_ONCE
namespace cassandra
{
namespace sai
{
namespace v10
{

HWY_EXPORT(TargetNameImpl);
HWY_EXPORT(UnpackBp128Impl);
HWY_EXPORT(UnpackBp128DeltaImpl);

const char* TargetName()
{
    return HWY_DYNAMIC_DISPATCH(TargetNameImpl)();
}

void UnpackBp128(const uint8_t* src, int32_t bitWidth, int32_t baseVal, int32_t* out128)
{
    HWY_DYNAMIC_DISPATCH(UnpackBp128Impl)(src, bitWidth, baseVal, out128);
}

void UnpackBp128Delta(const uint8_t* src, int32_t bitWidth, int32_t firstRowId, int32_t baseDelta, int32_t* out128)
{
    HWY_DYNAMIC_DISPATCH(UnpackBp128DeltaImpl)(src, bitWidth, firstRowId, baseDelta, out128);
}

}  // namespace v10
}  // namespace sai
}  // namespace cassandra
#endif  // HWY_ONCE
