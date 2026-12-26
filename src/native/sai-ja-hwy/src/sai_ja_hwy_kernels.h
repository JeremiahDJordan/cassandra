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

#ifndef CASSANDRA_SAI_JA_HWY_KERNELS_H_
#define CASSANDRA_SAI_JA_HWY_KERNELS_H_

#include <cstdint>

namespace cassandra
{
namespace sai
{
namespace v10
{

const char* TargetName();

void UnpackBp128(const uint8_t* src, int32_t bitWidth, int32_t baseVal, int32_t* out128);

void UnpackBp128Delta(const uint8_t* src, int32_t bitWidth, int32_t firstRowId, int32_t baseDelta, int32_t* out128);

}  // namespace v10
}  // namespace sai
}  // namespace cassandra

#endif  // CASSANDRA_SAI_JA_HWY_KERNELS_H_
