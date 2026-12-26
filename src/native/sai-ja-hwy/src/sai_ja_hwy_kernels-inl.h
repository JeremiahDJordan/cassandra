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

#if defined(CASSANDRA_SAI_JA_HWY_KERNELS_INL_H_) == defined(HWY_TARGET_TOGGLE)
#ifdef CASSANDRA_SAI_JA_HWY_KERNELS_INL_H_
#undef CASSANDRA_SAI_JA_HWY_KERNELS_INL_H_
#else
#define CASSANDRA_SAI_JA_HWY_KERNELS_INL_H_
#endif

#include <cstdint>
#include <cstring>

#include "hwy/highway.h"

HWY_BEFORE_NAMESPACE();
namespace cassandra
{
namespace sai
{
namespace v10
{
namespace HWY_NAMESPACE
{

namespace hn = hwy::HWY_NAMESPACE;

HWY_NOINLINE const char* TargetNameImpl()
{
    return hwy::TargetName(HWY_TARGET);
}

// ---------------------------------------------------------------------------
// 1. 4-lane striped SIMD-BP128 unpack and fused D1 prefix-sum unpack
// ---------------------------------------------------------------------------

#if HWY_TARGET != HWY_SCALAR

template <int W, int G>
HWY_INLINE void UnpackBp128Step(const uint32_t* HWY_RESTRICT inU,
                                hn::Vec<hn::FixedTag<uint32_t, 4>>& cur,
                                const hn::Vec<hn::FixedTag<uint32_t, 4>> maskVec,
                                const hn::Vec<hn::FixedTag<uint32_t, 4>> baseVec,
                                uint32_t* HWY_RESTRICT outU)
{
    const hn::FixedTag<uint32_t, 4> d4;
    constexpr int bitPos = G * W;
    constexpr int wordIdx = bitPos / 32;
    constexpr int shift = bitPos % 32;

    hn::Vec<decltype(d4)> val;
    if constexpr (shift + W < 32)
    {
        if constexpr (shift == 0)
            val = hn::And(cur, maskVec);
        else
            val = hn::And(hn::ShiftRight<shift>(cur), maskVec);
    }
    else if constexpr (shift + W == 32)
    {
        if constexpr (shift == 0)
            val = cur;
        else
            val = hn::ShiftRight<shift>(cur);
        if constexpr (G < 31)
            cur = hn::LoadU(d4, inU + (wordIdx + 1) * 4);
    }
    else
    {
        constexpr int loBits = 32 - shift;
        const auto lo = hn::ShiftRight<shift>(cur);
        cur = hn::LoadU(d4, inU + (wordIdx + 1) * 4);
        const auto hi = hn::ShiftLeft<loBits>(cur);
        val = hn::And(hn::Or(lo, hi), maskVec);
    }

    hn::StoreU(hn::Add(val, baseVec), d4, outU + G * 4);
    if constexpr (G + 1 < 32)
        UnpackBp128Step<W, G + 1>(inU, cur, maskVec, baseVec, outU);
}

template <int W>
HWY_NOINLINE void UnpackBp128Width(const uint8_t* HWY_RESTRICT src,
                                   uint32_t baseVal,
                                   int32_t* HWY_RESTRICT out128)
{
    static_assert(W >= 1 && W <= 31, "W must be in 1..31");
    const hn::FixedTag<uint32_t, 4> d4;
    const auto baseVec = hn::Set(d4, baseVal);
    const auto maskVec = hn::Set(d4, (uint32_t{1} << W) - 1u);
    auto* outU = reinterpret_cast<uint32_t*>(out128);
    const auto* inU = reinterpret_cast<const uint32_t*>(src);

    auto cur = hn::LoadU(d4, inU);
    UnpackBp128Step<W, 0>(inU, cur, maskVec, baseVec, outU);
}

template <int W, int G>
HWY_INLINE void UnpackBp128DeltaStep(const uint32_t* HWY_RESTRICT inU,
                                     hn::Vec<hn::FixedTag<uint32_t, 4>>& cur,
                                     hn::Vec<hn::FixedTag<uint32_t, 4>>& prevCarry,
                                     const hn::Vec<hn::FixedTag<uint32_t, 4>> maskVec,
                                     const hn::Vec<hn::FixedTag<uint32_t, 4>> baseVec,
                                     uint32_t firstRowId,
                                     uint32_t* HWY_RESTRICT outU)
{
    const hn::FixedTag<uint32_t, 4> d4;
    constexpr int bitPos = G * W;
    constexpr int wordIdx = bitPos / 32;
    constexpr int shift = bitPos % 32;

    hn::Vec<decltype(d4)> val;
    if constexpr (shift + W < 32)
    {
        if constexpr (shift == 0)
            val = hn::And(cur, maskVec);
        else
            val = hn::And(hn::ShiftRight<shift>(cur), maskVec);
    }
    else if constexpr (shift + W == 32)
    {
        if constexpr (shift == 0)
            val = cur;
        else
            val = hn::ShiftRight<shift>(cur);
        if constexpr (G < 31)
            cur = hn::LoadU(d4, inU + (wordIdx + 1) * 4);
    }
    else
    {
        constexpr int loBits = 32 - shift;
        const auto lo = hn::ShiftRight<shift>(cur);
        cur = hn::LoadU(d4, inU + (wordIdx + 1) * 4);
        const auto hi = hn::ShiftLeft<loBits>(cur);
        val = hn::And(hn::Or(lo, hi), maskVec);
    }

    auto d = hn::Add(val, baseVec);
    if constexpr (G == 0)
    {
        d = hn::InsertLane(d, 0, firstRowId);
        d = hn::Add(d, hn::ShiftLeftLanes<1>(d4, d));
        d = hn::Add(d, hn::ShiftLeftLanes<2>(d4, d));
        hn::StoreU(d, d4, outU);
        prevCarry = hn::Broadcast<3>(d);
    }
    else
    {
        d = hn::Add(d, hn::ShiftLeftLanes<1>(d4, d));
        d = hn::Add(d, hn::ShiftLeftLanes<2>(d4, d));
        const auto v = hn::Add(d, prevCarry);
        hn::StoreU(v, d4, outU + G * 4);
        if constexpr (G < 31)
            prevCarry = hn::Broadcast<3>(v);
    }

    if constexpr (G + 1 < 32)
        UnpackBp128DeltaStep<W, G + 1>(inU, cur, prevCarry, maskVec, baseVec, firstRowId, outU);
}

template <int W>
HWY_NOINLINE void UnpackBp128DeltaWidth(const uint8_t* HWY_RESTRICT src,
                                        uint32_t firstRowId,
                                        uint32_t baseDelta,
                                        int32_t* HWY_RESTRICT out128)
{
    static_assert(W >= 1 && W <= 31, "W must be in 1..31");
    const hn::FixedTag<uint32_t, 4> d4;
    const auto baseVec = hn::Set(d4, baseDelta);
    const auto maskVec = hn::Set(d4, (uint32_t{1} << W) - 1u);
    auto* outU = reinterpret_cast<uint32_t*>(out128);
    const auto* inU = reinterpret_cast<const uint32_t*>(src);

    auto cur = hn::LoadU(d4, inU);
    auto prevCarry = hn::Zero(d4);
    UnpackBp128DeltaStep<W, 0>(inU, cur, prevCarry, maskVec, baseVec, firstRowId, outU);
}

#endif  // HWY_TARGET != HWY_SCALAR

HWY_NOINLINE void UnpackBp128Impl(const uint8_t* HWY_RESTRICT src,
                                  int32_t bitWidth,
                                  int32_t baseVal,
                                  int32_t* HWY_RESTRICT out128)
{
    if (bitWidth < 0 || bitWidth > 32)
        return;
    const uint32_t baseU = static_cast<uint32_t>(baseVal);
#if HWY_TARGET == HWY_SCALAR
    if (bitWidth == 0)
    {
        for (int i = 0; i < 128; ++i)
            out128[i] = baseVal;
        return;
    }
    if (bitWidth == 32)
    {
        for (int i = 0; i < 128; ++i)
        {
            uint32_t w;
            std::memcpy(&w, src + i * 4, 4);
            out128[i] = static_cast<int32_t>(w + baseU);
        }
        return;
    }
    const uint32_t mask = (uint32_t{1} << bitWidth) - 1u;
    for (int lane = 0; lane < 4; ++lane)
    {
        const uint8_t* lanePtr = src + lane * 4;
        uint64_t acc = 0;
        int bitsInAcc = 0;
        int wordIdx = 0;
        for (int g = 0; g < 32; ++g)
        {
            if (bitsInAcc < bitWidth)
            {
                uint32_t w;
                std::memcpy(&w, lanePtr + wordIdx * 16, 4);
                acc |= static_cast<uint64_t>(w) << bitsInAcc;
                bitsInAcc += 32;
                ++wordIdx;
            }
            out128[g * 4 + lane] = static_cast<int32_t>((static_cast<uint32_t>(acc) & mask) + baseU);
            acc >>= bitWidth;
            bitsInAcc -= bitWidth;
        }
    }
#else
    const hn::FixedTag<uint32_t, 4> d4;
    auto* outU = reinterpret_cast<uint32_t*>(out128);
    switch (bitWidth)
    {
        case 0:
        {
            const auto v = hn::Set(d4, baseU);
            for (int g = 0; g < 32; ++g)
                hn::StoreU(v, d4, outU + g * 4);
            return;
        }
        case 1:  UnpackBp128Width<1>(src, baseU, out128); return;
        case 2:  UnpackBp128Width<2>(src, baseU, out128); return;
        case 3:  UnpackBp128Width<3>(src, baseU, out128); return;
        case 4:  UnpackBp128Width<4>(src, baseU, out128); return;
        case 5:  UnpackBp128Width<5>(src, baseU, out128); return;
        case 6:  UnpackBp128Width<6>(src, baseU, out128); return;
        case 7:  UnpackBp128Width<7>(src, baseU, out128); return;
        case 8:  UnpackBp128Width<8>(src, baseU, out128); return;
        case 9:  UnpackBp128Width<9>(src, baseU, out128); return;
        case 10: UnpackBp128Width<10>(src, baseU, out128); return;
        case 11: UnpackBp128Width<11>(src, baseU, out128); return;
        case 12: UnpackBp128Width<12>(src, baseU, out128); return;
        case 13: UnpackBp128Width<13>(src, baseU, out128); return;
        case 14: UnpackBp128Width<14>(src, baseU, out128); return;
        case 15: UnpackBp128Width<15>(src, baseU, out128); return;
        case 16: UnpackBp128Width<16>(src, baseU, out128); return;
        case 17: UnpackBp128Width<17>(src, baseU, out128); return;
        case 18: UnpackBp128Width<18>(src, baseU, out128); return;
        case 19: UnpackBp128Width<19>(src, baseU, out128); return;
        case 20: UnpackBp128Width<20>(src, baseU, out128); return;
        case 21: UnpackBp128Width<21>(src, baseU, out128); return;
        case 22: UnpackBp128Width<22>(src, baseU, out128); return;
        case 23: UnpackBp128Width<23>(src, baseU, out128); return;
        case 24: UnpackBp128Width<24>(src, baseU, out128); return;
        case 25: UnpackBp128Width<25>(src, baseU, out128); return;
        case 26: UnpackBp128Width<26>(src, baseU, out128); return;
        case 27: UnpackBp128Width<27>(src, baseU, out128); return;
        case 28: UnpackBp128Width<28>(src, baseU, out128); return;
        case 29: UnpackBp128Width<29>(src, baseU, out128); return;
        case 30: UnpackBp128Width<30>(src, baseU, out128); return;
        case 31: UnpackBp128Width<31>(src, baseU, out128); return;
        case 32:
        {
            const auto baseVec = hn::Set(d4, baseU);
            const auto* inU = reinterpret_cast<const uint32_t*>(src);
            for (int g = 0; g < 32; ++g)
                hn::StoreU(hn::Add(hn::LoadU(d4, inU + g * 4), baseVec), d4, outU + g * 4);
            return;
        }
        default:
            return;
    }
#endif
}

HWY_NOINLINE void UnpackBp128DeltaImpl(const uint8_t* HWY_RESTRICT src,
                                       int32_t bitWidth,
                                       int32_t firstRowId,
                                       int32_t baseDelta,
                                       int32_t* HWY_RESTRICT out128)
{
    if (bitWidth < 0 || bitWidth > 32)
        return;
    const uint32_t firstU = static_cast<uint32_t>(firstRowId);
    const uint32_t baseU = static_cast<uint32_t>(baseDelta);
#if HWY_TARGET == HWY_SCALAR
    if (bitWidth == 0)
    {
        uint32_t cur = firstU;
        out128[0] = static_cast<int32_t>(cur);
        for (int i = 1; i < 128; ++i)
        {
            cur += baseU;
            out128[i] = static_cast<int32_t>(cur);
        }
        return;
    }
    UnpackBp128Impl(src, bitWidth, baseDelta, out128);
    uint32_t cur = firstU;
    out128[0] = static_cast<int32_t>(cur);
    for (int i = 1; i < 128; ++i)
    {
        cur += static_cast<uint32_t>(out128[i]);
        out128[i] = static_cast<int32_t>(cur);
    }
#else
    const hn::FixedTag<uint32_t, 4> d4;
    auto* outU = reinterpret_cast<uint32_t*>(out128);
    switch (bitWidth)
    {
        case 0:
        {
            alignas(16) uint32_t init[4] = {
                firstU,
                firstU + baseU,
                firstU + baseU * 2u,
                firstU + baseU * 3u
            };
            auto v = hn::Load(d4, init);
            const auto step4 = hn::Set(d4, baseU * 4u);
            for (int g = 0; g < 32; ++g)
            {
                hn::StoreU(v, d4, outU + g * 4);
                v = hn::Add(v, step4);
            }
            return;
        }
        case 1:  UnpackBp128DeltaWidth<1>(src, firstU, baseU, out128); return;
        case 2:  UnpackBp128DeltaWidth<2>(src, firstU, baseU, out128); return;
        case 3:  UnpackBp128DeltaWidth<3>(src, firstU, baseU, out128); return;
        case 4:  UnpackBp128DeltaWidth<4>(src, firstU, baseU, out128); return;
        case 5:  UnpackBp128DeltaWidth<5>(src, firstU, baseU, out128); return;
        case 6:  UnpackBp128DeltaWidth<6>(src, firstU, baseU, out128); return;
        case 7:  UnpackBp128DeltaWidth<7>(src, firstU, baseU, out128); return;
        case 8:  UnpackBp128DeltaWidth<8>(src, firstU, baseU, out128); return;
        case 9:  UnpackBp128DeltaWidth<9>(src, firstU, baseU, out128); return;
        case 10: UnpackBp128DeltaWidth<10>(src, firstU, baseU, out128); return;
        case 11: UnpackBp128DeltaWidth<11>(src, firstU, baseU, out128); return;
        case 12: UnpackBp128DeltaWidth<12>(src, firstU, baseU, out128); return;
        case 13: UnpackBp128DeltaWidth<13>(src, firstU, baseU, out128); return;
        case 14: UnpackBp128DeltaWidth<14>(src, firstU, baseU, out128); return;
        case 15: UnpackBp128DeltaWidth<15>(src, firstU, baseU, out128); return;
        case 16: UnpackBp128DeltaWidth<16>(src, firstU, baseU, out128); return;
        case 17: UnpackBp128DeltaWidth<17>(src, firstU, baseU, out128); return;
        case 18: UnpackBp128DeltaWidth<18>(src, firstU, baseU, out128); return;
        case 19: UnpackBp128DeltaWidth<19>(src, firstU, baseU, out128); return;
        case 20: UnpackBp128DeltaWidth<20>(src, firstU, baseU, out128); return;
        case 21: UnpackBp128DeltaWidth<21>(src, firstU, baseU, out128); return;
        case 22: UnpackBp128DeltaWidth<22>(src, firstU, baseU, out128); return;
        case 23: UnpackBp128DeltaWidth<23>(src, firstU, baseU, out128); return;
        case 24: UnpackBp128DeltaWidth<24>(src, firstU, baseU, out128); return;
        case 25: UnpackBp128DeltaWidth<25>(src, firstU, baseU, out128); return;
        case 26: UnpackBp128DeltaWidth<26>(src, firstU, baseU, out128); return;
        case 27: UnpackBp128DeltaWidth<27>(src, firstU, baseU, out128); return;
        case 28: UnpackBp128DeltaWidth<28>(src, firstU, baseU, out128); return;
        case 29: UnpackBp128DeltaWidth<29>(src, firstU, baseU, out128); return;
        case 30: UnpackBp128DeltaWidth<30>(src, firstU, baseU, out128); return;
        case 31: UnpackBp128DeltaWidth<31>(src, firstU, baseU, out128); return;
        case 32:
        {
            const auto baseVec = hn::Set(d4, baseU);
            const auto* inU = reinterpret_cast<const uint32_t*>(src);
            auto d0 = hn::Add(hn::LoadU(d4, inU), baseVec);
            d0 = hn::InsertLane(d0, 0, firstU);
            d0 = hn::Add(d0, hn::ShiftLeftLanes<1>(d4, d0));
            d0 = hn::Add(d0, hn::ShiftLeftLanes<2>(d4, d0));
            hn::StoreU(d0, d4, outU);
            auto prevCarry = hn::Broadcast<3>(d0);
            for (int g = 1; g < 32; ++g)
            {
                auto d = hn::Add(hn::LoadU(d4, inU + g * 4), baseVec);
                d = hn::Add(d, hn::ShiftLeftLanes<1>(d4, d));
                d = hn::Add(d, hn::ShiftLeftLanes<2>(d4, d));
                auto v = hn::Add(d, prevCarry);
                hn::StoreU(v, d4, outU + g * 4);
                prevCarry = hn::Broadcast<3>(v);
            }
            return;
        }
        default:
            return;
    }
#endif
}

}  // namespace HWY_NAMESPACE
}  // namespace v10
}  // namespace sai
}  // namespace cassandra
HWY_AFTER_NAMESPACE();

#endif  // CASSANDRA_SAI_JA_HWY_KERNELS_INL_H_
