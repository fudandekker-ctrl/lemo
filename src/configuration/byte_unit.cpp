/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Spark 4.0.1 ByteUnit.java at 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/configuration/byte_unit.hpp"
#include <limits>
#include <stdexcept>
#include <string>
namespace cspark::network::util {
const ByteUnit ByteUnit::BYTE(1, "BYTE");
const ByteUnit ByteUnit::KiB(int64_t(1) << 10, "KiB");
const ByteUnit ByteUnit::MiB(int64_t(1) << 20, "MiB");
const ByteUnit ByteUnit::GiB(int64_t(1) << 30, "GiB");
const ByteUnit ByteUnit::TiB(int64_t(1) << 40, "TiB");
const ByteUnit ByteUnit::PiB(int64_t(1) << 50, "PiB");
namespace {
int64_t java_multiply(int64_t value, int64_t multiplier) {
    const uint64_t raw = static_cast<uint64_t>(value) * static_cast<uint64_t>(multiplier);
    return raw <= uint64_t(INT64_MAX) ? static_cast<int64_t>(raw)
        : -1 - static_cast<int64_t>(UINT64_MAX - raw);
}
}
int64_t ByteUnit::convert_to(int64_t value, ByteUnit target) const {
    if (multiplier_ > target.multiplier_) {
        const int64_t ratio = multiplier_ / target.multiplier_;
        if (INT64_MAX / ratio < value)
            throw std::invalid_argument("Conversion of " + std::to_string(value) + " exceeds Long.MAX_VALUE in "
                + name_ + ". Try a larger unit (e.g. MiB instead of KiB)");
        return java_multiply(value, ratio);
    }
    return value / (target.multiplier_ / multiplier_);
}
int64_t ByteUnit::to_bytes(int64_t value) const {
    if (value < 0) throw std::invalid_argument("Negative size value. Size must be positive: " + std::to_string(value));
    return java_multiply(value, multiplier_);
}
}
