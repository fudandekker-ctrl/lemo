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
// Native Java integer operations used by the pinned resource slot calculations.
#pragma once
#include <cstdint>
#include "cspark/configuration/java_number_parsing.hpp"
#include <cmath>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include <stdexcept>
namespace cspark::resource::detail {
inline std::string diagnostic_double(double value) {
    if (std::isnan(value)) return "NaN";
    if (std::isinf(value)) return value < 0 ? "-Infinity" : "Infinity";
    std::string text;
    for (int precision = 1; precision <= std::numeric_limits<double>::max_digits10; ++precision) {
        std::ostringstream output;
        output.imbue(std::locale::classic());
        output << std::setprecision(precision) << value;
        text = output.str();
        if (internal::config::JavaNumberParsing::double_value(text) == value) break;
    }
    if (text.find_first_of(".eE") == std::string::npos) text += ".0";
    return text;
}
inline int32_t narrow_int(int64_t value) {
    const auto bits = static_cast<uint32_t>(value);
    return bits <= uint32_t(INT32_MAX) ? int32_t(bits) : -1 - int32_t(UINT32_MAX - bits);
}
inline int64_t multiply_long(int64_t value, int64_t other) {
    const auto bits = static_cast<uint64_t>(value) * static_cast<uint64_t>(other);
    return bits <= uint64_t(INT64_MAX) ? int64_t(bits) : -1 - int64_t(UINT64_MAX - bits);
}
inline int32_t multiply_int(int32_t value, int32_t other) {
    return narrow_int(static_cast<int64_t>(value) * other);
}
inline int32_t divide_int(int32_t value, int32_t other) {
    if (!other) throw std::domain_error("/ by zero");
    if (value == INT32_MIN && other == -1) return INT32_MIN;
    return value / other;
}
inline int64_t divide_long(int64_t value, int64_t other) {
    if (!other) throw std::domain_error("/ by zero");
    if (value == INT64_MIN && other == -1) return INT64_MIN;
    return value / other;
}
}
