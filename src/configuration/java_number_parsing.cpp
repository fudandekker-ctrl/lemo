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
// Java Double.parseDouble grammar: OpenJDK jdk17u jdk-17.0.13+11 Double/FloatingDecimal.
// Numeric conversion uses the native C-locale parser; non-nearest rounding is explicitly unsupported.
#include "cspark/configuration/java_number_parsing.hpp"
#include <cfenv>
#include <cstdlib>
#include <limits>
#include <locale.h>
#if defined(__APPLE__)
#include <xlocale.h>
#endif
namespace cspark::internal::config {
namespace {
bool numeric_literal(const std::string &value, size_t i) {
    const bool hex = i + 1 < value.size() && value[i] == '0' && (value[i + 1] == 'x' || value[i + 1] == 'X');
    if (hex) i += 2;
    const auto digits = [&]() {
        size_t count = 0;
        while (i < value.size() && ((value[i] >= '0' && value[i] <= '9') ||
            (hex && ((value[i] >= 'a' && value[i] <= 'f') || (value[i] >= 'A' && value[i] <= 'F'))))) { ++i; ++count; }
        return count;
    };
    size_t count = digits();
    if (i < value.size() && value[i] == '.') { ++i; count += digits(); }
    if (!count) return false;
    const bool exponent = i < value.size() && (hex ? value[i] == 'p' || value[i] == 'P' : value[i] == 'e' || value[i] == 'E');
    if (hex && !exponent) return false;
    if (exponent) {
        ++i;
        if (i < value.size() && (value[i] == '+' || value[i] == '-')) ++i;
        const auto start = i;
        while (i < value.size() && value[i] >= '0' && value[i] <= '9') ++i;
        if (i == start) return false;
    }
    if (i < value.size() && (value[i] == 'f' || value[i] == 'F' || value[i] == 'd' || value[i] == 'D')) ++i;
    return i == value.size();
}
struct NumericLocale {
    locale_t value = newlocale(LC_NUMERIC_MASK, "C", nullptr);
    NumericLocale() { if (!value) throw std::runtime_error("Cannot create native C numeric locale"); }
    ~NumericLocale() { freelocale(value); }
    NumericLocale(const NumericLocale &) = delete;
    NumericLocale &operator=(const NumericLocale &) = delete;
};
}
double JavaNumberParsing::double_value(const std::string &raw) {
    static_assert(std::numeric_limits<double>::is_iec559 && std::numeric_limits<double>::digits == 53,
        "Java double parsing requires IEEE binary64");
    size_t first = 0, last = raw.size();
    while (first < last && static_cast<unsigned char>(raw[first]) <= 0x20) ++first;
    while (first < last && static_cast<unsigned char>(raw[last - 1]) <= 0x20) --last;
    auto value = raw.substr(first, last - first);
    if (value.empty()) throw NumberFormatError("empty String");
    const bool negative = value.front() == '-';
    const size_t sign = negative || value.front() == '+' ? 1 : 0;
    const auto unsigned_value = value.substr(sign);
    if (unsigned_value == "NaN") return std::numeric_limits<double>::quiet_NaN();
    if (unsigned_value == "Infinity") return negative ? -std::numeric_limits<double>::infinity()
        : std::numeric_limits<double>::infinity();
    // Linear Java grammar scan rejects libc extensions without recursive regex backtracking.
    if (!numeric_literal(value, sign)) throw NumberFormatError("For input string: \"" + raw + "\"");
    if (std::fegetround() != FE_TONEAREST)
        throw std::logic_error("Native Java double parsing requires round-to-nearest environment");
    if (value.back() == 'f' || value.back() == 'F' || value.back() == 'd' || value.back() == 'D') value.pop_back();
    static const NumericLocale locale;
    char *end = nullptr;
    const double result = strtod_l(value.c_str(), &end, locale.value);
    if (end != value.c_str() + value.size()) throw std::logic_error("Native double parser did not consume validated Java grammar");
    // ERANGE is legal Java overflow/underflow: retain Infinity, subnormal or signed zero.
    return result;
}
}
