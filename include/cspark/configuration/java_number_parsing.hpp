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
// Native boundary for Scala 2.13.16 StringOps.toInt/toLong/toDouble's Java primitive parsers.
#pragma once
#include "cspark/configuration/number_format_error.hpp"
#include <charconv>
#include <cstdint>
#include <string>
#include <type_traits>
namespace cspark::internal::config {
class JavaNumberParsing {
public:
    template<class T> static T integer(const std::string &value) {
        static_assert(std::is_same_v<T, int32_t> || std::is_same_v<T, int64_t>, "Only Java Int/Long are supported");
        for (unsigned char ch : value) if (ch >= 0x80)
            throw std::logic_error("Native Unicode integer parsing is not connected");
        const auto invalid = [&]() { return NumberFormatError("For input string: \"" + value + "\""); };
        size_t digit = !value.empty() && (value.front() == '+' || value.front() == '-') ? 1 : 0;
        if (digit == value.size()) throw invalid();
        for (size_t i = digit; i < value.size(); ++i)
            if (value[i] < '0' || value[i] > '9') throw invalid();
        const char *start = value.data() + (value.front() == '+' ? 1 : 0);
        const char *end = value.data() + value.size();
        T result{};
        auto parsed = std::from_chars(start, end, result);
        if (parsed.ec != std::errc{} || parsed.ptr != end) throw invalid();
        return result;
    }
    static double double_value(const std::string &);
};
}
