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
// C++ adaptation of Spark 4.0.1 JavaUtils.java:220-291,293-374.
#include "cspark/configuration/java_utils.hpp"
#include "cspark/configuration/number_format_error.hpp"
#include "cspark/configuration/java_number_parsing.hpp"
#include <charconv>
#include <locale>
#include <map>
#include <regex>
namespace cspark::network::util {
using cspark::internal::config::NumberFormatError;
int64_t JavaUtils::byte_string_as(const std::string &value, ByteUnit unit) {
    auto lower = value;
    for (char &ch : lower) {
        if (static_cast<unsigned char>(ch) >= 0x80)
            throw std::logic_error("Native Unicode byte suffix case folding is not connected");
        if (ch >= 'A' && ch <= 'Z') ch = char(ch + ('a' - 'A'));
    }
    size_t start = 0, end = lower.size();
    while (start < end && static_cast<unsigned char>(lower[start]) <= 0x20) ++start;
    while (start < end && static_cast<unsigned char>(lower[end - 1]) <= 0x20) --end;
    lower = lower.substr(start, end - start);
    // Freeze regex character classification independently of the process locale.
    static const auto integer_pattern = [] { std::regex p; p.imbue(std::locale::classic()); p.assign("([0-9]+)([a-z]+)?"); return p; }();
    static const auto fraction_pattern = [] { std::regex p; p.imbue(std::locale::classic()); p.assign("([0-9]+\\.[0-9]+)([a-z]+)?"); return p; }();
    static const std::map<std::string, ByteUnit> suffixes = {
        {"b", ByteUnit::BYTE}, {"k", ByteUnit::KiB}, {"kb", ByteUnit::KiB},
        {"m", ByteUnit::MiB}, {"mb", ByteUnit::MiB}, {"g", ByteUnit::GiB},
        {"gb", ByteUnit::GiB}, {"t", ByteUnit::TiB}, {"tb", ByteUnit::TiB},
        {"p", ByteUnit::PiB}, {"pb", ByteUnit::PiB}};
    try {
        std::smatch match;
        if (std::regex_match(lower, match, integer_pattern)) {
            const auto digits = match[1].str();
            int64_t amount{};
            auto parsed = std::from_chars(digits.data(), digits.data() + digits.size(), amount);
            if (parsed.ec != std::errc{} || parsed.ptr != digits.data() + digits.size())
                throw NumberFormatError("For input string: \"" + digits + "\"");
            if (!match[2].matched) return unit.convert_from(amount, unit);
            auto found = suffixes.find(match[2].str());
            if (found == suffixes.end()) throw NumberFormatError("Invalid suffix: \"" + match[2].str() + "\"");
            return unit.convert_from(amount, found->second);
        }
        if (std::regex_match(lower, match, fraction_pattern))
            throw NumberFormatError("Fractional values are not supported. Input was: " + match[1].str());
        throw NumberFormatError("Failed to parse byte string: " + value);
    } catch (const NumberFormatError &error) {
        throw NumberFormatError(std::string("Size must be specified as bytes (b), kibibytes (k), mebibytes (m), ")
            + "gibibytes (g), tebibytes (t), or pebibytes(p). E.g. 50b, 100k, or 250m.\n" + error.what());
    }
}
int64_t JavaUtils::time_string_as(const std::string &input, cspark::util::TimeUnit unit) {
    auto lower = input;
    for (char &ch : lower) {
        if (static_cast<unsigned char>(ch) >= 0x80) throw std::logic_error("Native Unicode time suffix case folding is not connected");
        if (ch >= 'A' && ch <= 'Z') ch = char(ch + ('a' - 'A'));
    }
    size_t first = 0, last = lower.size();
    while (first < last && static_cast<unsigned char>(lower[first]) <= 0x20) ++first;
    while (first < last && static_cast<unsigned char>(lower[last - 1]) <= 0x20) --last;
    lower = lower.substr(first, last - first);
    try {
        size_t end = !lower.empty() && lower.front() == '-' ? 1 : 0;
        const auto start = end;
        while (end < lower.size() && lower[end] >= '0' && lower[end] <= '9') ++end;
        bool valid = end != start;
        for (size_t i = end; i < lower.size(); ++i) valid = valid && lower[i] >= 'a' && lower[i] <= 'z';
        if (!valid) throw NumberFormatError("Failed to parse time string: " + input);
        const auto value = internal::config::JavaNumberParsing::integer<int64_t>(lower.substr(0, end));
        if (end == lower.size()) return unit.convert(value, unit);
        static const std::map<std::string, cspark::util::TimeUnit> suffixes = {
            {"us", cspark::util::TimeUnit::MICROSECONDS}, {"ms", cspark::util::TimeUnit::MILLISECONDS}, {"s", cspark::util::TimeUnit::SECONDS},
            {"m", cspark::util::TimeUnit::MINUTES}, {"min", cspark::util::TimeUnit::MINUTES}, {"h", cspark::util::TimeUnit::HOURS}, {"d", cspark::util::TimeUnit::DAYS}};
        const auto suffix = lower.substr(end);
        const auto found = suffixes.find(suffix);
        if (found == suffixes.end()) throw NumberFormatError("Invalid suffix: \"" + suffix + "\"");
        return unit.convert(value, found->second);
    } catch (const NumberFormatError &error) {
        throw NumberFormatError(std::string("Time must be specified as seconds (s), milliseconds (ms), microseconds (us), ")
            + "minutes (m or min), hour (h), or day (d). E.g. 50s, 100ms, or 250us.\n" + error.what());
    }
}
}
