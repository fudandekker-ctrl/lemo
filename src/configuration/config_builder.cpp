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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: common/utils/src/main/scala/org/apache/spark/internal/config/ConfigBuilder.scala.
#include "cspark/configuration/config_builder.hpp"
#include "cspark/configuration/java_utils.hpp"
#include "cspark/configuration/java_number_parsing.hpp"
#include <cmath>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
namespace cspark::internal::config {
std::string ConfigHelpers::trim(const std::string &value) {
    size_t start = 0, end = value.size();
    while (start < end && static_cast<unsigned char>(value[start]) <= 0x20) ++start;
    while (start < end && static_cast<unsigned char>(value[end - 1]) <= 0x20) --end;
    return value.substr(start, end - start);
}
int32_t ConfigHelpers::to_int(const std::string &value, const std::string &key) {
    return to_number<int32_t>(value, [key](const std::string &s) { return JavaNumberParsing::integer<int32_t>(s); }, key, "int");
}
int64_t ConfigHelpers::to_long(const std::string &value, const std::string &key) {
    return to_number<int64_t>(value, [key](const std::string &s) { return JavaNumberParsing::integer<int64_t>(s); }, key, "long");
}
bool ConfigHelpers::to_boolean(const std::string &raw, const std::string &key) {
    auto value = trim(raw);
    for (char &ch : value) {
        if (static_cast<unsigned char>(ch) >= 0x80)
            throw std::logic_error(key + " native Unicode boolean case folding is not connected");
        if (ch >= 'A' && ch <= 'Z') ch = char(ch + ('a' - 'A'));
    }
    if (value == "true") return true;
    if (value == "false") return false;
    throw std::invalid_argument(key + " should be boolean, but was " + raw);
}
std::vector<std::string> ConfigHelpers::string_to_seq(const std::string &input) {
    std::vector<std::string> result;
    size_t start = 0;
    for (;;) {
        auto end = input.find(',', start);
        auto part = trim(input.substr(start, end == std::string::npos ? end : end - start));
        if (!part.empty()) result.push_back(std::move(part));
        if (end == std::string::npos) break;
        start = end + 1;
    }
    return result;
}
int64_t ConfigHelpers::time_from_string(const std::string &value, util::TimeUnit unit) {
    return network::util::JavaUtils::time_string_as(value, unit);
}
std::string ConfigHelpers::time_to_string(int64_t value, util::TimeUnit unit) {
    return std::to_string(util::TimeUnit::MILLISECONDS.convert(value, unit)) + "ms";
}
TypedConfigBuilder<int64_t> ConfigBuilder::time_conf(util::TimeUnit unit) {
    check_prepend_config();
    return TypedConfigBuilder<int64_t>(shared_from_this(),
        [unit](const std::string &value) { return ConfigHelpers::time_from_string(value, unit); },
        [unit](int64_t value) { return ConfigHelpers::time_to_string(value, unit); });
}
int64_t ConfigHelpers::byte_from_string(const std::string &value, cspark::network::util::ByteUnit unit) {
    const bool negative = !value.empty() && value.front() == '-';
    const auto amount = cspark::network::util::JavaUtils::byte_string_as(negative ? value.substr(1) : value, unit);
    return negative ? -amount : amount;
}
std::string ConfigHelpers::byte_to_string(int64_t value, cspark::network::util::ByteUnit unit) {
    return std::to_string(unit.convert_to(value, cspark::network::util::ByteUnit::BYTE)) + "b";
}
TypedConfigBuilder<int64_t> ConfigBuilder::bytes_conf(cspark::network::util::ByteUnit unit) {
    check_prepend_config();
    return TypedConfigBuilder<int64_t>(shared_from_this(),
        [unit](const std::string &value) { return ConfigHelpers::byte_from_string(value, unit); },
        [unit](int64_t value) { return ConfigHelpers::byte_to_string(value, unit); });
}
void ConfigBuilder::check_prepend_config() const {
    if (prepended_key_) throw std::invalid_argument(key + " type must be string if prepend used");
}
TypedConfigBuilder<int32_t> ConfigBuilder::int_conf() {
    check_prepend_config();
    return TypedConfigBuilder<int32_t>(shared_from_this(), [owner = shared_from_this()](const std::string &s) { return ConfigHelpers::to_int(s, owner->key); });
}
TypedConfigBuilder<int64_t> ConfigBuilder::long_conf() {
    check_prepend_config();
    return TypedConfigBuilder<int64_t>(shared_from_this(), [owner = shared_from_this()](const std::string &s) { return ConfigHelpers::to_long(s, owner->key); });
}
TypedConfigBuilder<bool> ConfigBuilder::boolean_conf() {
    check_prepend_config();
    return TypedConfigBuilder<bool>(shared_from_this(), [owner = shared_from_this()](const std::string &s) { return ConfigHelpers::to_boolean(s, owner->key); });
}
TypedConfigBuilder<std::string> ConfigBuilder::string_conf() {
    return TypedConfigBuilder<std::string>(shared_from_this(), [](const std::string &s) { return s; });
}
std::string ConfigHelpers::double_to_string(double value) {
    if (std::isnan(value)) return "NaN";
    if (std::isinf(value)) return std::signbit(value) ? "-Infinity" : "Infinity";
    // Portable C++17 binary64 round trip, including supported older Darwin
    // deployment targets. Decimal/exponent spelling is native, not JVM-exact.
    std::ostringstream output;
    output.imbue(std::locale::classic());
    output << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
    if (!output) throw std::logic_error("Native configuration double formatting failed");
    std::string result = output.str();
    if (result.find_first_of(".eE") == std::string::npos) result += ".0";
    return result;
}
TypedConfigBuilder<double> ConfigBuilder::double_conf() {
    check_prepend_config();
    return TypedConfigBuilder<double>(shared_from_this(), [owner = shared_from_this()](const std::string &value) {
        return ConfigHelpers::to_number<double>(value, JavaNumberParsing::double_value, owner->key, "double");
    });
}
}
