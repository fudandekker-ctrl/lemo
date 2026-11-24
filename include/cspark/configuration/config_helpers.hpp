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
// Sources: ConfigBuilder.scala ConfigHelpers; SparkStringUtils.scala.
#pragma once
#include "cspark/configuration/byte_unit.hpp"
#include "cspark/configuration/time_unit.hpp"
#include "cspark/configuration/number_format_error.hpp"
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>
namespace cspark::internal::config {
class ConfigHelpers {
public:
    static int64_t time_from_string(const std::string &, util::TimeUnit);
    static std::string time_to_string(int64_t, util::TimeUnit);
    static int64_t byte_from_string(const std::string &, cspark::network::util::ByteUnit);
    static std::string byte_to_string(int64_t, cspark::network::util::ByteUnit);
    static std::string trim(const std::string &);
    template<class T> static T to_number(const std::string &raw,
        const std::function<T(const std::string &)> &converter, const std::string &key, const std::string &type) {
        try { return converter(trim(raw)); }
        catch (const NumberFormatError &) { throw std::invalid_argument(key + " should be " + type + ", but was " + raw); }
    }
    static std::string double_to_string(double);
    static int32_t to_int(const std::string &, const std::string &key);
    static int64_t to_long(const std::string &, const std::string &key);
    static bool to_boolean(const std::string &, const std::string &key);
    static std::vector<std::string> string_to_seq(const std::string &);
    template<class T> static std::string value_to_string(const T &value) {
        if constexpr (std::is_same_v<T, std::string>) return value;
        else if constexpr (std::is_same_v<T, bool>) return value ? "true" : "false";
        else if constexpr (std::is_same_v<T, int32_t> || std::is_same_v<T, int64_t>) return std::to_string(value);
        else if constexpr (std::is_same_v<T, double>) return double_to_string(value);
        else throw std::logic_error("Native configuration display for this type is not connected");
    }
    template<class T> static std::string seq_to_string(const std::vector<T> &values,
        const std::function<std::optional<std::string>(const T &)> &converter) {
        std::string result;
        bool first = true;
        for (const auto &value : values) {
            if (!first) result += ",";
            first = false;
            auto text = converter(value);
            result += text ? *text : "null";
        }
        return result;
    }
};
}
