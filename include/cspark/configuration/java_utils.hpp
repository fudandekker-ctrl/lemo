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
// C++ adaptation of Spark 4.0.1 JavaUtils.java byte parsing only; other utility roles are not ported here.
#pragma once
#include "cspark/configuration/byte_unit.hpp"
#include "cspark/configuration/time_unit.hpp"
#include <string>
namespace cspark::network::util {
class JavaUtils {
public:
    static int64_t time_string_as(const std::string &, cspark::util::TimeUnit);
    static int64_t time_string_as_ms(const std::string &value) { return time_string_as(value, cspark::util::TimeUnit::MILLISECONDS); }
    static int64_t time_string_as_sec(const std::string &value) { return time_string_as(value, cspark::util::TimeUnit::SECONDS); }
    static int64_t byte_string_as(const std::string &, ByteUnit);
    static int64_t byte_string_as_bytes(const std::string &value) { return byte_string_as(value, ByteUnit::BYTE); }
    static int64_t byte_string_as_kb(const std::string &value) { return byte_string_as(value, ByteUnit::KiB); }
    static int64_t byte_string_as_mb(const std::string &value) { return byte_string_as(value, ByteUnit::MiB); }
    static int64_t byte_string_as_gb(const std::string &value) { return byte_string_as(value, ByteUnit::GiB); }
};
}
