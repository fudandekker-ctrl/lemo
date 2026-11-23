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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: core/src/main/scala/org/apache/spark/util/Utils.scala:87-94.
#pragma once
#include <functional>
#include <string>
namespace cspark::util {
struct CallSite {
    const std::string short_form;
    const std::string long_form;
    inline static constexpr const char *SHORT_FORM = "callSite.short";
    inline static constexpr const char *LONG_FORM = "callSite.long";
    static CallSite empty() { return {"", ""}; }
    bool operator==(const CallSite &other) const {
        return short_form == other.short_form && long_form == other.long_form;
    }
    bool operator!=(const CallSite &other) const { return !(*this == other); }
    size_t hash_code() const {
        const auto a = std::hash<std::string>{}(short_form);
        const auto b = std::hash<std::string>{}(long_form);
        return a ^ (b + size_t(0x9e3779b9) + (a << 6) + (a >> 2));
    }
};
} // namespace cspark::util
