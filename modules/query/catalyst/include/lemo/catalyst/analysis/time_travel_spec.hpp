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
#pragma once
#include <cstdint>
#include <string>
#include <variant>
#include <optional>
#include <functional>
namespace lemo::catalyst {
// TimeTravelSpec.scala's frozen identities. Expression/options evaluation is a
// separate native semantic binding operation, not a context responsibility.
struct AsOfTimestamp {
    int64_t timestamp;
    bool operator<(const AsOfTimestamp &other) const { return timestamp < other.timestamp; }
    bool operator==(const AsOfTimestamp &other) const { return timestamp == other.timestamp; }
};
struct AsOfVersion {
    std::string version;
    bool operator<(const AsOfVersion &other) const { return version < other.version; }
    bool operator==(const AsOfVersion &other) const { return version == other.version; }
};
using TimeTravelSpec = std::variant<AsOfTimestamp, AsOfVersion>;
class CaseInsensitiveStringMap;
std::optional<TimeTravelSpec> time_travel_spec_from_options(const CaseInsensitiveStringMap &,
    const std::string &timestamp_key, const std::string &version_key, const std::string &session_time_zone,
    const std::function<std::optional<int64_t>(const std::string &, const std::string &)> &parse_timestamp = {});
} // namespace lemo::catalyst
