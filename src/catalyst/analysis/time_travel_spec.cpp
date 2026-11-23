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
#include "cspark/catalyst/analysis/time_travel_spec.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
namespace cspark::catalyst {
std::optional<TimeTravelSpec> time_travel_spec_from_options(const CaseInsensitiveStringMap &options,
        const std::string &timestamp_key, const std::string &version_key, const std::string &) {
    const auto timestamp = options.get(timestamp_key), version = options.get(version_key);
    if (timestamp && version)
        throw AnalysisException("INVALID_TIME_TRAVEL_SPEC", "42K0E", {}, Origin{}, "Cannot specify both version and timestamp");
    if (timestamp) throw UnsupportedAnalysisPath("TimeTravelSpec timestamp option native Cast and time zone binding");
    if (version) return TimeTravelSpec{AsOfVersion{*version}};
    return {};
}
} // namespace cspark::catalyst
