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
// C++ adaptation of Apache Spark 4.0.1 MapOutputStatistics.scala.
#pragma once
#include <cstdint>
#include <utility>
#include <vector>
namespace cspark {
// Immutable core metadata. Native output owners use unsigned byte counters;
// neither this observation nor its lifetime authorizes selected-output reuse.
class MapOutputStatistics final {
public:
    MapOutputStatistics(int32_t shuffle_id, std::vector<uint64_t> bytes)
        : shuffle_id_(shuffle_id), bytes_(std::move(bytes)) {}
    int32_t shuffle_id() const { return shuffle_id_; }
    const std::vector<uint64_t> &bytes_by_partition_id() const { return bytes_; }
private:
    const int32_t shuffle_id_;
    const std::vector<uint64_t> bytes_;
};
} // namespace cspark
