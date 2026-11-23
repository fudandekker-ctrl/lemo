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
// Source: core/src/main/scala/org/apache/spark/MapOutputTracker.scala:956-971.
#pragma once
#include <cstdint>
#include <optional>
#include <vector>
namespace cspark {
// Read-facing native role of the pinned master. A production provider must
// delegate to the existing sole OutputTracker; no selected-output ledger here.
class MapOutputTrackerMaster {
public:
    virtual ~MapOutputTrackerMaster() = default;
    virtual int32_t get_num_available_outputs(int32_t shuffle_id) const = 0;
    virtual std::optional<std::vector<int32_t>> find_missing_partitions(int32_t shuffle_id) const = 0;
};
}
