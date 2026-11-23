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
// C++ adaptation of Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// Source: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e, core/src/main/scala/org/apache/spark/storage/RDDInfo.scala
#pragma once
#include "cspark/rdd/storage_level.hpp"
#include "cspark/rdd/deterministic_level.hpp"
#include "cspark/rdd/operation_scope.hpp"
#include <optional>
#include <vector>
namespace cspark::rdd { class RDDNode; }
namespace cspark::storage {
class RDDInfo {
public:
    using Ptr=std::shared_ptr<RDDInfo>;
    using Scope=std::optional<std::shared_ptr<const rdd::RDDOperationScope>>;
    RDDInfo(int32_t id,std::string name,int32_t num_partitions,StorageLevel::Ptr storage_level,
        bool is_barrier,std::vector<int32_t> parent_ids,std::string call_site="",Scope scope={},
        rdd::DeterministicLevel deterministic_level=rdd::DeterministicLevel::DETERMINATE);
    const int32_t id;
    std::string name;
    const int32_t num_partitions;
    StorageLevel::Ptr storage_level;
    const bool is_barrier;
    const std::vector<int32_t> parent_ids;
    const std::string call_site;
    const Scope scope;
    const rdd::DeterministicLevel output_deterministic_level;
    int32_t num_cached_partitions=0;
    int64_t mem_size=0;
    int64_t disk_size=0;
    bool is_cached() const;
    int32_t compare(const RDDInfo &) const;
    std::string to_string() const;
    static Ptr from_rdd(const rdd::RDDNode &);
};
}
