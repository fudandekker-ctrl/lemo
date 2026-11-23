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
#include "cspark/execution/joins/base_join_exec.hpp"

namespace cspark::execution::joins {
// Source ShuffledJoin's planning layer. JoinCodegenSupport supplies JVM local
// computation, replaced by the complete native DuckDB Task/backend boundary.
// No C++ row evaluator or an empty codegen implementation is introduced here.
class ShuffledJoin : public BaseJoinExec {
public:
    virtual bool is_skew_join() const = 0;
    std::string node_name() const override;
    Attributes output() const override;
    catalyst::PartitioningPtr output_partitioning() const override;
    std::vector<std::shared_ptr<const catalyst::Distribution>> required_child_distribution() const override;
    bool require_all_cluster_keys_for_distribution() const { return require_all_cluster_keys_; }
protected:
    ShuffledJoin(Ptr left, Ptr right, bool require_all_cluster_keys_for_distribution = false)
        : BaseJoinExec(std::move(left), std::move(right)), require_all_cluster_keys_(require_all_cluster_keys_for_distribution) {}
    // Source super.nodeName obtains the concrete class name. C++ concrete nodes
    // supply their compiler-known name, without RTTI mangling or name parsing.
    virtual std::string shuffled_join_node_name() const = 0;
private:
    const bool require_all_cluster_keys_;
};
} // namespace cspark::execution::joins
