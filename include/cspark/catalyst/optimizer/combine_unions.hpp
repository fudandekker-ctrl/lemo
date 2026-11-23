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
#include "cspark/catalyst/optimizer/collapse_project.hpp"
namespace cspark::catalyst {
class CombineUnions final : public Rule<LogicalPlan> {
public:
    explicit CombineUnions(CollapseProjectOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.CombineUnions"), collapse_(std::move(options)) {}
    Ptr apply(const Ptr &) const override;
private:
    std::shared_ptr<const Union> flatten_union(const Union &, bool flatten_distinct) const;
    const CollapseProject collapse_;
};
} // namespace cspark::catalyst
