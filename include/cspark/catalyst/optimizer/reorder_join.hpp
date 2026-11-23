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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/optimizer/star_schema_detection.hpp"
namespace cspark::catalyst {
struct ReorderJoinOptions {
    bool star_schema_detection = false;
    StarSchemaDetectionOptions star_schema;
};
class ReorderJoin final : public Rule<LogicalPlan>, public PredicateHelper {
public:
    using Input = ExtractFiltersAndInnerJoins::Input;
    explicit ReorderJoin(ReorderJoinOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.ReorderJoin"), options_(std::move(options)) {}
    static Ptr create_ordered_join(std::vector<Input>, Expression::Children);
    Ptr apply(const Ptr &) const override;
private:
    const ReorderJoinOptions options_;
};
} // namespace cspark::catalyst
