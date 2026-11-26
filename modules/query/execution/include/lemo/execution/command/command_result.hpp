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
#pragma once
#include "lemo/execution/spark_plan.hpp"
namespace lemo::execution::command {
// The Row->Catalyst and encoder boundary is supplied as native immutable
// batches. This common check enforces schema before a successful lazy publish.
inline void validate_command_result(const SparkPlan::Attributes &output, CollectedPlanResult::Ptr rows) {
    if (!rows) throw std::logic_error("command returned no completed native result");
    if (rows->types().size() != output.size()) throw std::invalid_argument("command result column count differs from output");
    for (size_t i = 0; i < output.size(); ++i)
        if (!output[i] || !rows->types()[i].EqualsIncludingCollation(output[i]->data_type()))
            throw std::invalid_argument("command result type differs from output");
}
} // namespace lemo::execution::command
