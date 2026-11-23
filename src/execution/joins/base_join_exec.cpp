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
#include "cspark/execution/joins/base_join_exec.hpp"

namespace cspark::execution::joins {
namespace {
std::string field(const std::string &label, const SparkPlan::Expressions &keys) {
    std::string result = label + (keys.empty() ? ": [" : " [" + std::to_string(keys.size()) + "]: [");
    for (size_t i = 0; i < keys.size(); ++i) { if (i) result += ", "; result += keys[i]->simple_string(); }
    return result + ']';
}
}
std::string BaseJoinExec::simple_string_with_node_id() const {
    const auto &ids = catalyst::PlanOperatorIds::get();
    const auto found = ids.find(any_self());
    const auto op_id = found == ids.end() ? "unknown" : std::to_string(found->second);
    return node_name() + ' ' + join_type()->to_string() + " (" + op_id + ')';
}
std::string BaseJoinExec::verbose_string_with_operator_id(size_t) const {
    std::string result = "\n" + formatted_node_name() + '\n';
    if (!left_keys().empty() || !right_keys().empty())
        result += field("Left keys", left_keys()) + '\n' + field("Right keys", right_keys()) + '\n';
    return result + "Join type: " + join_type()->to_string() + "\nJoin condition: " +
        (condition() ? (*condition())->simple_string() : "None") + '\n';
}
} // namespace cspark::execution::joins
