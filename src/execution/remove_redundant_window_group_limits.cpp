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
#include "cspark/execution/remove_redundant_window_group_limits.hpp"
#include "cspark/execution/window/window_group_limit_exec.hpp"
namespace cspark::execution {
RemoveRedundantWindowGroupLimits::Ptr RemoveRedundantWindowGroupLimits::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RemoveRedundantWindowGroupLimits plan");
    if (!enabled()) return plan;
    return plan->transform([](const Ptr &node) -> std::optional<Ptr> {
        auto outer = catalyst::CurrentAccess::get().cast<const window::WindowGroupLimitExec>(node);
        if (!outer || outer->mode() != window::WindowGroupLimitMode::Final) return {};
        auto inner = catalyst::CurrentAccess::get().cast<const window::WindowGroupLimitExec>(outer->child());
        if (!inner || inner->mode() != window::WindowGroupLimitMode::Partial) return {};
        if (inner->child()->output_partitioning()->satisfies(*outer->required_child_distribution().at(0)))
            return outer->with_new_children({inner->child()});
        return {};
    });
}
} // namespace cspark::execution
