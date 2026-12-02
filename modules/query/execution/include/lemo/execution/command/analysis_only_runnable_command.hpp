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
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
namespace lemo::execution::command {
// Source RunnableCommand + AnalysisOnlyCommand self-types share Command.
// Compose on one AnalysisOnlyCommand GC root; runnable metadata is an interface.
class AnalysisOnlyRunnableCommand : public catalyst::AnalysisOnlyCommand, public RunnableCommandRole, public catalyst::CTEInChildrenMarker {
public:
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("view command LP has no enabled view catalog consumer"); }
    Ptr mark_as_analyzed(const catalyst::AnalysisContext &context) const override {
        const auto names = context.values().referred_temp_function_names;
        if (!names) throw std::logic_error("view command requires the actual analysis temporary-function name set");
        const auto captured = names->names();
        return with_analyzed_state(true, std::vector<std::string>(captured.begin(), captured.end()));
    }
    Ptr with_cte_defs(const catalyst::WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        return with_saved_plan(catalyst::NodeFactory<catalyst::WithCTE>::make(access, saved_plan(), definitions));
    }
protected:
    using catalyst::AnalysisOnlyCommand::AnalysisOnlyCommand;
    virtual Ptr saved_plan() const = 0;
    virtual Ptr with_saved_plan(Ptr) const = 0;
    virtual Ptr with_analyzed_state(bool, std::vector<std::string>) const = 0;
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (is_analyzed()) {
            // Native clone's empty current-child copy preserves hidden Product.
            if (!children.empty()) throw std::invalid_argument("analyzed view command hides ordinary children");
            return with_saved_plan(saved_plan());
        }
        if (children.size() != 1) throw std::invalid_argument("view command requires one query child");
        return with_saved_plan(children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("view command has no Product expressions");
        return with_saved_plan(saved_plan());
    }
};
} // namespace lemo::execution::command
