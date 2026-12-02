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
#include "lemo/execution/command/explain_command.hpp"
#include "lemo/catalyst/plans/logical/executable_during_analysis.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/rdd/thread_interruption.hpp"
#include <sstream>
namespace lemo::execution::command {
namespace c = catalyst;
std::string DefaultExplainFormatter::explain(QueryExecution::Ptr query, ExplainMode mode) const {
    if (!query) throw std::invalid_argument("Explain requires its actual QueryExecution");
    if (mode == ExplainMode::Simple) return "== Physical Plan ==\n" + query->executed_plan()->tree_string(false);
    if (mode == ExplainMode::Extended) {
        std::string text = "== Parsed Logical Plan ==\n" + query->logical()->tree_string();
        text += "\n== Analyzed Logical Plan ==\n" + query->analyzed()->tree_string();
        text += "\n== Optimized Logical Plan ==\n" + query->optimized_plan()->tree_string();
        return text + "\n== Physical Plan ==\n" + query->executed_plan()->tree_string();
    }
    throw UnsupportedQueryExecutionPath("requested Explain formatter/backend policy is not installed");
}
ExplainCommand::GCArgs ExplainCommand::prepare(PlanningOwnerAccess &access, c::LogicalPlan::Ptr logical, ExplainMode mode,
        CommandStringResultRuntime::Ptr text, ExplainFormatter::Ptr formatter) {
    if (!logical) throw std::invalid_argument("ExplainCommand requires its actual plan");
    (void)explain_mode_name(mode);
    if (!formatter) formatter = c::NodeFactory<DefaultExplainFormatter>::make(access);
    return {capture_origin(), prepare_children(access, {}), {access.member(logical), mode, access.member(text), access.member(formatter),
        access.member(c::NodeFactory<c::AttributeReference>::make(access, "plan", duckdb::LogicalType::VARCHAR, true))}};
}
CollectedPlanResult::Ptr ExplainCommand::run(QueryExecutionSession::Ptr session) const {
    if (!text_runtime()) throw UnsupportedQueryExecutionPath("ExplainCommand description has no installed text result backend");
    if (!session) throw std::invalid_argument("ExplainCommand requires its actual Session");
    std::vector<std::string> lines;
    try {
        const auto staged = logical_plan()->transform([](const c::LogicalPlan::Ptr &node) -> std::optional<c::LogicalPlan::Ptr> {
            if (const auto *executable = dynamic_cast<const c::ExecutableDuringAnalysisRole *>(&*node)) return executable->stage_for_explain();
            return {};
        });
        const auto query = session->execute_plan(staged, CommandExecutionMode::Skip);
        if (!query) throw std::logic_error("Explain Session returned no QueryExecution");
        lines.push_back(formatter()->explain(query, mode()));
    } catch (const lemo::Cancelled &) { throw; }
    catch (const lemo::util::EventLoopInterrupted &) { throw; }
    catch (const std::bad_alloc &) { throw; }
    catch (const std::exception &error) {
        std::istringstream text(std::string("Error occurred during query planning: \n") + error.what());
        std::string line; while (std::getline(text, line)) lines.push_back(std::move(line));
        while (!lines.empty() && lines.back().empty()) lines.pop_back();
    }
    // Native conversion is outside the NonFatal planning catch, like the
    // source physical command's CatalystTypeConverter boundary.
    return text_runtime()->rows(lines);
}
c::LogicalPlan::Ptr ExplainCommand::with_transformed_supervised_plan(
        const std::function<c::LogicalPlan::Ptr(const c::LogicalPlan::Ptr &)> &transform) const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ExplainCommand>::make(access, transform(logical_plan()), mode(), text_runtime(), formatter());
}
c::LogicalPlan::Ptr ExplainCommand::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ExplainCommand is a source leaf");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ExplainCommand>::make(access, logical_plan(), mode(), text_runtime(), formatter());
}
c::LogicalPlan::Ptr ExplainCommand::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("ExplainCommand has no ordinary expressions");
    return copy_with_children({});
}
bool ExplainCommand::same_parameters(const c::LogicalPlan &plan) const {
    const auto &other = static_cast<const ExplainCommand &>(plan);
    return mode() == other.mode() && logical_plan()->fast_equals(*other.logical_plan());
}
size_t ExplainCommand::parameter_hash() const { return logical_plan()->hash_code() * 31 + size_t(mode()); }
} // namespace lemo::execution::command
