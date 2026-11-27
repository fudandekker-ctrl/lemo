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

// Spark 4.0.1 CodegenSupport, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/codegen_support.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <iostream>
#include <typeinfo>
namespace lemo::execution {
CodegenSupport::Ptr CodegenSupport::require_parent() const {
    auto value = parent();
    if (!value) throw std::logic_error("CodegenSupport.parent is null");
    return value;
}
bool CodegenSupport::need_copy_result() const {
    const auto children = codegen_plan()->children();
    if (children.empty()) return false;
    if (children.size() == 1) {
        auto access = catalyst::CurrentAccess::get();
        auto child = access.cast<const CodegenSupport>(children[0]);
        if (!child) throw std::bad_cast();
        return child->need_copy_result();
    }
    throw std::logic_error("_LEGACY_ERROR_TEMP_3163: num=" + std::to_string(children.size()));
}
bool CodegenSupport::need_stop_check() const { return require_parent()->need_stop_check(); }
std::string CodegenSupport::should_stop_check_code() const {
    return need_stop_check() ? "if (shouldStop()) return;" : "// shouldStop check is eliminated";
}
std::vector<std::string> CodegenSupport::limit_not_reached_checks() const {
    return require_parent()->limit_not_reached_checks();
}
std::string CodegenSupport::limit_not_reached_cond() const {
    if (!can_check_limit_not_reached()) {
        const std::string message = "Only leaf nodes and blocking nodes need to call 'limitNotReachedCond' in its data producing loop.";
        const auto testing = sql::internal::SQLConf::testing_mode();
        if (!testing) throw std::logic_error("CodegenSupport requires the testing observation host");
        if (*testing) throw std::logic_error("INTERNAL_ERROR: " + message);
        std::clog << "[BUG] " << message << " Please open a JIRA ticket to report it.\n";
    }
    if (require_parent()->limit_not_reached_checks().empty()) return "";
    const auto checks = require_parent()->limit_not_reached_checks();
    std::string result;
    for (size_t i = 0; i < checks.size(); ++i) {
        if (i) result += " && ";
        result += checks[i];
    }
    return result + " &&";
}
std::string CodegenSupport::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("CodegenSupport.doConsume is unsupported");
}
std::string CodegenSupport::metric_term(Context &, const std::string &) const {
    throw std::logic_error("CodegenSupport.metricTerm is not implemented (definition-only translation)");
}
std::string CodegenSupport::produce(Context &, Ptr) const {
    throw std::logic_error("CodegenSupport.produce is not implemented (definition-only translation)");
}
std::string CodegenSupport::consume(Context &, const ExprCodes &, std::optional<std::string>) const {
    throw std::logic_error("CodegenSupport.consume is not implemented (definition-only translation)");
}
std::string CodegenSupport::evaluate_variables(const ExprCodes &) const {
    throw std::logic_error("CodegenSupport.evaluateVariables is not implemented (definition-only translation)");
}
std::string CodegenSupport::evaluate_required_variables(const SparkPlan::Attributes &, const ExprCodes &, const catalyst::AttributeSet &) const {
    throw std::logic_error("CodegenSupport.evaluateRequiredVariables is not implemented (definition-only translation)");
}
std::string CodegenSupport::evaluate_nondeterministic_variables(const SparkPlan::Attributes &, const ExprCodes &, const NamedExpressions &) const {
    throw std::logic_error("CodegenSupport.evaluateNondeterministicVariables is not implemented (definition-only translation)");
}
} // namespace lemo::execution
