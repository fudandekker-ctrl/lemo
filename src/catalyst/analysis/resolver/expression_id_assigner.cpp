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
#include "cspark/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <unordered_set>
namespace cspark::catalyst {
void ExpressionIdAssigner::create_mapping(const LogicalPlan::Attributes &output,std::optional<LogicalPlan::Attributes> old) const {
    auto &entry=fields_.get<0>().back();
    if (std::get<0>(entry)) throw CatalystInternalError("Attempt to overwrite existing mapping",{});
    Mapping mapping;
    if (old) {
        if (old->size()!=output.size()) throw CatalystInternalError("Outputs have different lengths",{});
        for (size_t i=0;i<output.size();++i) {
            mapping.insert_or_assign((*old)[i]->expr_id(),output[i]->expr_id());
            mapping.insert_or_assign(output[i]->expr_id(),output[i]->expr_id());
        }
    } else for (const auto &a:output) mapping.insert_or_assign(a->expr_id(),a->expr_id());
    std::get<0>(entry)=std::move(mapping);
}
PlanningBorrow<const NamedExpression> ExpressionIdAssigner::reassign_expression_id(const PlanningBorrow<const NamedExpression> &e,Mapping &mapping) {
    auto result=e->new_instance();
    mapping.insert_or_assign(e->expr_id(),result->expr_id());
    mapping.insert_or_assign(result->expr_id(),result->expr_id());return result;
}
PlanningBorrow<const NamedExpression> ExpressionIdAssigner::map_expression(const PlanningBorrow<const NamedExpression> &e) const {
    if (!e) throw std::invalid_argument("null expression ID assignment");
    auto &entry=fields_.get<0>().back();
    if (!std::get<0>(entry)) throw CatalystInternalError("Expression ID mapping doesn't exist. Please call createMapping(...) first.",e->origin());
    auto &mapping=*std::get<0>(entry);
    PlanningBorrow<const NamedExpression> result;
    if (CurrentAccess::get().cast<const Alias>(e) && is_leftmost_branch()) {
        result=mapping.count(e->expr_id())?e->new_instance():e;
        mapping.insert_or_assign(result->expr_id(),result->expr_id());
    } else if (CurrentAccess::get().cast<const Alias>(e)) result=reassign_expression_id(e,mapping);
    else if (const auto a=CurrentAccess::get().cast<const AttributeReference>(e)) {
        const auto found=mapping.find(e->expr_id());
        result=found==mapping.end()?reassign_expression_id(e,mapping):a->with_expr_id(found->second);
    } else throw AnalysisException("UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE","0A000",{{"feature",e->node_name()+" expression ID assignment"}},e->origin(),"Unsupported single-pass expression ID assignment: "+e->node_name());
    result->copy_tags_from(*e);return result;
}
void ExpressionIdAssigner::assert_outputs_have_no_conflicting_expression_ids(const std::vector<LogicalPlan::Attributes> &outputs) {
    std::unordered_set<ExprId,ExprIdHash> seen;
    for (const auto &output:outputs) {
        std::unordered_set<ExprId,ExprIdHash> branch;
        for (const auto &a:output) branch.insert(a->expr_id());
        for (const auto &id:branch) if (!seen.insert(id).second) throw CatalystInternalError("Conflicting expression IDs in child outputs",{});
    }
}
} // namespace cspark::catalyst
