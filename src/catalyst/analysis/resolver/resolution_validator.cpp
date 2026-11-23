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
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/multi_instance_relation.hpp"
#include "cspark/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <exception>
namespace cspark::catalyst {
namespace {
void require(bool condition,const char *message) { if (!condition) throw std::logic_error(message); }
// Source DataType.equalsStructurally(ignoreNullability=true): STRUCT names and
// annotations are not compared, while native leaf parameters/collations remain.
bool same_structure(const duckdb::LogicalType &a,const duckdb::LogicalType &b) {
    if (a.id()!=b.id()) return false;
    if (duckdb::StructType::IsStruct(a)) {
        const auto count=duckdb::StructType::GetChildCount(a);
        if (count!=duckdb::StructType::GetChildCount(b)) return false;
        for (size_t i=0;i<count;++i) if (!same_structure(duckdb::StructType::GetChildType(a,i),duckdb::StructType::GetChildType(b,i))) return false;
        return true;
    }
    if (a.id()==duckdb::LogicalTypeId::LIST) return same_structure(duckdb::ListType::GetChildType(a),duckdb::ListType::GetChildType(b));
    if (a.id()==duckdb::LogicalTypeId::MAP) return same_structure(duckdb::MapType::KeyType(a),duckdb::MapType::KeyType(b)) && same_structure(duckdb::MapType::ValueType(a),duckdb::MapType::ValueType(b));
    if (a.id()==duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetSize(a)==duckdb::ArrayType::GetSize(b) && same_structure(duckdb::ArrayType::GetChildType(a),duckdb::ArrayType::GetChildType(b));
    return a.EqualsIncludingCollation(b);
}

}
void ResolutionValidator::validate_plan(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null resolution validation plan");
    try { validate(plan); }
    catch (...) {
        std::string reason="non-standard exception";
        try { throw; } catch (const std::exception &error) { reason=error.what(); } catch (...) {}
        const auto message="The analysis phase failed with an internal error. Reason: "+reason;
        std::throw_with_nested(ExtendedAnalysisException(AnalysisException("INTERNAL_ERROR","XX000",{{"message",message}},plan->origin(),message),plan));
    }
}
void ResolutionValidator::validate(const LogicalPlan::Ptr &p) {
    if (const auto *n=dynamic_cast<const WithCTE *>(p.get())) validate_with(*n);
    else if (const auto *n=dynamic_cast<const CTERelationDef *>(p.get())) validate_cte_relation_def(*n);
    else if (const auto *n=dynamic_cast<const CTERelationRef *>(p.get())) validate_cte_relation_ref(*n);
    else if (const auto *n=dynamic_cast<const Aggregate *>(p.get())) validate_aggregate(*n);
    else if (const auto *n=dynamic_cast<const Project *>(p.get())) validate_project(*n);
    else if (const auto *n=dynamic_cast<const Filter *>(p.get())) validate_filter(*n);
    else if (const auto *n=dynamic_cast<const SubqueryAlias *>(p.get())) validate_subquery_alias(*n);
    else if (const auto *n=dynamic_cast<const GlobalLimit *>(p.get())) validate_global_limit(*n);
    else if (const auto *n=dynamic_cast<const LocalLimit *>(p.get())) validate_local_limit(*n);
    else if (const auto *n=dynamic_cast<const Distinct *>(p.get())) validate_distinct(*n);
    else if (const auto *n=dynamic_cast<const LocalRelation *>(p.get())) validate_relation(*n);
    else if (const auto *n=dynamic_cast<const OneRowRelation *>(p.get())) validate_relation(*n);
    else if (const auto *n=dynamic_cast<const Union *>(p.get())) validate_union(*n);
    else if (dynamic_cast<const MultiInstanceRelation *>(p.get())) validate_relation(*p);
    else throw std::logic_error("Unsupported operator in ResolutionValidator: "+p->node_name());
    std::vector<LogicalPlan::Attributes> outputs;
    for (const auto &child:p->children()) outputs.push_back(child->output());
    ExpressionIdAssigner::assert_outputs_have_no_conflicting_expression_ids(outputs);
}
void ResolutionValidator::validate_with(const WithCTE &p) { for (const auto &d:p.cte_defs()) validate(d);validate(p.plan()); }
void ResolutionValidator::validate_cte_relation_def(const CTERelationDef &p) {
    validate(p.child());require(cte_relation_def_ids_.insert(p.id()).second,"Duplicate CTE relation def ID");
}
void ResolutionValidator::validate_cte_relation_ref(const CTERelationRef &p) {
    require(cte_relation_def_ids_.count(p.cte_id()),"CTE relation ref ID is not known");handle_operator_output(p);
}
void ResolutionValidator::validate_aggregate(const Aggregate &p) {
    attribute_scope_stack_.with_new_scope([&] { validate(p.child());expression_validator_.validate_project_list(p.aggregate_expressions()); });handle_operator_output(p);
}
void ResolutionValidator::validate_project(const Project &p) {
    attribute_scope_stack_.with_new_scope([&] { validate(p.child());expression_validator_.validate_project_list(p.project_list()); });handle_operator_output(p);
}
void ResolutionValidator::validate_filter(const Filter &p) {
    validate(p.child());require(p.condition()->data_type()==duckdb::LogicalType::BOOLEAN,"Output type of a filter must be boolean");expression_validator_.validate(p.condition());
}
void ResolutionValidator::validate_subquery_alias(const SubqueryAlias &p) { validate(p.child());handle_operator_output(p); }
void ResolutionValidator::validate_global_limit(const GlobalLimit &p) { validate(p.child());expression_validator_.validate(p.limit_expr()); }
void ResolutionValidator::validate_local_limit(const LocalLimit &p) { validate(p.child());expression_validator_.validate(p.limit_expr()); }
void ResolutionValidator::validate_distinct(const Distinct &p) { validate(p.child()); }
void ResolutionValidator::validate_relation(const LogicalPlan &p) { handle_operator_output(p); }
void ResolutionValidator::validate_union(const Union &p) {
    for (const auto &child:p.children()) validate(child);
    require(p.children().size()>1,"Union operator has to have at least 2 children");
    const auto first=p.children().front()->output();
    for (size_t i=1;i<p.children().size();++i) {
        const auto output=p.children()[i]->output();require(output.size()==first.size(),"Unexpected output length for Union child");
        for (size_t j=0;j<output.size();++j) require(same_structure(output[j]->data_type(),first[j]->data_type()),"Unexpected type of Union child attribute");
    }
    handle_operator_output(p);
}
void ResolutionValidator::handle_operator_output(const LogicalPlan &p) {
    const auto output=p.output();attribute_scope_stack_.overwrite_top(output);
    for (const auto &attribute:output) {
        require(dynamic_cast<const AttributeReference *>(attribute.get())!=nullptr,"Output of an operator must be AttributeReference");expression_validator_.validate(attribute);
    }
}
} // namespace cspark::catalyst
