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
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/analysis/resolved_inline_table.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <exception>
namespace lemo::catalyst {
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
void ResolutionValidator::validate_plan(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null resolution validation plan");
    try { validate(plan); }
    catch (...) {
        std::string reason="non-standard exception";
        try { throw; } catch (const std::exception &error) { reason=error.what(); } catch (...) {}
        const auto message="The analysis phase failed with an internal error. Reason: "+reason;
        std::throw_with_nested(ExtendedAnalysisException(AnalysisException("INTERNAL_ERROR","XX000",{{"message",message}},plan->origin(),message),plan));
    }
}
void ResolutionValidator::validate(const LogicalPlan::Ptr &p) const {
    if (const auto n=CurrentAccess::get().cast<const WithCTE>(p)) validate_with(*n);
    else if (const auto n=CurrentAccess::get().cast<const CTERelationDef>(p)) validate_cte_relation_def(*n);
    else if (const auto n=CurrentAccess::get().cast<const CTERelationRef>(p)) validate_cte_relation_ref(*n);
    else if (const auto n=CurrentAccess::get().cast<const Aggregate>(p)) validate_aggregate(*n);
    else if (const auto n=CurrentAccess::get().cast<const Project>(p)) validate_project(*n);
    else if (const auto n=CurrentAccess::get().cast<const Filter>(p)) validate_filter(*n);
    else if (const auto n=CurrentAccess::get().cast<const SubqueryAlias>(p)) validate_subquery_alias(*n);
    else if (const auto n=CurrentAccess::get().cast<const View>(p)) validate_view(*n);
    else if (const auto n=CurrentAccess::get().cast<const GlobalLimit>(p)) validate_global_limit(*n);
    else if (const auto n=CurrentAccess::get().cast<const LocalLimit>(p)) validate_local_limit(*n);
    else if (const auto n=CurrentAccess::get().cast<const Distinct>(p)) validate_distinct(*n);
    else if (const auto n=CurrentAccess::get().cast<const ResolvedInlineTable>(p)) validate_inline_table(*n);
    else if (const auto n=CurrentAccess::get().cast<const LocalRelation>(p)) validate_relation(*n);
    else if (const auto n=CurrentAccess::get().cast<const OneRowRelation>(p)) validate_relation(*n);
    else if (const auto n=CurrentAccess::get().cast<const Union>(p)) validate_union(*n);
    else if (CurrentAccess::get().cast<const MultiInstanceRelation>(p)) validate_relation(*p);
    else throw std::logic_error("Unsupported operator in ResolutionValidator: "+p->node_name());
    std::vector<LogicalPlan::Attributes> outputs;
    for (const auto &child:p->children()) outputs.push_back(child->output());
    ExpressionIdAssigner::assert_outputs_have_no_conflicting_expression_ids(outputs);
}
void ResolutionValidator::validate_with(const WithCTE &p) const { for (const auto &d:p.cte_defs()) validate(d);validate(p.plan()); }
void ResolutionValidator::validate_cte_relation_def(const CTERelationDef &p) const {
    validate(p.child());require(fields_.get<2>().insert(p.id()).second,"Duplicate CTE relation def ID");
}
void ResolutionValidator::validate_cte_relation_ref(const CTERelationRef &p) const {
    require(fields_.get<2>().count(p.cte_id()),"CTE relation ref ID is not known");handle_operator_output(p);
}
void ResolutionValidator::validate_aggregate(const Aggregate &p) const {
    attribute_scope_stack()->with_new_scope([&] { validate(p.child());expression_validator()->validate_project_list(p.aggregate_expressions()); });handle_operator_output(p);
}
void ResolutionValidator::validate_project(const Project &p) const {
    attribute_scope_stack()->with_new_scope([&] { validate(p.child());expression_validator()->validate_project_list(std::vector<LogicalPlan::Named>(p.project_list().begin(),p.project_list().end())); });handle_operator_output(p);
}
void ResolutionValidator::validate_filter(const Filter &p) const {
    validate(p.child());require(p.condition()->data_type()==duckdb::LogicalType::BOOLEAN,"Output type of a filter must be boolean");expression_validator()->validate(p.condition());
}
void ResolutionValidator::validate_subquery_alias(const SubqueryAlias &p) const { validate(p.child());handle_operator_output(p); }
void ResolutionValidator::validate_view(const View &view) const {
    validate(view.child());
    if (view.desc().view_schema_mode(sql::internal::SQLConf::get()->view_schema_binding_enabled()) == ViewSchemaMode::Binding) {
        const auto explicit_fields = [](const PlanSchema &schema) {
            auto fields = schema.fields;
            for (auto &field : fields) field.metadata = field.metadata.without({auto_generated_alias});
            return fields;
        };
        require(explicit_fields(view.schema()) == explicit_fields(view.desc().schema), "View output schema does not match the view description schema");
    }
    if (const auto project = CurrentAccess::get().cast<const Project>(view.child()))
        for (const auto &expression : project->project_list())
            require(!CurrentAccess::get().cast<const GetViewColumnByNameAndOrdinal>(expression),
                "Resolved Project under a View cannot contain GetViewColumnByNameAndOrdinal");
    handle_operator_output(view);
}
void ResolutionValidator::validate_global_limit(const GlobalLimit &p) const { validate(p.child());expression_validator()->validate(p.limit_expr()); }
void ResolutionValidator::validate_local_limit(const LocalLimit &p) const { validate(p.child());expression_validator()->validate(p.limit_expr()); }
void ResolutionValidator::validate_distinct(const Distinct &p) const { validate(p.child()); }
void ResolutionValidator::validate_inline_table(const ResolvedInlineTable &table) const {
    for (const auto &row : table.rows()) for (const auto &expression : row) expression_validator()->validate(expression);
    handle_operator_output(table);
}
void ResolutionValidator::validate_relation(const LogicalPlan &p) const { handle_operator_output(p); }
void ResolutionValidator::validate_union(const Union &p) const {
    for (const auto &child:p.children()) validate(child);
    require(p.children().size()>1,"Union operator has to have at least 2 children");
    const auto first=p.children().front()->output();
    for (size_t i=1;i<p.children().size();++i) {
        const auto output=p.children()[i]->output();require(output.size()==first.size(),"Unexpected output length for Union child");
        for (size_t j=0;j<output.size();++j) require(same_structure(output[j]->data_type(),first[j]->data_type()),"Unexpected type of Union child attribute");
    }
    handle_operator_output(p);
}
void ResolutionValidator::handle_operator_output(const LogicalPlan &p) const {
    const auto output=p.output();attribute_scope_stack()->overwrite_top(output);
    for (const auto &attribute:output) {
        require(CurrentAccess::get().cast<const AttributeReference>(attribute)!=nullptr,"Output of an operator must be AttributeReference");expression_validator()->validate(attribute);
    }
}
} // namespace lemo::catalyst
