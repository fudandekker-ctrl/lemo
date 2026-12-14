#include "lemo/execution/spark_plan_rdd_backend.hpp"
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
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <unordered_map>
namespace lemo::execution {
namespace c = catalyst;
ProjectExec::Prepared ProjectExec::prepare(PlanningOwnerAccess &access, NamedList projects, Ptr child,
        c::AliasProjectionOptions options) {
    StoredProjects stored;
    stored.reserve(projects.size());
    for (auto project : projects) {
        if (!project) throw std::invalid_argument("Project requires named expressions");
        stored.push_back(access.member(project));
    }
    return {{prepare_base(access, options, std::move(child)), {std::move(stored)}}};
}
ProjectExec::ProjectExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.base)), fields_(std::move(args.fields)) {}
PlanningBorrow<const ProjectExec> ProjectExec::with_project_list_and_child(NamedList projects, Ptr child) const {
    auto access = c::CurrentAccess::get();
    auto result = c::NodeFactory<ProjectExec>::make(access, std::move(projects), std::move(child), alias_projection_options());
    result->copy_tags_from(*this);
    return result;
}
SparkPlan::Attributes ProjectExec::output() const { Attributes result; for(const auto &project:project_list())result.push_back(project->to_attribute());return result; }
c::AttributeSet ProjectExec::used_inputs() const {
    std::unordered_map<c::ExprId,size_t,c::ExprIdHash> counts;
    for (const auto &project:project_list()) project->foreach([&](const c::Expression::Ptr &expression){
        if (const auto attribute = c::CurrentAccess::get().cast<const c::Attribute>(expression)) ++counts[attribute->expr_id()];
    });
    return references().filter([&](const c::AttributePtr &attribute){return counts[attribute->expr_id()]>1;});
}
CodegenSupport::InputRDDs ProjectExec::input_rdds() const {
    const auto role = c::CurrentAccess::get().cast<const CodegenSupport>(child());
    if (!role) throw std::logic_error("ProjectExec inputRDDs requires its actual child codegen role");
    return role->input_rdds();
}
std::string ProjectExec::do_produce(Context &context) const {
    auto access = c::CurrentAccess::get();
    const auto role = access.cast<const CodegenSupport>(child());
    if (!role) throw std::logic_error("ProjectExec produce requires its actual child codegen role");
    return role->produce(context, access.cast<const CodegenSupport>(self()));
}
std::string ProjectExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("ProjectExec JVM expression code generation is unavailable; native execution uses DuckDB");
}
std::string ProjectExec::verbose_string_with_operator_id(int32_t) const {
    // EXPLAIN retains the actual projection expressions, including aliases;
    // output Attributes alone would lose the expression being computed.
    const auto projects = project_list();
    std::string fields = projects.empty() ? "Output: []" : "Output [" + std::to_string(projects.size()) + "]: [";
    for (size_t i = 0; i < projects.size(); ++i) {
        if (i) fields += ", ";
        fields += projects[i]->simple_string();
    }
    if (!projects.empty()) fields += ']';
    return "\n" + formatted_node_name() + "\n" + fields + "\n" +
        format_field("Input", child()->output()) + "\n";
}
std::string ProjectExec::arg_string(int32_t fields) const {
    std::string result;for(size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),project_list().size());++i){if(i)result+=", ";result+=project_list()[i]->simple_string(fields);}return result;
}
SparkPlan::Ptr ProjectExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if(children.size()!=1)throw std::invalid_argument("Project requires one child");
    return c::NodeFactory<ProjectExec>::make(access, project_list(),children[0],alias_projection_options());
}
SparkPlan::Ptr ProjectExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    NamedList projects;for(const auto &expression:expressions){auto named=c::CurrentAccess::get().cast<const c::NamedExpression>(expression);if(!named)throw std::invalid_argument("Project requires named expressions");projects.push_back(named);}
    return c::NodeFactory<ProjectExec>::make(access, projects,child(),alias_projection_options());
}
bool ProjectExec::same_parameters(const SparkPlan &plan) const {
    const auto &other=static_cast<const ProjectExec &>(plan);
    if(alias_projection_options().candidate_limit!=other.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible!=other.alias_projection_options().empty_to_null_ordering_compatible)return false;
    // Each getter pins and copies the complete immutable list. Read each side
    // once rather than materializing both lists again for every ordinal.
    const auto projects = project_list();
    const auto other_projects = other.project_list();
    if (projects.size() != other_projects.size()) return false;
    for (size_t i = 0; i < projects.size(); ++i)
        if (!projects[i]->fast_equals(*other_projects[i])) return false;
    return true;
}
size_t ProjectExec::parameter_hash() const {
    size_t hash=alias_projection_options().candidate_limit;hash=hash*31+alias_projection_options().empty_to_null_ordering_compatible;
    for(const auto &project:project_list())hash=hash*31+project->hash_code();return hash;
}
FilterExec::Prepared FilterExec::prepare(PlanningOwnerAccess &access, c::Expression::Ptr condition, Ptr child) {
    if (!condition) throw std::invalid_argument("Filter requires a condition");
    return {{prepare_base(access, std::move(child)), {access.member(condition)},
        access.member(QueryExecutionSession::active_session())}};
}
FilterExec::FilterExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.base)), fields_(std::move(args.fields)),
      metrics_(std::make_tuple(args.session, std::optional<c::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
metric::SQLMetricMap FilterExec::metrics() const {
    auto &cached = metrics_.get<1>();
    if (!cached) {
        const auto session = copy_context_session();
        if (!session) throw std::logic_error("FilterExec metrics require their captured Session");
        const auto context = session->spark_context();
        if (!context) throw std::logic_error("FilterExec metrics require the actual SparkContext");
        metric::SQLMetricMap values{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
        cached.emplace(c::qualify_native(metric::SQLMetricMapLease::acquire(values)));
    }
    return cached->get().get();
}
CodegenSupport::InputRDDs FilterExec::input_rdds() const {
    const auto role = c::CurrentAccess::get().cast<const CodegenSupport>(child());
    if (!role) throw std::logic_error("FilterExec inputRDDs requires its actual child codegen role");
    return role->input_rdds();
}
std::string FilterExec::do_produce(Context &context) const {
    auto access = c::CurrentAccess::get();
    const auto role = access.cast<const CodegenSupport>(child());
    if (!role) throw std::logic_error("FilterExec produce requires its actual child codegen role");
    return role->produce(context, access.cast<const CodegenSupport>(self()));
}
std::string FilterExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("FilterExec JVM predicate code generation is unavailable; native execution uses DuckDB");
}
std::string FilterExec::verbose_string_with_operator_id(int32_t max_fields) const {
    return "\n" + formatted_node_name() + "\n" + format_field("Input", child()->output()) +
        "\nCondition : " + condition()->simple_string(max_fields) + "\n";
}
SparkPlan::Attributes FilterExec::output() const {
    std::vector<c::ExprId> non_null;
    for(const auto &predicate:c::PredicateHelper::split_conjunctive_predicates(condition())) {
        const auto check = c::CurrentAccess::get().cast<const c::IsNotNull>(predicate);
        if(!check || !c::PredicateHelper::is_null_intolerant(check->child()) || !check->child()->references().subset_of(child()->output_set()))continue;
        const auto references=check->child()->references();
        for(const auto &attribute:references.iterator())non_null.push_back(attribute->expr_id());
    }
    auto result=child()->output();
    for(auto &attribute:result)if(attribute->nullable() && std::find(non_null.begin(),non_null.end(),attribute->expr_id())!=non_null.end())attribute=attribute->with_nullability(false);
    return result;
}
SparkPlan::Ptr FilterExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if(children.size()!=1)throw std::invalid_argument("Filter requires one child");return c::NodeFactory<FilterExec>::make(access, condition(),children[0]);
}
SparkPlan::Ptr FilterExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    if(expressions.size()!=1)throw std::invalid_argument("Filter requires one condition");return c::NodeFactory<FilterExec>::make(access, expressions[0],child());
}
bool FilterExec::same_parameters(const SparkPlan &plan) const { return condition()->fast_equals(*static_cast<const FilterExec &>(plan).condition()); }
PlanningRDD::Ptr ProjectExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->project(c::CurrentAccess::get().cast<const ProjectExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Project RDD backend returned null");
    return result;
}
PlanningRDD::Ptr FilterExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->filter(c::CurrentAccess::get().cast<const FilterExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Filter RDD backend returned null");
    return result;
}
UnionExec::Prepared UnionExec::prepare(PlanningOwnerAccess &access, Children children) {
    StoredChildren stored;
    stored.reserve(children.size());
    for (auto child : children) {
        if (!child) throw std::invalid_argument("Union requires nonnull children");
        stored.push_back(access.member(child));
    }
    return {{capture_origin(), {std::move(stored)}}};
}
UnionExec::UnionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : SparkPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
SparkPlan::Attributes UnionExec::output() const {
    std::vector<Attributes> outputs;
    for (const auto &child : children()) outputs.push_back(child->output());
    // Reuse the established native type/recursive nullability adaptation of
    // source unionLikeMerge; this never performs casts or chooses execution.
    return catalyst::Union::merge_child_outputs(outputs);
}
bool UnionExec::supports_columnar() const {
    return std::all_of(children().begin(), children().end(), [](const Ptr &child) { return child->supports_columnar(); });
}
bool UnionExec::supports_row_based() const {
    return std::all_of(children().begin(), children().end(), [](const Ptr &child) { return child->supports_row_based(); });
}
std::string UnionExec::code_arguments() const {
    std::string text = "[";
    for (size_t i = 0; i < children().size(); ++i) { if (i) text += ','; text += children()[i]->as_code(); }
    return text + ']';
}
SparkPlan::Ptr UnionExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get(); return c::NodeFactory<UnionExec>::make(access, std::move(children)); }
SparkPlan::Ptr UnionExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    if (!expressions.empty()) throw std::invalid_argument("Union has no ordinary expression fields");
    return c::NodeFactory<UnionExec>::make(access, Children(children().begin(), children().end()));
}
PlanningRDD::Ptr UnionExec::do_execute() const {
    auto backend=rdd_backend();
    std::vector<PlanningRDD::Ptr> parents;
    for(const auto &child:children())parents.push_back(child->execute());
    auto result=backend->union_all(c::CurrentAccess::get().cast<const UnionExec>(self()),std::move(parents));
    if(!result)throw std::logic_error("Union RDD backend returned null");
    return result;
}
PlanningRDD::Ptr UnionExec::do_execute_columnar() const {
    auto backend=rdd_backend();
    std::vector<PlanningRDD::Ptr> parents;
    for(const auto &child:children())parents.push_back(child->execute_columnar());
    auto result=backend->union_all(c::CurrentAccess::get().cast<const UnionExec>(self()),std::move(parents));
    if(!result)throw std::logic_error("Union RDD backend returned null");
    return result;
}
catalyst::PartitioningPtr CoalesceExec::output_partitioning() const {
    auto access = c::CurrentAccess::get();
    if (num_partitions() == 1) return catalyst::SinglePartition::instance();
    return c::NodeFactory<catalyst::UnknownPartitioning>::make(access, num_partitions());
}
SparkPlan::Ptr CoalesceExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("Coalesce requires one child");
    return c::NodeFactory<CoalesceExec>::make(access, num_partitions(), children[0]);
}
SparkPlan::Ptr CoalesceExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    if (!expressions.empty()) throw std::invalid_argument("Coalesce has no ordinary expression fields");
    return c::NodeFactory<CoalesceExec>::make(access, num_partitions(), child());
}
PlanningRDD::Ptr CoalesceExec::do_execute() const {
    auto backend=rdd_backend();
    auto result=backend->coalesce(c::CurrentAccess::get().cast<const CoalesceExec>(self()),child()->execute());
    if(!result)throw std::logic_error("Coalesce RDD backend returned null");
    return result;
}
} // namespace lemo::execution
