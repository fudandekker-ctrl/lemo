#include "gtest_runner.hpp"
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
#include "lemo/catalyst/analysis/add_metadata_columns.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/resolve_natural_and_using_join.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
ResolveNaturalAndUsingJoin::Resolver exact(){auto access=CurrentAccess::get();return ResolveNaturalAndUsingJoin::Resolver::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b){return a==b;});}

// A descriptor fixture, not an executable scan or a type binder. Deliberately
// use another PlanBase instantiation: ExposesMetadataColumns<LeafNode> RTTI
// cannot recognize the Scala trait through this composition.
class DescriptorBase:public LeafNode {
protected:
    DescriptorBase(PlanningOwnerAccess &access,PreparedOrigin &&origin,PreparedChildren &&children)noexcept:LeafNode(access,std::move(origin),std::move(children)){}
};
class MetadataSource final:public ExposesMetadataColumns<DescriptorBase> {
    using Local=std::tuple<Attributes,Attributes,bool>;using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};friend struct NodeFactory<MetadataSource>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes normal,Attributes metadata,bool exposed=false){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Local>::store(access,Local(std::move(normal),std::move(metadata),exposed))}};}
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    MetadataSource(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ExposesMetadataColumns<DescriptorBase>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ExposesMetadataColumns<DescriptorBase>::Trace(v);fields_.Trace(v);}
    Attributes output()const override{const auto data=values();auto result=std::get<0>(data);const auto &metadata=std::get<1>(data);if(std::get<2>(data))result.insert(result.end(),metadata.begin(),metadata.end());return result;}
    Attributes metadata_output()const override{return std::get<1>(values());}
    Ptr with_metadata_columns()const override{if(exposed())return self();const auto data=values();return make<MetadataSource>(std::get<0>(data),std::get<1>(data),true);}
    bool exposed()const{return std::get<2>(fields_.get<0>());}
    std::string node_name()const override{return "MetadataSource";}
    std::string arg_string(int32_t)const override{return exposed()?"exposed":"hidden";}
    std::string code_arguments()const override{return arg_string(0);}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions expressions)const override{if(!expressions.empty())throw std::invalid_argument("descriptor has no expressions");return copy_with_children({});}
    Ptr copy_with_children(Children children)const override{if(!children.empty())throw std::invalid_argument("descriptor has no children");const auto data=values();return make<MetadataSource>(std::get<0>(data),std::get<1>(data),std::get<2>(data));}
    bool same_parameters(const LogicalPlan&other)const override{const auto left=values(),right=static_cast<const MetadataSource&>(other).values();return std::get<2>(left)==std::get<2>(right)&&std::get<0>(left)==std::get<0>(right)&&std::get<1>(left)==std::get<1>(right);}
    size_t parameter_hash()const override{const auto data=values();size_t hash=std::get<2>(data);for(const auto &a:std::get<0>(data))hash^=ExprIdHash{}(a->expr_id());for(const auto &a:std::get<1>(data))hash^=ExprIdHash{}(a->expr_id());return hash;}
private:PlanningFields<Stored>fields_;
};
class MetadataExecutor final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<MetadataExecutor>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    MetadataExecutor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "MetadataExecutor";}
    std::vector<Batch>batches()const override{return {{"metadata",fixed_point(8,true),{make<AddMetadataColumns>()}}};}
    RuleExecutorSettings settings()const override{RuleExecutorSettings settings;settings.testing=true;return settings;}
private:PlanningFields<>fields_;
};
class Checker final:public lemo::execution::PlanningHeapObject,public CheckAnalysis {
    struct GCArgs{GCBase base;std::tuple<>fields;};friend struct NodeFactory<Checker>;
    static GCArgs prepare(PlanningOwnerAccess &access){CheckAnalysisSettings checks;checks.name_comparator=exact();return {prepare_base(access,{},std::move(checks)),{}};}
public:
    Checker(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);fields_.Trace(v);}
private:
    bool is_view(const std::vector<std::string>&)const override{throw UnsupportedAnalysisPath("metadata fixture has no view catalog");}
    PlanningFields<>fields_;
};
void missing_input_rejected(const LogicalPlan::Ptr &plan,
    const std::string &condition = "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT") {
    try { make<Checker>()->check_analysis0(plan); }
    catch (const AnalysisException &e) {
        check(e.condition == condition, "original plan rejects missing hidden input"); return;
    }
    throw std::runtime_error("missing hidden input accepted before propagation");
}
struct Fixture {
    AttributePtr data = make<AttributeReference>("data", duckdb::LogicalType::BIGINT);
    AttributePtr index = MetadataAttribute::create("index", duckdb::LogicalType::BIGINT);
    AttributePtr partition = MetadataAttribute::create("partition", duckdb::LogicalType::VARCHAR);
    PlanningBorrow<const MetadataSource> source = make<MetadataSource>(
        LogicalPlan::Attributes{data}, LogicalPlan::Attributes{index, partition});
};
auto project_of(const LogicalPlan::Ptr &plan) {
    const auto project = cast<const Project>(plan);
    check(bool(project), "expected actual Project");
    return project;
}
auto source_of(const LogicalPlan::Ptr &plan) {
    const auto source = cast<const MetadataSource>(plan);
    check(bool(source), "expected descriptor source");
    return source;
}
auto project_propagation_and_fixed_point() {
    Fixture f;
    Origin origin; origin.line = 17;
    auto hidden_index = MetadataColumnHelper(f.index).mark_as_qualified_access_only();
    auto hidden_partition = MetadataColumnHelper(f.partition).mark_as_qualified_access_only();
    auto middle = CurrentOrigin::with_origin(origin, [&] {
        return make<Project>(Project::ProjectList{f.data}, f.source);
    });
    middle->set_tag_value(Project::hidden_output_tag, LogicalPlan::Attributes{hidden_index, hidden_partition});
    middle->set_tag_value(LogicalPlan::plan_id_tag, int64_t(91));
    Origin outer_origin; outer_origin.line = 23;
    auto query = CurrentOrigin::with_origin(outer_origin, [&] {
        return make<Project>(Project::ProjectList{f.index}, middle);
    });
    missing_input_rejected(query);
    auto result = project_of(make<MetadataExecutor>()->execute(query));
    make<Checker>()->check_analysis0(result);
    check(result->project_list().size() == 1 && result->output().at(0)->expr_id() == f.index->expr_id(),
        "unchanged original Project schema requires no new top wrapper");
    check(result->origin().line == 23, "outer operator rewrite retains its source Origin");
    const auto appended = project_of(result->child());
    check(appended->output().size() == 3 && source_of(appended->child())->exposed(),
        "one required metadata id appends ALL metadata and dispatches custom PlanBase trait");
    check(appended->output().at(1)->expr_id() == f.index->expr_id() &&
        appended->output().at(2)->expr_id() == f.partition->expr_id(), "appended metadata retains source order and identity");
    for (size_t i = 1; i < appended->output().size(); ++i) {
        check(!MetadataColumnHelper(appended->output().at(i)).qualified_access_only() &&
            MetadataColumnHelper(appended->output().at(i)).is_metadata_col(),
            "normal outputs remove qualified-only restriction but retain metadata annotation");
    }
    check(appended->get_tag_value(LogicalPlan::plan_id_tag) == int64_t(91) &&
        appended->metadata_output().size() == 2 &&
        MetadataColumnHelper(appended->metadata_output().at(0)).qualified_access_only(),
        "Project copy preserves tags and qualified-only hidden output");
    check(MetadataColumnHelper(middle->metadata_output().at(0)).qualified_access_only() && !f.source->exposed(),
        "source and intermediate snapshots remain unchanged");
    check(make<AddMetadataColumns>()->apply(result) == result && make<MetadataExecutor>()->execute(result) == result,
        "actual fixed-point executor converges and reexecution is idempotent");
    return result;

}
void filter_schema_and_annotation_recovery() {
    Fixture f;
    const auto boolean_metadata = MetadataAttribute::create("accepted", duckdb::LogicalType::BOOLEAN);
    auto source = make<MetadataSource>(LogicalPlan::Attributes{f.data}, LogicalPlan::Attributes{boolean_metadata});
    // The originating Dataset's reference predates the metadata annotation.
    const auto old_reference = make<AttributeReference>(boolean_metadata->name(), boolean_metadata->data_type(),
        boolean_metadata->nullable(), Metadata{}, boolean_metadata->expr_id());
    auto query = make<Filter>(old_reference, source);
    check(query->resolved() && !MetadataColumnHelper(old_reference).is_metadata_col(), "resolved old reference has lost metadata annotation");
    missing_input_rejected(query);
    auto result = project_of(make<AddMetadataColumns>()->apply(query));
    make<Checker>()->check_analysis0(result);
    auto rewritten_filter = cast<const Filter>(result->child());
    check(rewritten_filter && source_of(rewritten_filter->child())->exposed() && rewritten_filter->output().size() == 2,
        "Filter condition recovers metadata by child ExprId and exposes its input");
    check(result->same_output(*query) && result->output().size() == 1 && rewritten_filter->condition() == old_reference,
        "top Project restores Filter schema without replacing already resolved condition");
    check(make<AddMetadataColumns>()->apply(result) == result, "schema wrapper stable on repeated application");

    auto other_metadata = MetadataAttribute::create("unrelated", duckdb::LogicalType::BOOLEAN);
    auto other_data = make<AttributeReference>("other", duckdb::LogicalType::BIGINT);
    auto other = make<MetadataSource>(LogicalPlan::Attributes{other_data}, LogicalPlan::Attributes{other_metadata});
    auto join = make<Join>(source, other, make<Inner>(), old_reference);
    auto join_result = project_of(make<AddMetadataColumns>()->apply(join));
    auto rewritten_join = cast<const Join>(join_result->child());
    check(rewritten_join && source_of(rewritten_join->left())->exposed() && rewritten_join->right() == other,
        "first matching child recovers lost annotation while unrelated metadata source remains hidden");
    check(join_result->same_output(*join), "Join output restored after condition adds first-child metadata");
}
void guards_and_existing_input() {
    Fixture f;
    auto rule=make<AddMetadataColumns>();
    auto normal = make<Project>(Project::ProjectList{f.data}, f.source);
    check(rule->apply(normal) == normal && rule->apply(f.source) == f.source, "unused metadata and leaf stay hidden");
    auto already = f.source->with_metadata_columns();
    auto direct = make<Project>(Project::ProjectList{f.index}, already);
    check(rule->apply(direct) == direct, "metadata already in input is not appended again");
    auto marked = make<Project>(Project::ProjectList{f.index}, f.source); marked->set_analyzed();
    check(rule->apply(marked) == marked, "analyzed plan skipped");
    auto unresolved = make<Project>(Project::ProjectList{f.index, make<Alias>(
        UnresolvedAttribute::quoted("pending"), "pending")}, f.source);
    check(rule->apply(unresolved) == unresolved, "unresolved plan waits for resolution");
    auto hint = make<UnresolvedHint>("hint", LogicalPlan::Expressions{f.index}, f.source);
    check(hint->resolved() && rule->apply(hint) == hint, "UnresolvedHint metadata parameters never trigger child exposure");
}
void using_hidden_keys_do_not_expose_scan_metadata() {
    Fixture f;
    auto left_key = make<AttributeReference>("key", duckdb::LogicalType::BIGINT, false,
        Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"l"});
    auto right_key = make<AttributeReference>("key", duckdb::LogicalType::BIGINT, false,
        Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"r"});
    auto left = make<MetadataSource>(LogicalPlan::Attributes{left_key}, LogicalPlan::Attributes{f.index});
    auto right_metadata = MetadataAttribute::create("index", duckdb::LogicalType::BIGINT);
    auto right = make<MetadataSource>(LogicalPlan::Attributes{right_key}, LogicalPlan::Attributes{right_metadata});
    auto using_join = make<Join>(left, right, make<UsingJoin>(make<Inner>(), std::vector<std::string>{"key"}));
    auto lowered = project_of(make<ResolveNaturalAndUsingJoin>(exact())->apply(using_join));
    auto join = cast<const Join>(lowered->child());
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq(LogicalPlan::Attributes{left_key, right_key}));
    auto equality = compiler.bind_equality(cast<const BinaryComparison>(join->condition().value()));
    auto bound_join = make<Join>(left, right, join->join_type(), equality, join->hint());
    auto bound = make<Project>(lowered->project_list().to_vector(),bound_join);
    bound->set_tag_value(Project::hidden_output_tag, lowered->metadata_output());
    auto query = make<Project>(Project::ProjectList{right_key}, bound);
    check(query->resolved(), "USING equality uses real DuckDB binding before metadata propagation");
    missing_input_rejected(query, "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION");
    auto result = project_of(make<AddMetadataColumns>()->apply(query));
    make<Checker>()->check_analysis0(result);
    auto inner = project_of(result->child());
    auto final_join = cast<const Join>(inner->child());
    check(result->project_list().size() == 1 && inner->output().size() == 2 &&
        inner->output().at(1)->expr_id() == right_key->expr_id() && !MetadataColumnHelper(inner->output().at(1)).qualified_access_only(),
        "qualified hidden USING key becomes normal output with no extra Project wrapper");
    check(final_join && final_join->left() == left && final_join->right() == right && !left->exposed() && !right->exposed(),
        "hidden join-key request does not expose either scan's unrelated metadata");
}
} // namespace

TEST(AddMetadataColumns, FilterSchemaAndAnnotationRecovery) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { filter_schema_and_annotation_recovery(); });
}

TEST(AddMetadataColumns, GuardsAndExistingInput) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { guards_and_existing_input(); });
}

TEST(AddMetadataColumns, UsingHiddenKeysDoNotExposeScanMetadata) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { using_hidden_keys_do_not_expose_scan_metadata(); });
}

TEST(AddMetadataColumns, ProjectPropagationAndFixedPointAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;
    auto root=heap.export_root([](PlanningOwnerAccess &){auto result=project_propagation_and_fixed_point();


    return result;});
    heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto result=access.borrow(root);make<Checker>()->check_analysis0(result);check(result->project_list().size()==1 && source_of(project_of(result->child())->child())->exposed() && make<AddMetadataColumns>()->apply(result)==result,"Root retains propagated metadata and descriptor trait across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
