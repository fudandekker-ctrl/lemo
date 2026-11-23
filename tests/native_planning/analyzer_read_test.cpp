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
#include "cspark/native_planning/catalyst_analyzer_read.hpp"
#include "cspark/native_planning/catalyst_analyzer_settings.hpp"
#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_collation.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/analyzer_resolution_services.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "../native_query_fixture.hpp"
#include <algorithm>
#include <iostream>
namespace {
using namespace cspark;
namespace c = cspark::catalyst;
namespace d = duckdb;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Left, class Right> bool same_output(const std::shared_ptr<Left> &left, const std::shared_ptr<Right> &right) {
    const auto a = left->output(), b = right->output();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i)
        if (!a[i] || !b[i] || !a[i]->fast_equals(*b[i])) return false;
    return true;
}
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("required native read analysis error was not preserved");
}
LP read_query(d::Connection &connection) {
    Schema schema{{7, "key", {TypeKind::BigInt}, false}, {31, "value", {TypeKind::Varchar}, true}};
    auto query = test::scan_query_fixture("fixed_table", TableDefinition({"must_not_be_read.parquet"}, schema));
    query.native_blocks[0].filter = comparison_expression(">", test::query_column(query, 1, "key"), integer_expression(2));
    test::query_outputs(query, {{"first", test::query_column(query, 1, "value")},
        {"second", test::query_column(query, 1, "key")}, {"repeat", test::query_column(query, 1, "value")}});
    return build_catalyst_query(connection, query);
}
std::shared_ptr<const c::Window> ranking_window(d::Connection &connection,const LP &input,
        bool partitioned=false,bool raw=false,bool wrong_frame=false) {
    const auto key=input->output().back();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input->output()));
    const auto order=compiler.bind_order(std::make_shared<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
    std::shared_ptr<const c::RankingWindowFunction> function=std::make_shared<c::RowNumber>();
    if(!raw)function=bind_native_ranking_window(connection,function);
    auto frame=std::make_shared<c::SpecifiedWindowFrame>(wrong_frame?c::RangeFrame:c::RowFrame,
        std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());
    c::Expression::Children partitions;if(partitioned)partitions.push_back(key);
    auto spec=std::make_shared<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
    auto expression=std::make_shared<c::WindowExpression>(function,spec);
    return std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(expression,"ranking")},
        partitions,c::SortOrder::Ordering{order},input);
}
class PretendRankingDefinition final : public c::NativeRankingWindowDefinition {
public:
    c::RankingWindowKind kind() const override { return c::RankingWindowKind::RowNumber; }
    const d::LogicalType &result_type() const override { return type_; }
    bool deterministic() const override { return true; }
    bool throwable() const override { return false; }
    bool equals(const c::NativeRankingWindowDefinition &) const override { return true; }
    size_t hash_code() const override { return 0; }
private:
    const d::LogicalType type_{d::LogicalType::BIGINT};
};
void hash_window_profile(d::Connection &connection) {
    const auto input=read_query(connection);const auto prototype=ranking_window(connection,input);
    const auto alias=std::dynamic_pointer_cast<const c::Alias>(prototype->window_expressions().front());
    const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
    const auto make=[&](c::Expression::Children partitions,const LP &child) {
        auto spec=std::make_shared<c::WindowSpecDefinition>(partitions,prototype->order_spec(),expression->window_spec()->frame_specification());
        return std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(
            std::make_shared<c::WindowExpression>(expression->window_function(),spec),"hash_rank")},partitions,prototype->order_spec(),child);
    };
    for(bool tuple:{false,true}) {
        c::Expression::Children partitions{input->output()[0]};if(tuple)partitions.push_back(input->output()[1]);
        auto hash=std::make_shared<c::RepartitionByExpression>(partitions,input,4);
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input->output()));
        c::SortOrder::Ordering orders;
        for(const auto &key:partitions)orders.push_back(compiler.bind_order(std::make_shared<c::SortOrder>(key,c::SortDirection::ascending())));
        orders.insert(orders.end(),prototype->order_spec().begin(),prototype->order_spec().end());
        const auto typed=make(partitions,std::make_shared<c::Sort>(orders,false,hash));
        const auto upper=std::make_shared<c::Project>(c::Project::ProjectList{typed->output().back()},typed);
        validate_native_analyzer_read_plan(connection,typed);validate_native_analyzer_read_plan(connection,upper);
        check(!typed->analyzed() && !upper->analyzed(),"Hash Window proof impersonated Analyzer authority");
        auto wrong=partitions;wrong[0]=input->output()[1];
        rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
            make(partitions,std::make_shared<c::RepartitionByExpression>(wrong,input,4)));});
        rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,
            make({std::make_shared<c::Literal>(d::Value::BIGINT(1))},input));});
        rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,
            make(partitions,std::make_shared<c::Repartition>(1,true,input)));});
    }
}
void window_profile(d::Connection &connection) {
    hash_window_profile(connection);
    const auto input=read_query(connection);
    const auto window=ranking_window(connection,input);
    validate_native_analyzer_read_plan(connection,window);
    check(window->output().size()==input->output().size()+1 && !window->analyzed() &&
        window->output().back()->data_type()==d::LogicalType::BIGINT && !window->output().back()->nullable(),
        "native Window proof changed native output type/nullability or analysis authority");
    validate_native_analyzer_read_plan(connection,std::make_shared<c::SubqueryAlias>("window_alias",window));
    const auto named=std::dynamic_pointer_cast<const c::Alias>(window->window_expressions().front());
    const auto analyzed=std::dynamic_pointer_cast<const c::WindowExpression>(named->child());
    const auto raw_spec=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},window->order_spec(),std::make_shared<c::UnspecifiedFrame>());
    const auto raw_expression=std::make_shared<c::WindowExpression>(analyzed->window_function(),raw_spec);
    const auto default_frame=std::make_shared<c::Window>(c::Window::WindowExpressions{
        std::make_shared<c::Alias>(raw_expression,"default_frame")},c::Expression::Children{},window->order_spec(),input);
    validate_native_analyzer_read_plan(connection,default_frame);
    check(std::dynamic_pointer_cast<const c::UnspecifiedFrame>(raw_expression->window_spec()->frame_specification()) &&
        !raw_expression->resolved() && !default_frame->analyzed(),
        "read qualification must not fill the actual frame or impersonate Analyzer resolution");
    const auto fake_function=std::make_shared<c::RowNumber>(std::make_shared<PretendRankingDefinition>());
    const auto fake=std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(
        std::make_shared<c::WindowExpression>(fake_function,analyzed->window_spec()),"pretend")},
        c::Expression::Children{},window->order_spec(),input);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,fake);});
    const auto invalid=std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(
        std::make_shared<c::WindowExpression>(c::Literal::true_literal(),analyzed->window_spec()),"not_a_window")},
        c::Expression::Children{},window->order_spec(),input);
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,invalid);});
    validate_native_analyzer_read_plan(connection,ranking_window(connection,input,true));
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,ranking_window(connection,input,false,true));});
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,ranking_window(connection,input,false,false,true));});
    const auto group_limit=std::make_shared<c::WindowGroupLimit>(c::Expression::Children{},window->order_spec(),
        analyzed->window_function(),2,input);
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,group_limit);});
    const auto duplicate=std::make_shared<c::Project>(c::Project::ProjectList{input->output().back(),input->output().back()},input);
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,ranking_window(connection,duplicate));});
    const auto upper=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(window->output().back(),"kept_ranking")},window);
    const auto filtered=std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(window->output().front()),window);
    const auto chain=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(filtered->output().back(),"renamed_ranking"),
        std::make_shared<c::Alias>(filtered->output().front(),"kept_input")},filtered);
    const auto qualified=std::make_shared<c::Project>(c::Project::ProjectList{window->output().back()},
        std::make_shared<c::SubqueryAlias>("inner_window",window));
    for(const LP &consumer:std::vector<LP>{upper,filtered,chain,
            std::make_shared<c::SubqueryAlias>("outer_window",qualified)}) {
        validate_native_analyzer_read_plan(connection,consumer);
        check(!consumer->analyzed() && !window->analyzed(),"Window consumer proof impersonated Analyzer authority");
    }
    // Raw default-frame root coverage remains above. Upper typed ingress must
    // export actual AttributeReferences, which requires its canonical frame;
    // Alias::to_attribute does not fabricate identities for unresolved children.
    for(const LP &outside:std::vector<LP>{
            std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(c::Rand::from_seed(1),"random")},window),
            std::make_shared<c::Sort>(window->order_spec(),false,window),
            std::make_shared<c::Repartition>(1,true,window),
            c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(2)),window)})
        rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,outside);});
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        std::make_shared<c::Project>(c::Project::ProjectList{fake->output().back()},fake));});
    const auto foreign=std::make_shared<c::AttributeReference>("foreign",d::LogicalType::BIGINT,false);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        std::make_shared<c::Project>(c::Project::ProjectList{foreign},window));});
}
void native_domain(d::Connection &connection) {
    auto plan = read_query(connection);
    validate_native_analyzer_read_plan(connection, plan);
    check(!plan->analyzed(), "native capability validation never marks analyzed");
    const auto limit=c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(3)),plan);
    const auto offset=std::make_shared<c::Offset>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),limit);
    validate_native_analyzer_read_plan(connection,offset);
    check(same_output(offset,plan) && !offset->analyzed(),
        "Limit/Offset capability proof preserves original output and leaves analysis authority unchanged");
    const auto shuffled = std::make_shared<c::Repartition>(1, true, plan);
    validate_native_analyzer_read_plan(connection, shuffled);
    check(same_output(shuffled, plan) && !shuffled->analyzed(),
        "count-one Shuffle proof preserves child Schema/ExprIds without marking analyzed");
    for (const auto &outside : std::vector<LP>{std::make_shared<c::Repartition>(2, true, plan),
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{}, plan, 1)})
        rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, outside); });
    const auto fields = plan->output();
    const auto hash = std::make_shared<c::RepartitionByExpression>(
        c::LogicalPlan::Expressions{fields[1], fields[0], fields[1]}, plan, 4);
    validate_native_analyzer_read_plan(connection, hash);
    check(same_output(hash, plan) && !hash->analyzed(), "Hash read proof changed original output/analysis state");
    for (const auto &outside : std::vector<LP>{
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{fields[0]}, plan, std::nullopt),
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{fields[0]}, plan, 4097),
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{c::Literal::true_literal()}, plan, 4)})
        rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, outside); });
    auto foreign_key = std::make_shared<c::AttributeReference>("key", d::LogicalType::BIGINT, false);
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection,
        std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{foreign_key}, plan, 4)); });
    CatalystExpressionCompiler ordering(connection,c::AttributeSeq(plan->output()));
    const auto order=ordering.bind_order(std::make_shared<c::SortOrder>(plan->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_last()));
    const auto sorted=std::make_shared<c::Sort>(c::SortOrder::Ordering{order},false,plan);
    validate_native_analyzer_read_plan(connection,sorted);
    check(same_output(sorted,plan) && !sorted->analyzed(),"Sort read proof changed output identities or analysis state");
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        std::make_shared<c::Sort>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(plan->output()[0],c::SortDirection::ascending())},false,plan));});
    const auto constant_order=ordering.bind_order(std::make_shared<c::SortOrder>(c::Literal::true_literal(),c::SortDirection::ascending()));
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,
        std::make_shared<c::Sort>(c::SortOrder::Ordering{constant_order},false,plan));});
    auto project = std::dynamic_pointer_cast<const c::Project>(plan);
    auto input = project->child();
    auto foreign = std::make_shared<c::AttributeReference>("key", d::LogicalType::BIGINT, false);
    auto escaped = std::make_shared<c::Project>(c::Project::ProjectList{foreign}, input);
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection, escaped); });
    rejects<std::invalid_argument>([&] {
        validate_native_analyzer_read_plan(connection, std::make_shared<c::Repartition>(1, true, escaped));
    });
    auto unknown = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::UnresolvedAttribute::quoted("key"), "unresolved")}, input);
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, unknown); });
    auto filter = std::dynamic_pointer_cast<const c::Filter>(input);
    auto comparison = std::dynamic_pointer_cast<const c::BinaryComparison>(filter->condition());
    auto stale = *comparison->native_binding(); stale.can_throw = !stale.can_throw;
    auto corrupted = std::make_shared<c::Filter>(comparison->with_native_binding(stale), filter->child());
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection, corrupted); });
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, std::make_shared<c::Distinct>(plan)); });
    auto same_type_cast = CatalystExpressionCompiler(connection, c::AttributeSeq(input->output())).bind_cast(
        std::make_shared<c::Cast>(input->output()[0], input->output()[0]->data_type()));
    auto unsupported_cast = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(same_type_cast, "cast")}, input);
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, unsupported_cast); });
    auto leaf = std::make_shared<c::OneRowRelation>();
    validate_native_analyzer_read_plan(connection, leaf);
    check(!leaf->analyzed(), "OneRow leaf declarations are not compiled as empty-scope references");
    const Schema schema{{9, "k", {TypeKind::BigInt}, false}};
    TableDefinition definition({}, schema);
    TableCatalog tables{{"left", definition}, {"right", definition}};
    for (auto kind : {NativeJoinKind::Inner, NativeJoinKind::Left, NativeJoinKind::Right, NativeJoinKind::Full}) {
        auto query = test::join_query_fixture(tables, "left", "right", kind);
        auto left = std::make_shared<BoundExpression>(*test::query_column(query, 1, "k"));
        auto right = std::make_shared<BoundExpression>(*test::query_column(query, 2, "k"));
        left->nullable = kind == NativeJoinKind::Right || kind == NativeJoinKind::Full;
        right->nullable = kind == NativeJoinKind::Left || kind == NativeJoinKind::Full;
        query.native_blocks[0].joins.back().condition = comparison_expression("=", left, right);
        test::query_outputs(query, {{"left", left}, {"right", right}});
        validate_native_analyzer_read_plan(connection, build_catalyst_query(connection, query));
    }
}
void coalesce_profile(d::Connection &connection) {
    const auto input = read_query(connection);
    for (int32_t count : {1, 2, 7}) {
        const auto plan = std::make_shared<c::Repartition>(count, false, input);
        validate_native_analyzer_read_plan(connection, plan);
        check(same_output(plan, input) && !plan->analyzed(),
            "Coalesce proof must retain actual output and original analysis authority");
        const auto upper = std::make_shared<c::Project>(c::Project::ProjectList{plan->output()[0]}, plan);
        validate_native_analyzer_read_plan(connection, upper);
        const auto filtered = std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(plan->output()[1]), plan);
        const auto chain = std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(std::make_shared<c::IsNull>(filtered->output()[1]), "computed"),
            std::make_shared<c::Alias>(filtered->output()[0], "key")}, filtered);
        validate_native_analyzer_read_plan(connection, chain);
        for (const auto &outside : std::vector<LP>{
                std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(c::Rand::from_seed(1), "random")}, plan),
                c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(1)), plan),
                std::make_shared<c::Repartition>(1, false, plan)})
            rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, outside); });
    }
    const auto random = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::Rand::from_seed(0), "random")}, input);
    const auto limit = c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(2)), input);
    for (const auto &outside : std::vector<LP>{random, limit, std::make_shared<c::OneRowRelation>(),
            std::make_shared<c::Repartition>(1, true, input)})
        rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection,
            std::make_shared<c::Repartition>(2, false, outside)); });
}
void union_profile(d::Connection &connection) {
    const auto first=read_query(connection),second=read_query(connection);
    const auto input=std::make_shared<c::Union>(c::LogicalPlan::Children{first,second,first});
    validate_native_analyzer_read_plan(connection,input);
    const auto output=input->output();
    check(!input->analyzed() && output.size()==first->output().size(),"Union proof changed analysis authority/width");
    for(size_t i=0;i<output.size();++i)
        check(output[i]->expr_id()==first->output()[i]->expr_id() &&
            output[i]->nullable()==(first->output()[i]->nullable() || second->output()[i]->nullable()),
            "Union proof lost first occurrence identity or nullable merge");
    for(const auto &outside:std::vector<LP>{
            std::make_shared<c::Union>(c::LogicalPlan::Children{first,second},true,false),
            std::make_shared<c::Union>(c::LogicalPlan::Children{first,second},true,true),
            std::make_shared<c::Union>(c::LogicalPlan::Children{first}),
            std::make_shared<c::Union>(c::LogicalPlan::Children{first,std::make_shared<c::OneRowRelation>()})})
        rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,outside);});
    const auto random=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::Rand::from_seed(0),"random")},first);
    try { validate_native_analyzer_read_plan(connection,std::make_shared<c::Union>(c::LogicalPlan::Children{random,random}));
        throw std::runtime_error("nondeterministic Union branch was admitted"); }
    catch(const c::UnsupportedAnalysisPath &error) {
        check(std::string(error.what()).find("deterministic")!=std::string::npos,
            "Union must refuse Task-context-dependent P/F before expression lowering");
    }
    const auto narrow=std::make_shared<c::Project>(c::Project::ProjectList{second->output()[0]},second);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        std::make_shared<c::Union>(c::LogicalPlan::Children{first,narrow}));});
    const auto other_type=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::Literal::true_literal(),"first"),second->output()[1],second->output()[2]},second);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        std::make_shared<c::Union>(c::LogicalPlan::Children{first,other_type}));});
}
// Metadata collaborators only. No view/catalog lookup is fabricated by the
// read query, and no testing Analyzer stage or checker replaces the real one.
class Session final : public c::SessionCatalog {
public:
    Session() : SessionCatalog(std::make_shared<c::SimpleFunctionRegistry>()) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override { throw std::logic_error("not used"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) override { throw std::logic_error("not used"); }
};
class Plugin final : public c::CatalogPlugin {
public:
    void initialize(std::string, c::CaseInsensitiveStringMap) override { throw std::logic_error("not used"); }
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
};
class LateUnsupported final : public c::Rule<c::LogicalPlan> {
public:
    LateUnsupported() : Rule("NativeReadPostHocProbe", true) {}
    Ptr apply(const Ptr &plan) const override { return std::make_shared<c::Distinct>(plan); }
};
class AnalyzerHost final : public c::Analyzer {
public:
    using Analyzer::Analyzer;
    std::vector<Batch> source_batches() const { return c::Analyzer::batches(); }
    std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> after;
    std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> post_hoc_resolution_rules() const override { return after; }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("test has no view lookup"); }
};
void original_analyzer(d::DuckDB &database,const std::shared_ptr<d::Connection> &owner) {
    auto &connection = *owner;
    auto conf = test::initialize_planner_conf();
    auto manager = std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
    for (bool ansi : {false, true}) {
        conf->set_conf_string("spark.sql.ansi.enabled", ansi ? "true" : "false");
        int checks = 0;
        auto settings = make_native_read_analyzer_settings(owner, manager, std::make_shared<Handler>(), conf,
            [](const std::string &left, const std::string &right) { return d::Identifier(left) == d::Identifier(right); });
        auto native = std::make_shared<c::AnalyzerResolutionServices>(*settings.resolution_services);
        const auto actual_proof = native->validate_read_plan;
        native->validate_read_plan = [actual_proof, &checks](const LP &plan) { ++checks; actual_proof(plan); };
        settings.resolution_services = native;
        // These optional rule/test checks are off. The actual input/output
        // capability proof must still run unconditionally twice per execution.
        settings.rule_executor.testing = false;
        settings.rule_executor.full_validation = false;
        settings.rule_executor.lightweight_validation = false;
        settings.rule_executor.lightweight_validation_provider = {};
        AnalyzerHost analyzer(manager, settings);
        const auto batches = analyzer.source_batches();
        auto resolution = std::find_if(batches.begin(), batches.end(), [](const auto &batch) { return batch.name == "Resolution"; });
        check(resolution != batches.end() && resolution->strategy.kind == AnalyzerHost::Strategy::Kind::FixedPoint &&
            resolution->strategy.error_on_exceed && resolution->strategy.max_iterations_setting == std::optional<std::string>("spark.sql.analyzer.maxIterations"),
            "original Resolution FixedPoint contract retained");
        auto references = std::find_if(resolution->rules.begin(), resolution->rules.end(), [](const auto &rule) {
            return rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveReferences";
        });
        check(references != resolution->rules.end() && std::next(references) != resolution->rules.end() &&
            (*std::next(references))->rule_name() == "org.apache.spark.sql.catalyst.analysis.ResolveLateralColumnAliasReference",
            "source ResolveReferences/LCA adjacency preserved");
        check(std::none_of(batches.begin(), batches.end(), [](const auto &batch) { return batch.name == "UDF" || batch.name == "DML rewrite"; }),
            "empty inapplicable groups filtered without fake rules");
        auto plan = read_query(connection); c::QueryPlanningTracker tracker;
        check(!plan->analyzed(), "adapter does not pre-mark analyzed");
        auto analyzed = analyzer.execute_and_check(plan, tracker);
        check(analyzed->analyzed() && checks == 2, "real default Analyzer and CheckAnalysis complete after unconditional pre/post proof");
        check(analyzer.execute_and_check(analyzed, tracker) == analyzed && checks == 3, "analyzed fast path retains original object without re-executing batches but still proves native capability");
        auto invalid = std::make_shared<c::Distinct>(read_query(connection));
        rejects<c::UnsupportedAnalysisPath>([&] { analyzer.execute_and_check(invalid, tracker); });
        check(checks == 4 && !invalid->analyzed(), "pre-proof refuses outside-domain input before any successful analysis");
        AnalyzerHost corrupted(manager, settings); corrupted.after = {std::make_shared<LateUnsupported>()};
        auto original = read_query(connection);
        rejects<c::UnsupportedAnalysisPath>([&] { corrupted.execute_and_check(original, tracker); });
        check(checks == 6 && !original->analyzed(), "post-proof catches unsupported extension output before CheckAnalysis can mark success");
        // These deliberately forged markers are negative fixtures: the
        // native proof must reject them instead of using a marker as authority.
        auto marked_outside = std::make_shared<c::Distinct>(read_query(connection));
        marked_outside->set_analyzed();
        rejects<c::UnsupportedAnalysisPath>([&] { analyzer.execute_and_check(marked_outside, tracker); });
        auto fresh_project = std::dynamic_pointer_cast<const c::Project>(read_query(connection));
        auto fresh_filter = std::dynamic_pointer_cast<const c::Filter>(fresh_project->child());
        auto bound = std::dynamic_pointer_cast<const c::BinaryComparison>(fresh_filter->condition());
        auto stale_binding = *bound->native_binding(); stale_binding.can_throw = !stale_binding.can_throw;
        auto marked_stale = std::make_shared<c::Project>(fresh_project->project_list(),
            std::make_shared<c::Filter>(bound->with_native_binding(stale_binding), fresh_filter->child()));
        marked_stale->set_analyzed();
        rejects<std::invalid_argument>([&] { analyzer.execute_and_check(marked_stale, tracker); });
        check(checks == 8, "analyzed markers cannot hide outside-domain plans or stale backend bindings");
        auto direct_input = read_query(connection);
        const auto before_direct = checks;
        auto direct = analyzer.execute(direct_input);
        check(checks == before_direct + 2 && !direct->analyzed(),
            "direct execute runs unconditional pre/post proof and leaves analysis marking to CheckAnalysis");
        const auto sort_input=read_query(connection);
        const auto bound_order=CatalystExpressionCompiler(connection,c::AttributeSeq(sort_input->output())).bind_order(
            std::make_shared<c::SortOrder>(sort_input->output()[0],c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
        const auto sorted=analyzer.execute_and_check(std::make_shared<c::Sort>(c::SortOrder::Ordering{bound_order},false,sort_input),tracker);
        check(sorted->analyzed() && std::dynamic_pointer_cast<const c::Sort>(sorted),
            "real default Analyzer/CheckAnalysis did not consume its native ordering capability");
        check(bool(settings.check_analysis.set_operation_types_compatible) &&
            settings.check_analysis.set_operation_types_compatible(d::LogicalType::BIGINT,d::LogicalType::BIGINT,true) &&
            !settings.check_analysis.set_operation_types_compatible(d::LogicalType::BIGINT,d::LogicalType::INTEGER,true),
            "Union compatibility must consume aligned native types without widening");
        rejects<c::UnsupportedAnalysisPath>([&] {
            settings.check_analysis.set_operation_types_compatible(d::LogicalType::BIGINT,d::LogicalType::BIGINT,false);
        });
        const auto union_first=read_query(connection), union_second=read_query(connection);
        const auto union_input=std::make_shared<c::Union>(c::LogicalPlan::Children{union_first,union_second,union_first});
        const auto analyzed_union=analyzer.execute_and_check(union_input,tracker);
        check(analyzed_union->analyzed() && std::dynamic_pointer_cast<const c::Union>(analyzed_union) &&
            analyzed_union->output().size()==union_first->output().size(),
            "real default Analyzer/CheckAnalysis did not consume its native Union compatibility capability");
        const auto coalesce_input = std::make_shared<c::Repartition>(2, false, read_query(connection));
        const auto analyzed_coalesce = analyzer.execute_and_check(coalesce_input, tracker);
        const auto coalesce = std::dynamic_pointer_cast<const c::Repartition>(analyzed_coalesce);
        check(coalesce && !coalesce->shuffle() && coalesce->num_partitions() == 2 &&
            analyzed_coalesce->analyzed() && same_output(coalesce, coalesce->child()),
            "real default Analyzer must retain actual narrow Coalesce output/count");
        auto no_union_settings=settings;
        no_union_settings.check_analysis.set_operation_types_compatible={};
        AnalyzerHost no_union_capability(manager,no_union_settings);
        rejects<c::UnsupportedAnalysisPath>([&] {
            no_union_capability.execute_and_check(std::make_shared<c::Union>(
                c::LogicalPlan::Children{read_query(connection),read_query(connection)}),tracker);
        });
        auto missing = std::make_shared<c::AnalyzerResolutionServices>(*native); missing->validate_read_plan = {};
        settings.resolution_services = missing;
        AnalyzerHost no_proof(manager, settings);
        rejects<c::UnsupportedAnalysisPath>([&] { no_proof.execute(read_query(connection)); });
        for (bool single_pass : {false, true}) {
            auto unsupported_settings = settings;
            unsupported_settings.resolution_services = native;
            unsupported_settings.hybrid_analyzer.single_pass_resolver_enabled = single_pass;
            unsupported_settings.hybrid_analyzer.dual_run_enabled = !single_pass;
            AnalyzerHost other_path(manager, unsupported_settings);
            auto outside = std::make_shared<c::Distinct>(std::make_shared<c::OneRowRelation>());
            rejects<c::UnsupportedAnalysisPath>([&] { other_path.execute_and_check(outside, tracker); });
            check(!outside->analyzed(), "unqualified Hybrid path cannot publish analysis success");
            auto marked = read_query(connection); marked->set_analyzed();
            rejects<c::UnsupportedAnalysisPath>([&] { other_path.execute_and_check(marked, tracker); });
            rejects<c::UnsupportedAnalysisPath>([&] { other_path.execute(read_query(connection)); });
            unsupported_settings.resolution_services = missing;
            AnalyzerHost missing_other_path(manager, unsupported_settings);
            rejects<c::UnsupportedAnalysisPath>([&] { missing_other_path.execute_and_check(outside, tracker); });
        }
        settings.resolution_services = {};
        AnalyzerHost old_default(manager, settings);
        rejects<c::UnsupportedAnalysisPath>([&] { old_default.source_batches(); });
    }
    std::weak_ptr<d::Connection> weak_connection;
    decltype(c::CheckAnalysisSettings::set_operation_types_compatible) compatibility;
    {
        auto isolated=std::make_shared<d::Connection>(database);
        weak_connection=isolated;
        auto settings=make_native_read_analyzer_settings(isolated,manager,std::make_shared<Handler>(),conf,
            [](const std::string &left,const std::string &right) { return d::Identifier(left)==d::Identifier(right); });
        compatibility=settings.check_analysis.set_operation_types_compatible;
    }
    check(!weak_connection.expired() && compatibility(d::LogicalType::BIGINT,d::LogicalType::BIGINT,true),
        "standalone Union compatibility callback must retain its actual native connection");
    compatibility={};
    check(weak_connection.expired(),"Union compatibility callback must release its native connection");
}
} // namespace
int main() {
    try { d::DuckDB database(nullptr); auto connection = std::make_shared<d::Connection>(database); native_domain(*connection); window_profile(*connection); union_profile(*connection); coalesce_profile(*connection); original_analyzer(database,connection);
        std::cout << "Native read Analyzer default assembly and capability contracts passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
