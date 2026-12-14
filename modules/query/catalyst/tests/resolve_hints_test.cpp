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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include <iostream>
#include <utility>
#include "lemo/catalyst/plans/logical/planning_native_hints.hpp"
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
using Expressions = Expression::Children;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto leaf() { return make_node<OneRowRelation>(); }
auto relation(std::vector<std::string> parts = {"db", "TaBlE"}) { return make_node<UnresolvedRelation>(std::move(parts)); }
auto integer(int n = 3) { return make_node<Literal>(duckdb::Value::INTEGER(n)); }
auto string(std::string s) { return make_node<Literal>(duckdb::Value(std::move(s))); }
auto attr(std::string s = "a") { return UnresolvedAttribute::quoted(std::move(s)); }
auto hint(std::string name, Expressions parameters = {}, Plan child = leaf()) {
    return make_node<UnresolvedHint>(std::move(name), std::move(parameters), std::move(child));
}
class Handler final:public HintErrorHandler {
    using StoredHints=std::vector<QualifiedNative<HintInfo>>;
    struct GCArgs{std::tuple<int,std::vector<std::vector<std::string>>,std::vector<std::string>,StoredHints> fields;};friend struct lemo::catalyst::NodeFactory<Handler>;static GCArgs prepare(PlanningOwnerAccess &){return {{0,std::vector<std::vector<std::string>>{},std::vector<std::string>{},StoredHints{}}};}
public:
    Handler(PlanningOwnerAccess &access,GCArgs &&args)noexcept:HintErrorHandler(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{HintErrorHandler::Trace(v);fields_.Trace(v);}
    int unmatched_calls()const{return fields_.get<0>();}std::set<std::vector<std::string>> unmatched()const{return {fields_.get<1>().begin(),fields_.get<1>().end()};}const std::vector<std::string> &unrecognized()const{return fields_.get<2>();}void clear_unrecognized()const{fields_.get<2>().clear();}
    std::vector<HintInfo> overridden()const{std::vector<HintInfo> result;for(const auto &hint:fields_.get<3>())result.push_back(hint.get());return result;}
    void hint_not_recognized(const std::string &name,const Expressions &)const override{fields_.get<2>().push_back(name);}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &parameters,const std::set<std::vector<std::string>> &names)const override{check(!parameters.empty() && std::any_cast<Expression::Ptr>(&parameters[0]),"callbacks retain original expression objects");++fields_.get<0>();fields_.get<1>().assign(names.begin(),names.end());}
    void join_not_found_for_join_hint(const HintInfo &)const override{throw std::runtime_error("unexpected join callback");}
    void join_hint_not_supported(const HintInfo &,const std::string &)const override{throw std::runtime_error("unexpected join callback");}
    void hint_overridden(const HintInfo &info)const override{fields_.get<3>().push_back(qualify_native(info));}
private:mutable PlanningFields<int,std::vector<std::vector<std::string>>,std::vector<std::string>,StoredHints> fields_;
};
class Calls final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Calls>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Calls(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
template<class F> void error(F action, const std::string &condition) {
    try { action(); throw std::runtime_error("invalid hint accepted"); }
    catch (const AnalysisException &e) { check(e.condition == condition && e.sql_state.empty(), "source error identity and absent legacy SQLSTATE"); }
}
void join_contract() {
    auto handler=make_node<Handler>();
    auto rule=make_node<ResolveHints::ResolveJoinStrategyHints>(handler);
    for (const auto strategy : JoinStrategyHint::strategies()) for (auto name : strategy.hint_aliases()) {
        for (auto &c : name) if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
        auto resolved = CurrentAccess::get().cast<const ResolvedHint>(rule->apply(hint(name, {}, relation())));
        check(resolved && resolved->hints().strategy == strategy && handler->unmatched_calls() == 0,
              "all strategy aliases are case insensitive; no-parameter hints wrap whole child");
    }
    auto child = relation();
    Origin origin; origin.line = 12;
    child = CurrentOrigin::with_origin(origin, [] { return relation(); });
    auto resolved = CurrentAccess::get().cast<const ResolvedHint>(rule->apply(hint("MAPJOIN", {string("table")}, child)));
    check(resolved && resolved->child() == child && resolved->origin().line == 12 && handler->unmatched().empty(),
          "tail matching and source target Origin");
    ResolveHintsSettings sensitive; auto access=CurrentAccess::get();sensitive.resolver=decltype(sensitive.resolver)::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});
    check(make_node<ResolveHints::ResolveJoinStrategyHints>(handler,sensitive)->apply(hint("BROADCAST", {attr("table")}, child)) == child && !handler->unmatched().empty(),
          "query resolver controls case sensitivity");
    auto union_plan = make_node<Union>(LogicalPlan::Children{relation({"db", "t"}), relation({"t"})});
    auto both = rule->apply(hint("MERGE", {attr("t")}, union_plan));
    check(CurrentAccess::get().cast<const ResolvedHint>(both->children()[0]) && CurrentAccess::get().cast<const ResolvedHint>(both->children()[1]),
          "short name matches each relation tail independent of catalog");
    auto first = rule->apply(hint("SHUFFLE_HASH", {string("db.t")}, union_plan));
    check(CurrentAccess::get().cast<const ResolvedHint>(first->children()[0]) && !CurrentAccess::get().cast<const ResolvedHint>(first->children()[1]),
          "multi-part hint excludes shorter relation");
    auto alias = make_node<SubqueryAlias>(AliasIdentifier("alias", {"db"}), child);
    check(rule->apply(hint("BROADCAST", {attr("TaBlE")}, alias)) == alias, "alias hides original relation");
    auto alias_hint = CurrentAccess::get().cast<const ResolvedHint>(rule->apply(hint("BROADCAST", {string("db.alias")}, alias)));
    check(alias_hint && alias_hint->child() == alias, "qualified alias matching");
    auto with = make_node<UnresolvedWith>(child, UnresolvedWith::Relations{});
    check(rule->apply(hint("BROADCAST", {attr("TaBlE")}, with)) == with, "WITH scope barrier");
    auto blocked = make_node<ResolvedHint>(union_plan, HintInfo{BROADCAST});
    check(rule->apply(hint("MERGE", {attr("t")}, blocked)) == blocked, "non-relation ResolvedHint is barrier");
    for (const Plan &target : {Plan(child), Plan(alias)}) {
        const auto previous_overrides = handler->overridden().size();
        auto existing = make_node<ResolvedHint>(target, HintInfo{SHUFFLE_MERGE});
        auto merged = CurrentAccess::get().cast<const ResolvedHint>(rule->apply(hint("MAPJOIN", {attr(target == child ? "TaBlE" : "alias")}, existing)));
        check(merged && merged->child() == target && merged->hints().strategy == BROADCAST && handler->overridden().size() == previous_overrides + 1 && handler->overridden().back().strategy == SHUFFLE_MERGE,
              "existing relation/alias hint merged; outer wins and reports overridden inner");
    }
    rule->apply(hint("MAPJOIN", {attr("TaBlE"), string("db.TaBlE")}, child));
    check(handler->unmatched().size() == 1, "Set.find records only one of overlapping identifier parameters");
    auto dotted = relation({"a.b"});
    check(bool(CurrentAccess::get().cast<const ResolvedHint>(rule->apply(hint("BROADCAST", {string("`a.b`")}, dotted)))), "join string uses attribute-name parser");
    auto equal_existing = make_node<ResolvedHint>(child, HintInfo{BROADCAST});
    auto equal_merged = CurrentAccess::get().cast<const ResolvedHint>(rule->apply(hint("MAPJOIN", {attr("TaBlE")}, equal_existing)));
    check(equal_merged && CurrentAccess::get().cast<const ResolvedHint>(equal_merged->child()), "source equal merge retains fastEquals recursion");
    rule->apply(hint("MERGE", {attr("TaBlE"), make_node<UnresolvedAttribute>(std::vector<std::string>{"db", "TaBlE"})}, child));
    check(handler->unmatched().size() == 1, "source find records one overlapping name, not every suffix-compatible parameter");
    auto unknown = hint("unknown", {integer()}, child);
    check(rule->apply(unknown) == unknown, "unrecognized hint left for later cleanup");
    error([&] { rule->apply(hint("MERGE", {integer()}, child)); }, "_LEGACY_ERROR_TEMP_1046");
    for (const auto &name : {u8"BROADCAſT", u8"REPARTıTıON", u8"未知提示"}) {
        try { rule->apply(hint(name)); throw std::runtime_error("non-ASCII hint silently ignored"); }
        catch (const UnsupportedAnalysisPath &) {}
        try { make_node<ResolveHints::ResolveCoalesceHints>()->apply(hint(name)); throw std::runtime_error("non-ASCII partition hint silently ignored"); }
        catch (const UnsupportedAnalysisPath &) {}
    }
    auto analyzed = hint("MERGE", {}, leaf()); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "resolve skips analyzed hints");
}
void partition_contract() {
    ResolveHintsSettings settings; settings.partition_expression_options.num_shuffle_partitions = 7;
    auto rule=make_node<ResolveHints::ResolveCoalesceHints>(settings);
    for (auto number : Expressions{make_node<Literal>(duckdb::Value::TINYINT(2)),
         make_node<Literal>(duckdb::Value::SMALLINT(2)), integer(2)}) {
        for (const auto &name : {"coalesce", "RePARTITION"}) {
            auto result = CurrentAccess::get().cast<const Repartition>(rule->apply(hint(name, {number})));
            check(result && result->num_partitions() == 2 && result->shuffle() == (std::string(name) != "coalesce"), "exact byte/short/int number and shuffle");
        }
    }
    auto column = attr();
    auto hash = CurrentAccess::get().cast<const RepartitionByExpression>(rule->apply(hint("REPARTITION", {column})));
    check(hash && !hash->opt_num_partitions() && hash->num_partitions() == 7 && hash->partition_expressions().at(0) == column, "query shuffle count and native unresolved column retained");
    auto range = CurrentAccess::get().cast<const RepartitionByExpression>(rule->apply(hint("REPARTITION_BY_RANGE", {integer(4), column})));
    const auto order = CurrentAccess::get().cast<const SortOrder>(range->partition_expressions().at(0));
    check(range->opt_num_partitions() == 4 && order && order->child() == column && order->direction() == SortDirection::ascending() && !order->native_binding(),
          "range constructs unbound ascending sort with default null ordering");
    for (const auto &name : {"REPARTITION", "REPARTITION_BY_RANGE"}) {
        auto empty = CurrentAccess::get().cast<const RepartitionByExpression>(rule->apply(hint(name)));
        check(empty && empty->partition_expressions().empty() && empty->num_partitions() == 7, "source permits empty partition hint");
    }
    auto rebalance = CurrentAccess::get().cast<const RebalancePartitions>(rule->apply(hint("REBALANCE", {integer(1), column})));
    check(rebalance && rebalance->opt_num_partitions() == 1 && rebalance->num_partitions() == 1, "rebalance preserves initial count");
    auto empty_rebalance = CurrentAccess::get().cast<const RebalancePartitions>(rule->apply(hint("REBALANCE")));
    check(empty_rebalance && empty_rebalance->num_partitions() == 7, "rebalance defaults query count");
    settings.adaptive_execution_enabled = false;
    auto invalid_rebalance = hint("REBALANCE", {make_node<Literal>(duckdb::Value::BIGINT(99))});
    check(make_node<ResolveHints::ResolveCoalesceHints>(settings)->apply(invalid_rebalance) == invalid_rebalance,
          "AQE-disabled rebalance is retained without parameter validation");
    for (const auto &parameters : std::vector<Expressions>{{}, {integer(), integer()}, {make_node<Literal>(duckdb::Value::BIGINT(3))},
        {make_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER))}})
        error([&] { rule->apply(hint("COALESCE", parameters)); }, "_LEGACY_ERROR_TEMP_1048");
    auto sort = make_node<SortOrder>(column, SortDirection::ascending());
    error([&] { rule->apply(hint("REPARTITION", {sort})); }, "_LEGACY_ERROR_TEMP_1127");
    error([&] { rule->apply(hint("REPARTITION_BY_RANGE", {sort})); }, "_LEGACY_ERROR_TEMP_1047");
    error([&] { rule->apply(hint("REPARTITION", {integer(), integer()})); }, "_LEGACY_ERROR_TEMP_1047");
    error([&] { rule->apply(hint("REBALANCE", {integer(), integer()})); }, "_LEGACY_ERROR_TEMP_1047");
    try { rule->apply(hint("COALESCE", {integer(0)})); throw std::runtime_error("zero accepted"); }
    catch (const std::invalid_argument &) {}
    try { rule->apply(hint("REPARTITION", {string("a")})); throw std::runtime_error("missing SQL parser accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
    auto calls=make_node<Calls>();auto access=CurrentAccess::get();
    settings.parse_multipart_identifier=decltype(settings.parse_multipart_identifier)::make(access,calls,[](PlanningOwnerAccess &,const PlanningBorrow<const Calls> &calls,const std::string &text){
        check(text == " a . `b.c` ", "SQL parser receives original spelling"); calls->increment();
        return std::vector<std::string>{"a", "b.c"};
    });
    auto parsed = CurrentAccess::get().cast<const RepartitionByExpression>(make_node<ResolveHints::ResolveCoalesceHints>(settings)->apply(hint("REPARTITION", {string(" a . `b.c` ")})));
    auto parsed_attr = CurrentAccess::get().cast<const UnresolvedAttribute>(parsed->partition_expressions().at(0));
    check(calls->value() == 1 && parsed_attr->name_parts() == std::vector<std::string>({"a", "b.c"}), "owned SQL parser boundary result retained without ad hoc split");
}
class Extension final : public Rule<LogicalPlan> {
    struct GCArgs{std::string name;};friend struct lemo::catalyst::NodeFactory<Extension>;static GCArgs prepare(PlanningOwnerAccess &){return {"test.HintExtension"};}
public:Extension(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)){}
    Ptr apply(const Ptr &p) const override {
        return p->resolve_operators_up([](const Ptr &n) -> std::optional<Ptr> {
            const auto h=CurrentAccess::get().cast<const UnresolvedHint>(n);
            if (h && h->name() == "extension") return make_node<ResolvedHint>(h->child(), HintInfo{SHUFFLE_HASH});
            return {};
        });
    }
};
class Host final : public Analyzer {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Host>;static GCArgs prepare(PlanningOwnerAccess &access,AnalyzerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
    std::vector<Batch> actual_batches() const { return batches(); }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("hint batch fixture has no complete checks"); }
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> hint_resolution_rules() const override { return {make_node<Extension>()}; }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("hint batch fixture has no views"); }
    std::vector<Batch> batches() const override { return {disable_hints_batch(), hints_batch(), remove_unresolved_hints_batch()}; }
};
void batch_and_cleanup_contract() {
    auto handler = make_node<Handler>();
    AnalyzerSettings settings; settings.hint_error_handler = handler; settings.rule_executor.testing = true;
    auto host=make_node<Host>(settings);
    auto batches = host->actual_batches();
    check(batches.size() == 3 && batches[0].name == "Disable Hints" && batches[0].strategy.kind == Host::Strategy::Kind::Once &&
        batches[1].name == "Hints" && batches[1].strategy.max_iterations == 100 && batches[1].rules.size() == 3 &&
        batches[1].rules[0]->rule_name() == "org.apache.spark.sql.catalyst.analysis.ResolveHints$ResolveJoinStrategyHints" &&
        batches[1].rules[1]->rule_name() == "org.apache.spark.sql.catalyst.analysis.ResolveHints$ResolveCoalesceHints" &&
        batches[1].rules[2]->rule_name() == "test.HintExtension" && batches[2].name == "Remove Unresolved Hints", "real source batch parts and extension order");
    auto unknown = hint("unknown", {}, leaf());
    auto input = make_node<SubqueryAlias>("x", hint("COALESCE", {integer(2)}, hint("extension", {}, unknown)));
    auto result = AnalysisHelperContext::mark_in_analyzer([&] { return host->execute(input); });
    check(!result->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_HINT) &&
          CurrentAccess::get().cast<const Repartition>(result->children()[0]) && handler->unrecognized() == std::vector<std::string>{"unknown"},
          "source rules then extension then late unknown cleanup; nested hint terminates");
    settings.hints.disable_hints = true;
    handler->clear_unrecognized();
    auto disabled = make_node<Host>(settings)->execute(hint("MERGE", {}, hint("COALESCE", {integer(2)})));
    check(CurrentAccess::get().cast<const OneRowRelation>(disabled) && handler->unrecognized() == std::vector<std::string>({"COALESCE", "MERGE"}),
          "disable uses same bottom-up diagnostic cleanup before resolution");
    auto analyzed = hint("unknown"); analyzed->set_analyzed();
    check(make_node<ResolveHints::RemoveAllHints>(handler)->apply(analyzed) == analyzed, "cleanup skips analyzed plans");
    try { make_node<Host>(AnalyzerSettings{})->actual_batches(); throw std::runtime_error("missing handler accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
}
} // namespace

TEST(CatalystResolveHints, JoinContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { join_contract(); });
}

TEST(CatalystResolveHints, PartitionContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { partition_contract(); });
}

TEST(CatalystResolveHints, BatchAndCleanupContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { batch_and_cleanup_contract(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
