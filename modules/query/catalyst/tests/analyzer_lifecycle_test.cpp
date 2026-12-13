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
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
template<class T,class... Args> auto make(Args&&... args) { auto access=CurrentAccess::get(); return NodeFactory<T>::make(access,std::forward<Args>(args)...); }
template<class Callback,class Captures,class Fn> Callback closure(const Captures &captures,Fn fn) { auto access=CurrentAccess::get(); return Callback::make(access,captures,fn); }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
AnalysisException user_error(std::string condition = "USER_ERROR", std::string message = "user error") {
    Origin origin; origin.line = 9;
    return {std::move(condition), "42601", {{"detail", "kept"}}, origin, std::move(message)};
}
template<class Error, class F> void rejects(F action, const char *text) {
    try { action(); } catch (const Error &error) {
        check(std::string(error.what()).find(text) != std::string::npos, "expected error identity/message"); return;
    }
    throw std::runtime_error("missing failure");
}
class DerivedError : public AnalysisException {
public:
    DerivedError() : AnalysisException(user_error("DERIVED")) {}
    explicit DerivedError(PlanningFailureHandle handle) : AnalysisException(std::move(handle)) {}
    bool is_exact_failure_source() const noexcept override { return typeid(*this)==typeid(DerivedError); }
    PlanningFailure::Ptr capture_into(PlanningOwnerAccess &access) const override { return capture_exact<DerivedError>(access); }
    const int token = 17;
};
class Checker final : public lemo::execution::PlanningHeapObject, public CheckAnalysis {
public:
    using Body = PlanningClosure<void(const Plan &)>;
private:
    using BodyStored = typename FieldCodec<Body>::Stored;
    struct GCArgs { GCBase base; std::tuple<BodyStored,int> fields; };
    friend struct NodeFactory<Checker>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return {prepare_base(access,{},{}),{FieldCodec<Body>::store(access,{}),0}}; }
public:
    Checker(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);fields_.Trace(v); }
    void set_body(Body body) const { auto access=CurrentAccess::get();fields_.get<0>()=FieldCodec<Body>::store(access,std::move(body)); }
    int calls() const { return fields_.get<1>(); }
    template<class Error> void set_error(Error error,std::optional<int> priority={}) const {set_preempted_error(std::move(error),priority);}
    auto error() const {return preempted_error();}
    void clear_error() const {clear_preempted_error();}
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("fixture has no view lookup"); }
    void check_analysis0(const Plan &plan) const override {
        ++fields_.get<1>();
        check(!preempted_error(), "stale deferred error cleared before check body");
        auto access=CurrentAccess::get();const auto body=FieldRead<BodyStored>::read(access,fields_.get<0>());
        if(body)body(plan);
    }
private: mutable PlanningFields<BodyStored,int> fields_;
};
void priorities() {
    auto errors = make<Checker>();
    check(!errors->error(), "initial deferred error absent");
    errors->set_error(CatalystInternalError("internal", {}));
    errors->set_error(user_error());
    errors->set_error(user_error("LATER", "later"));
    try { [&] { auto access=CurrentAccess::get(); PlanningFailure::rethrow(access,errors->error()); }(); }
    catch (const AnalysisException &error) { check(error.condition == "USER_ERROR", "higher default priority wins; ties retain first"); }
    errors->set_error(DerivedError{}, 3);
    try { [&] { auto access=CurrentAccess::get(); PlanningFailure::rethrow(access,errors->error()); }(); }
    catch (const DerivedError &error) { check(error.token == 17, "deferred exception retains dynamic type"); }
    errors->clear_error(); check(!errors->error(), "clear removes deferred error");
    errors->set_error(user_error("FIRST"), -2);
    errors->set_error(user_error("SECOND"), -1);
    try { [&] { auto access=CurrentAccess::get(); PlanningFailure::rethrow(access,errors->error()); }(); }
    catch (const AnalysisException &error) { check(error.condition == "SECOND", "explicit priorities including negatives"); }
}
// Exercises a virtual schema failure during real InlineCTE preparation.
// No SQL source lookup or default checker is supplied by this fixture.
class OutputFailureFixture final : public LeafNode {
public:
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<OutputFailureFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,bool analysis) {return {capture_origin(),prepare_children(access,{}),{analysis}};}
public:
    OutputFailureFixture(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {
        if (fields_.get<0>()) throw user_error("PREPARATION_ERROR", "preparation failure");
        throw std::runtime_error("ordinary preparation failure");
    }
    std::string node_name() const override { return "OutputFailureFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return make<OutputFailureFixture>(fields_.get<0>()); }
    Ptr copy_with_children(Children) const override { return make<OutputFailureFixture>(fields_.get<0>()); }
    bool same_parameters(const LogicalPlan &other) const override { return fields_.get<0>() == static_cast<const OutputFailureFixture &>(other).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
private:
    PlanningFields<bool> fields_;
};
void preparation_failures() {
    for (const bool analysis : {true, false}) {
        auto source = make<OutputFailureFixture>(analysis);
        auto definition = make<CTERelationDef>(source);
        auto reference = make<CTERelationRef>(definition->id(),true,LogicalPlan::Attributes{},false);
        auto original = make<WithCTE>(reference,WithCTE::Definitions{definition});
        auto checker = make<Checker>();
        checker->set_error(user_error("STALE"));
        try { checker->check_analysis(original); throw std::logic_error("missing preparation failure"); }
        catch (const ExtendedAnalysisException &error) {
            check(analysis && error.condition == "PREPARATION_ERROR" && CurrentAccess::get().borrow(error.plan()) == original,
                  "preparation AnalysisException carries original plan");
        } catch (const std::runtime_error &error) {
            check(!analysis && std::string(error.what()) == "ordinary preparation failure",
                  "non-analysis preparation failure retains original type/message");
        }
        check(checker->calls() == 0 && !original->analyzed() && !definition->analyzed() && !reference->analyzed(),
              "preparation failure skips check body and original analyzed mark");
        check(static_cast<bool>(checker->error()), "preparation failure precedes source deferred-error cleanup");
    }
}
Plan filter_plan() { return make<Filter>(Literal::true_literal(), make<OneRowRelation>()); }
void lifecycle() {
    static_assert(std::is_abstract_v<CheckAnalysis> && std::is_abstract_v<Analyzer>, "partial default analyzers must not be constructible");
    static_assert(!std::is_copy_constructible_v<Checker>, "checker error state belongs to one instance");
    auto checker = make<Checker>();
    auto good = filter_plan();
    checker->set_error(user_error("STALE"));
    checker->check_analysis(good);
    check(checker->calls() == 1 && good->analyzed() && good->children()[0]->analyzed(), "only successful check recursively marks original plan");
    check(!checker->error(), "successful check clears error heap");
    auto failed = filter_plan();
    checker->set_body(closure<Checker::Body>(std::tuple{checker}, [](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Checker>> &captures,const Plan &) {
        std::get<0>(captures)->set_error(user_error("DEFERRED"));
        throw user_error("IMMEDIATE", "immediate");
    }));
    try { checker->check_analysis(failed); throw std::logic_error("missing failure"); }
    catch (const ExtendedAnalysisException &error) {
        check(error.condition == "IMMEDIATE" && error.sql_state == "42601" && error.parameters.at("detail") == "kept" && error.origin.line == 9,
              "immediate error outranks deferred and retains structured identity");
        check(CurrentAccess::get().borrow(error.plan()) == failed && error.get_simple_message() == "immediate" && error.get_message().find("Filter") != std::string::npos,
              "checked plan attachment and simple/annotated diagnostic separation");
        ExtendedAnalysisException again(error, failed);
        check(again.get_simple_message() == "immediate", "re-annotation does not embed previous plan into simple message");
    }
    check(!failed->analyzed() && !failed->children()[0]->analyzed() && !checker->error(), "immediate failure clears heap and leaves entire plan unchecked");
    checker->set_body(closure<Checker::Body>(std::tuple{checker}, [](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Checker>> &captures,const Plan &) { std::get<0>(captures)->set_error(user_error("DEFERRED", "deferred")); }));
    rejects<ExtendedAnalysisException>([&] { checker->check_analysis(failed); }, "deferred");
    check(!failed->analyzed() && !checker->error(), "deferred failure prevents analyzed and is cleared");
    checker->set_body(closure<Checker::Body>(std::tuple{checker}, [](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Checker>> &captures,const Plan &) { std::get<0>(captures)->set_error(CatalystInternalError("internal", {})); }));
    rejects<CatalystInternalError>([&] { checker->check_analysis(failed); }, "internal");
    checker->set_body(closure<Checker::Body>(std::tuple<>{}, [](PlanningOwnerAccess &,const std::tuple<> &,const Plan &) { throw std::runtime_error("ordinary failure"); }));
    rejects<std::runtime_error>([&] { checker->check_analysis(failed); }, "ordinary failure");
    check(!failed->analyzed() && !checker->error(), "non-analysis exceptions propagate without accepting plan");
    auto definition = make<CTERelationDef>(make<OneRowRelation>(), 12);
    auto cte = make<WithCTE>(make<OneRowRelation>(), WithCTE::Definitions{definition});
    const auto before = checker->calls();
    checker->set_body(closure<Checker::Body>(std::tuple{definition}, [](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const CTERelationDef>> &captures,const Plan &checked) {
        const auto definition=std::get<0>(captures);
        const auto *with = dynamic_cast<const WithCTE *>(&*checked);
        check(with && with->cte_defs().at(0) == definition, "dangling definition reaches check body unchanged");
        throw user_error("DANGLING_FAILURE", "dangling check failure");
    }));
    rejects<ExtendedAnalysisException>([&] { checker->check_analysis(cte); }, "dangling check failure");
    check(checker->calls() == before + 1 && !cte->analyzed() && !definition->analyzed(), "failed dangling check prevents analyzed mark");
    auto used_ref = make<CTERelationRef>(definition->id(), true, definition->output(), false);
    auto used = make<WithCTE>(used_ref, WithCTE::Definitions{definition});
    checker->set_body(closure<Checker::Body>(std::tuple{definition,used}, [](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const CTERelationDef>,PlanningBorrow<const WithCTE>> &captures,const Plan &checked) {
        const auto definition=std::get<0>(captures);const auto used=std::get<1>(captures);
        check(checked == definition->child() && !used->analyzed(), "check body sees inlined plan before original acceptance");
    }));
    checker->check_analysis(used);
    check(used->analyzed() && used_ref->analyzed() && definition->analyzed(), "success marks original CTE tree, not only inlined result");
    checker->set_body({});
    checker->check_analysis(failed);
    check(failed->analyzed() && !checker->error(), "checker can be reused after all failure kinds");
}
class Observe final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name;std::tuple<cppgc::Member<const QueryPlanningTracker>,bool,int> fields; };
    friend struct NodeFactory<Observe>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const QueryPlanningTracker> tracker,bool changing) {return {"AnalyzerLifecycleProbe",{access.member(tracker),changing,0}};}
public:
    Observe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Rule(access,std::move(args.name)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Rule<LogicalPlan>::Trace(v);fields_.Trace(v);}
    int calls() const {return fields_.get<2>();}
    Ptr apply(const Ptr &plan) const override {
        ++fields_.get<2>();auto access=CurrentAccess::get();const auto tracker=access.local(fields_.get<0>());
        check(QueryPlanningTracker::get() == &*tracker && AnalysisContext::get()->values().catalog_and_namespace.empty(),
              "Analyzer executes through tracker inside fresh analysis context");
        return fields_.get<1>() ? make<SubqueryAlias>("step" + std::to_string(calls()), plan) : plan;
    }
private:mutable PlanningFields<cppgc::Member<const QueryPlanningTracker>,bool,int> fields_;
};
// Explicit lifecycle fixture, not a default Analyzer or a Hybrid implementation.
class AnalyzerFixture final : public Analyzer {
    struct GCArgs {BaseGCArgs base;std::tuple<cppgc::Member<const Observe>> fields;};
    friend struct NodeFactory<AnalyzerFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Observe> rule,AnalyzerSettings settings) {return {prepare_base(access,{},std::move(settings)),{access.member(rule)}};}
public:
    AnalyzerFixture(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Analyzer::Trace(v);fields_.Trace(v);}
    void check_analysis0(const Ptr &) const override {}
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("fixture has no view lookup"); }
    Ptr execute_and_check(const Ptr &, const QueryPlanningTracker &) const override { throw UnsupportedAnalysisPath("fixture has no HybridAnalyzer"); }
protected:
    std::vector<Batch> batches() const override {auto access=CurrentAccess::get();return {{"ResolutionProbe", analyzer_fixed_point(), {access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const Observe>> fields_;
};
// Explicit observation host, matching the existing SQLConf scope fixtures.
class ConfigurationRuntime final : public lemo::sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
void inherited_configuration_scope() {
    namespace sql = lemo::sql::internal;
    static_assert(std::is_convertible_v<Analyzer *, SQLConfHelper *>,
                  "Analyzer publicly exposes its source SQLConfHelper contract");
    static_assert(std::is_same_v<decltype(std::declval<const Analyzer &>().conf()), sql::SQLConf::Ptr>);
    sql::SQLConf::set_runtime(std::make_shared<ConfigurationRuntime>());
    auto tracker = make<QueryPlanningTracker>();
    auto analyzer = make<AnalyzerFixture>(make<Observe>(tracker, false), AnalyzerSettings{});
    const auto fallback = analyzer->conf();
    auto outer = std::make_shared<sql::SQLConf>();
    auto inner = std::make_shared<sql::SQLConf>();
    const std::string key = "spark.sql.analyzer.maxIterations";
    outer->set_conf_string(key, "17");
    inner->set_conf_string(key, "29");
    sql::SQLConf::with_existing_conf(outer, [&] {
        check(analyzer->conf() == outer && analyzer->conf()->analyzer_max_iterations() == 17,
              "preconstructed Analyzer reads the current outer SQLConf");
        sql::SQLConf::with_existing_conf(inner, [&] {
            check(analyzer->conf() == inner && analyzer->conf()->analyzer_max_iterations() == 29,
                  "same Analyzer reads nested SQLConf rather than construction configuration");
            analyzer->conf()->set_conf_string(key, "31");
            check(inner->analyzer_max_iterations() == 31 && analyzer->conf()->analyzer_max_iterations() == 31,
                  "inherited conf exposes live updates to the active SQLConf");
        });
        check(analyzer->conf() == outer && analyzer->conf()->analyzer_max_iterations() == 17,
              "nested SQLConf exit restores outer identity and value");
        bool propagated = false;
        try {
            sql::SQLConf::with_existing_conf(inner, [&] {
                check(analyzer->conf()->analyzer_max_iterations() == 31, "nested scope retains its live update");
                throw std::runtime_error("configuration scope probe");
            });
        } catch (const std::runtime_error &error) {
            propagated = std::string(error.what()) == "configuration scope probe";
        }
        check(propagated && analyzer->conf() == outer, "exception propagates and nested exit restores outer SQLConf");
    });
    check(analyzer->conf() == fallback, "outer scope exit restores the prior SQLConf");
    // The process host remains installed; SQLConf rejects a null runtime.
}
void analyzer_entry() {
    auto tracker = make<QueryPlanningTracker>();
    auto rule = make<Observe>(tracker, false);
    auto analyzer = make<AnalyzerFixture>(rule, AnalyzerSettings{});
    rejects<UnsupportedAnalysisPath>([&] { analyzer->catalog_manager(); }, "CatalogManager");
    const RuleExecutor<LogicalPlan> &base = *analyzer;
    auto input = make<OneRowRelation>();
    AnalysisContext::ViewMetadata view; view.catalog_and_namespace = {"outer"};
    AnalysisContext::with_analysis_context(view, 4, [&] {
        const auto previous = AnalysisContext::get();
        check(base.execute_and_track(input, *tracker) == input && rule->calls() == 1, "Analyzer entry uses source context and converges");
        check(!input->analyzed() && AnalysisContext::get() == previous && QueryPlanningTracker::get() == nullptr,
              "execute leaves checking/status authority outside RuleExecutor");
        rejects<UnsupportedAnalysisPath>([&] { analyzer->execute_and_check(input, *tracker); }, "HybridAnalyzer");
        auto attribute = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        auto invalid = make<LocalRelation>(LogicalPlan::Attributes{attribute, attribute->with_data_type(duckdb::LogicalType::VARCHAR)});
        AnalyzerSettings checked_settings; checked_settings.rule_executor.full_validation = true;
        auto checked = make<AnalyzerFixture>(rule, checked_settings);
        rejects<PlanValidationError>([&] { checked->execute_and_track(invalid, *tracker); }, "different data types");
        check(!invalid->analyzed() && AnalysisContext::get() == previous && QueryPlanningTracker::get() == nullptr,
              "source ExprId integrity hook runs before rules and restores state on failure");
        auto changing = make<Observe>(tracker, true);
        auto limited = make<AnalyzerFixture>(changing, AnalyzerSettings{});
        const auto previous_conf = limited->conf();
        auto conf = std::make_shared<lemo::sql::internal::SQLConf>();
        lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
            conf->set_conf_string("spark.sql.analyzer.maxIterations", "2");
            rejects<std::runtime_error>([&] { limited->execute_and_track(input, *tracker); }, "spark.sql.analyzer.maxIterations");
            check(changing->calls() == 2, "actual Analyzer execution obeys the active two-iteration limit");
            conf->set_conf_string("spark.sql.analyzer.maxIterations", "4");
            rejects<std::runtime_error>([&] { limited->execute_and_track(input, *tracker); }, "spark.sql.analyzer.maxIterations");
            check(changing->calls() == 6, "same Analyzer reads the updated four-iteration limit on its next execution");
        });
        check(limited->conf() == previous_conf && AnalysisContext::get() == previous &&
              !input->analyzed() && QueryPlanningTracker::get() == nullptr,
              "nonconvergence restores SQLConf, query context and tracker without accepting plan");
    });
}
}

TEST(CatalystAnalyzerLifecycle, InheritedConfigurationScope) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        inherited_configuration_scope();
    });
}

TEST(CatalystAnalyzerLifecycle, Priorities) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        priorities();
    });
}

TEST(CatalystAnalyzerLifecycle, Lifecycle) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        lifecycle();
    });
}

TEST(CatalystAnalyzerLifecycle, PreparationFailures) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        preparation_failures();
    });
}

TEST(CatalystAnalyzerLifecycle, AnalyzerEntry) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        analyzer_entry();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
