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
#include "lemo/catalyst/analysis/apply_default_collation_to_string_type.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/collation_rules_runner.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
using Plan = LogicalPlan::Ptr;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &fragment) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected default-collation refusal");
}
Plan projection(Expression::Ptr value, Plan child = make<OneRowRelation>()) {
    return make<Project>(Project::ProjectList{make<Alias>(std::move(value),"result")},std::move(child));
}
void no_inherited_default() {
    AnalysisContext::reset();
    auto rule=make<ApplyDefaultCollationToStringType>();
    auto attribute = make<AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"),true);
    auto relation = make<LocalRelation>(LogicalPlan::Attributes{attribute});
    auto filter = make<Filter>(make<IsNotNull>(attribute),relation);
    auto plan = projection(attribute,filter);
    auto alias = planning_cast<const Alias>(planning_cast<const Project>(plan)->project_list()[0]);
    const auto output_id = alias->expr_id();
    check(rule->apply(plan) == plan && rule->apply(plan)->output()[0]->expr_id() == output_id,
        "source None branch preserves tree object and output identity");
    check(alias->child() == attribute && attribute->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR_COLLATION("nocase")),
        "existing bound native collation is never reset by an absent default");
    auto literal = make<Literal>(d::Value("text"));
    auto literal_plan = projection(literal);
    check(rule->apply(literal_plan) == literal_plan, "ordinary query literals do not acquire a fabricated default collation");
    auto scalar = projection(make<ScalarSubquery>(literal_plan));
    check(rule->apply(scalar) == scalar, "ordinary expression subquery remains the original permanent tree");
    rejects([&] { rule->apply({}); },"null ApplyDefaultCollationToStringType");
}
CatalogTable view_metadata() {
    return CatalogTable(TableIdentifier("v"),CatalogTableType::VIEW,CatalogStorageFormat{},PlanSchema{},
        {},{},{},"owner",0,0,"4.0.1",{},{},{},{},std::string("nocase"),{},false,true,{},{});
}
void unsupported_metadata_domains() {
    AnalysisContext::reset();
    auto rule=make<ApplyDefaultCollationToStringType>();
    auto command = make<NoopCommand>("ALTER TABLE",std::vector<std::string>{"t"});
    rejects([&] { rule->apply(command); },"DDL/command metadata adaptation");
    auto view = make<View>(view_metadata(),false,projection(make<Literal>(d::Value("v"))));
    rejects([&] { rule->apply(view); },"View default-collation adaptation");
    auto hidden_view = projection(make<ScalarSubquery>(view));
    rejects([&] { rule->apply(hidden_view); },"View default-collation adaptation");
}
// Probe only for source runner ordering. It is not a production type-cast rule.
class FollowingRule final : public Rule<LogicalPlan> {
    struct GCArgs{std::string name;std::tuple<int>fields;};friend struct NodeFactory<FollowingRule>;
    static GCArgs prepare(PlanningOwnerAccess &){return {"test.collation.following",{0}};}
public:
    FollowingRule(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name),true),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule<LogicalPlan>::Trace(v);fields_.Trace(v);}
    Ptr apply(const Ptr &plan)const override{++fields_.get<0>();return plan;}
    int calls()const{return fields_.get<0>();}
private:mutable PlanningFields<int>fields_;
};
void context_dispatch_and_runner() {
    AnalysisContext::reset();
    auto original = AnalysisContext::get();
    auto first = make<ApplyDefaultCollationToStringType>();
    auto following=make<FollowingRule>();
    auto runner=make<CollationRulesRunner>(first,following);
    auto plan = projection(make<Literal>(d::Value("text")));
    check(runner->apply(plan) == plan && following->calls() == 1,"real first rule enters the existing runner before its next rule");
    for (const auto &name : {"nocase","UTF8_BINARY",""}) {
        AnalysisContext::ViewMetadata metadata; metadata.collation = std::string(name);
        AnalysisContext::with_analysis_context(metadata,10,[&] {
            rejects([&] { runner->apply(plan); },"native inherited collation propagation");
            check(following->calls() == 1,"unsupported active context does not run a later rule or pretend None");
            check(AnalysisContext::get()->values().collation == metadata.collation,"rule does not mutate its analysis context");
        });
        check(AnalysisContext::get() == original && !original->values().collation,"scoped rejection restores the caller context");
    }
    check(runner->apply(plan) == plan && following->calls() == 2,"same rule handles a later ordinary query without retained context");
}
}

TEST(CatalystDefaultCollation, NoInheritedDefault) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { no_inherited_default(); });
}

TEST(CatalystDefaultCollation, UnsupportedMetadataDomains) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { unsupported_metadata_domains(); });
}

TEST(CatalystDefaultCollation, ContextDispatchAndRunner) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { context_dispatch_and_runner(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
