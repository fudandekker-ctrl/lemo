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
#include "lemo/catalyst/plans/logical/as_of_join.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/optimizer/rewrite_as_of_join.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_as_of_join.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <array>
#include <iostream>
#include <set>
#include <unordered_set>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto create(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Plan=LogicalPlan::Ptr;
using Expr=Expression::Ptr;
namespace d=duckdb;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class Exception,class F> void rejects(F action,const char *message) {
    bool rejected=false;try {action();}catch(const Exception &) {rejected=true;}check(rejected,message);
}
auto integer(int value) {return create<Literal>(d::Value::INTEGER(value));}
auto boolean(bool value) {return create<Literal>(d::Value::BOOLEAN(value));}
struct Fixture {
    PlanningBorrow<const AttributeReference> lt=create<AttributeReference>("left_time",d::LogicalType::INTEGER,false);
    PlanningBorrow<const AttributeReference> lk=create<AttributeReference>("left_key",d::LogicalType::INTEGER,false);
    PlanningBorrow<const AttributeReference> rt=create<AttributeReference>("right_time",d::LogicalType::INTEGER,false);
    PlanningBorrow<const AttributeReference> rk=create<AttributeReference>("right_key",d::LogicalType::INTEGER,false);
    Plan left=create<LocalRelation>(LogicalPlan::Attributes{lt,lk});
    Plan right=create<LocalRelation>(LogicalPlan::Attributes{rt,rk});
};
void descriptor_contracts() {
    Fixture f;
    auto asof=boolean(true),condition=boolean(false),assertion=boolean(true);auto order=integer(7);
    auto type=create<LeftOuter>();
    auto node=create<AsOfJoin>(f.left,f.right,asof,condition,type,order,assertion);
    check(node->left()==f.left && node->right()==f.right && node->as_of_condition()==asof && node->condition()==std::optional<Expr>(condition) &&
        node->join_type()==type && node->order_expression()==order && node->tolerance_assertion()==std::optional<Expr>(assertion),"all seven source constructor fields retained");
    check(node->resolved() && node->duplicate_resolved() && node->expressions().size()==4 &&
        node->tree_pattern_bits().contains_pattern(TreePattern::AS_OF_JOIN),"typed AsOf leaf-expression domain and pattern");
    auto output=node->output();
    check(output.size()==4 && output[0]==f.lt && output[1]==f.lk && output[2]->expr_id()==f.rt->expr_id() && output[2]->nullable() &&
        !f.rt->nullable(),"LeftOuter output relaxes only right nullability and preserves identities");
    auto inner=create<AsOfJoin>(f.left,f.right,asof,std::nullopt,create<Inner>(),order,std::nullopt);
    check(inner->output().at(2)==f.rt && !inner->output().at(2)->nullable() && inner->expressions().size()==2,"Inner retains original right attributes and optional field shape");
    auto copied=cast<const AsOfJoin>(node->with_new_children({create<OneRowRelation>(),f.right}));
    check(copied && copied->right()==f.right && copied->left()!=f.left && copied->as_of_condition()==asof && copied->condition()==node->condition() &&
        copied->join_type()==type && copied->order_expression()==order && copied->tolerance_assertion()==node->tolerance_assertion() && node->left()==f.left,"immutable child rebuild keeps every non-child field");
    auto changed=cast<const AsOfJoin>(node->transform_expressions([&](const Expr &e)->std::optional<Expr> {
        if(e==order)return integer(8);return {};
    }));
    check(changed && changed->order_expression()->fast_equals(*integer(8)) && changed->condition()==node->condition() &&
        changed->as_of_condition()==asof && changed->tolerance_assertion()==node->tolerance_assertion() && node->order_expression()==order,"constructor expression-order reconstruction and immutable source");
    auto same=create<AsOfJoin>(f.left,f.right,asof,condition,type,order,assertion);
    check(node->fast_equals(*same) && node->hash_code()==same->hash_code() && !node->fast_equals(*changed),"source field value identity");
    rejects<std::invalid_argument>([&]{create<AsOfJoin>(f.left,f.right,asof,std::nullopt,create<RightOuter>(),order,std::nullopt);},"unsupported asof join type rejected");
    rejects<std::invalid_argument>([&]{create<AsOfJoin>(f.left,f.right,Expr{},std::nullopt,type,order,std::nullopt);},"null asof predicate rejected");
    check(!create<AsOfJoin>(f.left,f.left,asof,std::nullopt,type,order,std::nullopt)->duplicate_resolved() &&
        !create<AsOfJoin>(f.left,f.left,asof,std::nullopt,type,order,std::nullopt)->resolved(),"shared attribute identities reject un-deduplicated join");
    check(!create<AsOfJoin>(f.left,f.right,integer(1),std::nullopt,type,order,std::nullopt)->resolved() &&
        !create<AsOfJoin>(f.left,f.right,asof,integer(1),type,order,std::nullopt)->resolved(),"both predicate fields require BOOLEAN");
    check(!create<AsOfJoin>(create<UnresolvedRelation>(std::vector<std::string>{"unresolved"}),f.right,asof,std::nullopt,type,order,std::nullopt)->resolved(),"unresolved child is not accepted");
    check(!create<AsOfJoin>(f.left,f.right,asof,std::nullopt,type,order,boolean(false))->resolved() &&
        !create<AsOfJoin>(f.left,f.right,asof,std::nullopt,type,order,create<Literal>(d::Value(d::LogicalType::BOOLEAN)))->resolved(),"false and NULL assertions never publish resolved plan");
}
void factory_contracts(std::shared_ptr<d::Connection> connection,const PlanningBorrow<const lemo::NativeAsOfJoinBackend> &backend) {
    Fixture f;
    lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    const std::array<AsOfJoinDirection,3> directions{Backward,Forward,Nearest};
    // Direct expected truth sets from basicLogicalOperators.scala:2166–2191.
    // Values cover both tolerance endpoints, the exact match and either side.
    const std::array<std::array<std::set<int>,2>,3> unlimited{
        std::array<std::set<int>,2>{std::set<int>{7,8,9},std::set<int>{7,8,9,10}},
        std::array<std::set<int>,2>{std::set<int>{11,12,13},std::set<int>{10,11,12,13}},
        std::array<std::set<int>,2>{std::set<int>{7,8,9,11,12,13},std::set<int>{7,8,9,10,11,12,13}}};
    const std::array<std::array<std::set<int>,2>,3> bounded{
        std::array<std::set<int>,2>{std::set<int>{9},std::set<int>{8,9,10}},
        std::array<std::set<int>,2>{std::set<int>{11},std::set<int>{10,11,12}},
        std::array<std::set<int>,2>{std::set<int>{9,11},std::set<int>{8,9,10,11,12}}};
    const std::array<std::array<int,7>,3> distance{{{{3,2,1,0,-1,-2,-3}},{{-3,-2,-1,0,1,2,3}},{{3,2,1,0,1,2,3}}}};
    for(size_t direction=0;direction<directions.size();++direction)for(int exact=0;exact<2;++exact)for(int limited=0;limited<2;++limited)for(int right=7;right<=13;++right) {
        auto raw=AsOfJoin::create(f.left,f.right,integer(10),integer(right),std::nullopt,create<Inner>(),
            limited?std::optional<Expr>(integer(2)):std::nullopt,bool(exact),directions[direction],*backend);
        auto prepared=backend->bind(raw);
        check(prepared->resolved(),"native preparation binds source comparison and tolerance assertion before resolved");
        const auto value=compiler.evaluate_constant(prepared->as_of_condition());
        const bool expected=(limited?bounded:unlimited)[direction][exact].count(right)!=0;
        check(!value.IsNull() && value.GetValue<bool>()==expected,"source factory direction/exact/tolerance boundary truth table");
        check(compiler.evaluate_constant(prepared->order_expression()).GetValue<int32_t>()==distance[direction][right-7],"direction ordering expression is DuckDB-computed distance");
        if(limited)check(cast<const Literal>(prepared->tolerance_assertion().value()) && prepared!=raw,"native tolerance assertion folds without evaluator retained in LP");
    }
    for(const auto direction:directions)for(bool exact:{false,true}) {
        auto zero=backend->bind(AsOfJoin::create(f.left,f.right,integer(10),integer(10),std::nullopt,create<Inner>(),integer(0),exact,direction,*backend));
        check(zero->resolved() && compiler.evaluate_constant(zero->as_of_condition()).GetValue<bool>()==exact,"zero tolerance admits only allowed exact match");
    }
    auto rule=create<RewriteAsOfJoin>(backend);
    for(const auto &tolerance:Expression::Children{integer(-1),create<Literal>(d::Value(d::LogicalType::INTEGER)),f.lt}) {
        auto invalid=backend->bind(AsOfJoin::create(f.left,f.right,f.lt,f.rt,std::nullopt,create<Inner>(),tolerance,true,Backward,*backend));
        check(!invalid->resolved(),"negative, NULL or non-foldable tolerance is not accepted");
        rejects<std::invalid_argument>([&]{rule->apply(invalid);},"unqualified tolerance cannot leak into rewritten native aggregate");
    }
    auto raw=AsOfJoin::create(f.left,f.right,f.lt,f.rt,std::nullopt,create<Inner>(),integer(2),true,Backward,*backend);
    check(!raw->resolved(),"unbound comparison/assertion path is explicit unresolved");
    const auto rebound = backend->bind(raw);
    check(rebound != raw && rebound->resolved() && !raw->resolved(),
        "native binding publishes a fresh resolved plan after the original cached false");
    rejects<std::invalid_argument>([&]{rule->apply(raw);},"rewrite requires prepared analyzed inputs");
}
std::unordered_set<ExprId,ExprIdHash> outer_ids(const Expr &e) {
    std::unordered_set<ExprId,ExprIdHash> ids;
    e->foreach([&](const Expr &n){if(const auto outer=cast<const OuterReference>(n))ids.insert(outer->expr_id());});
    return ids;
}
class Checker final : public lemo::execution::PlanningHeapObject,public CheckAnalysis {
    struct GCArgs {GCBase base;};friend struct NodeFactory<Checker>;
    static GCArgs prepare(PlanningOwnerAccess &access,CheckAnalysisSettings settings) {return {prepare_base(access,{},std::move(settings))};}
public:
    Checker(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);}
protected:
    bool is_view(const std::vector<std::string> &) const override {return false;}
};
void analysis_contracts(lemo::NativePlanningConnection lease,const PlanningBorrow<const lemo::NativeAsOfJoinBackend> &backend) {
    Fixture f;auto connection=lease.get();
    lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq(f.left->output()));
    CheckAnalysisSettings settings;
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,LogicalPlan::Attributes>;
    settings.constant_evaluator=closure<ConstantEvaluator>(Captures{qualify_native(lease),f.left->output()},[](PlanningOwnerAccess &,const Captures &captures,const Expr &e) {
        lemo::CatalystExpressionCompiler compiler(*std::get<0>(captures).get().get(),AttributeSeq(std::get<1>(captures)));return compiler.evaluate_for_folding(e);
    });
    auto checker=create<Checker>(settings);
    auto plan=[&](Expr condition,std::optional<Expr> assertion,Plan right) {
        return create<AsOfJoin>(f.left,std::move(right),boolean(true),condition,create<Inner>(),integer(0),std::move(assertion));
    };
    auto analysis_error=[&](const Plan &p,const std::string &condition) {
        bool rejected=false;
        try {checker->check_analysis0(p);}catch(const AnalysisException &e) {
            rejected=true;check(e.condition==condition && e.sql_state=="42604" && e.parameters.empty(),"source AsOf structured tolerance error identity");
        }
        check(rejected,"expected AsOf analysis error");
    };
    auto internal=[&](const Plan &p,const std::string &message) {
        bool rejected=false;
        try {checker->check_analysis0(p);}catch(const CatalystInternalError &e) {
            rejected=true;check(e.condition=="INTERNAL_ERROR" && std::string(e.what()).find(message)!=std::string::npos,"source AsOf internal guard category");
        }
        check(rejected,"expected AsOf internal guard");
    };
    auto nonfoldable=compiler.bind_comparison(create<GreaterThanOrEqual>(f.lt,integer(0)));
    // Match mutually exclusive source case ordering: invalid optional condition
    // precedes tolerance; tolerance precedes the later duplicate-reference case.
    internal(plan(integer(1),boolean(false),f.right),"join condition");
    analysis_error(plan(boolean(true),nonfoldable,f.left),"AS_OF_JOIN.TOLERANCE_IS_UNFOLDABLE");
    analysis_error(plan(boolean(true),boolean(false),f.right),"AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE");
    analysis_error(plan(boolean(true),create<Literal>(d::Value(d::LogicalType::BOOLEAN)),f.right),"AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE");
    internal(plan(boolean(true),std::nullopt,f.left),"conflicting references in AsOfJoin");
    auto valid=backend->bind(AsOfJoin::create(f.left,f.right,f.lt,f.rt,std::nullopt,create<Inner>(),integer(2),true,Backward,*backend));
    checker->check_analysis0(valid);
    auto self=create<AsOfJoin>(f.left,f.left,boolean(true),std::nullopt,create<Inner>(),integer(0),std::nullopt);
    auto deduplicated=cast<const AsOfJoin>(create<DeduplicateRelations>()->apply(self));
    check(deduplicated && deduplicated->duplicate_resolved() && deduplicated->resolved() &&
        deduplicated->left()->output().at(0)->expr_id()==f.lt->expr_id() && deduplicated->right()->output().at(0)->expr_id()!=f.lt->expr_id() &&
        !self->duplicate_resolved(),"source AsOf self-join consumer deduplicates only right relation and retains original");
}
void rewrite_contracts(const PlanningBorrow<const lemo::NativeAsOfJoinBackend> &backend) {
    Fixture f;auto rule=create<RewriteAsOfJoin>(backend);
    check(rule->rule_name()=="org.apache.spark.sql.catalyst.optimizer.RewriteAsOfJoin","source canonical rule identity");
    auto make=[&](JoinType::Ptr type){return backend->bind(AsOfJoin::create(f.left,f.right,f.lt,f.rt,create<EqualTo>(f.lk,f.rk),std::move(type),integer(2),true,Backward,*backend));};
    for(bool left_outer:{false,true}) {
        auto source=make(left_outer?JoinType::Ptr(create<LeftOuter>()):JoinType::Ptr(create<Inner>()));
        check(source->resolved(),"native-bound AsOf input resolves");source->set_analyzed();
        auto project=cast<const Project>(rule->apply(source));
        check(project && project->project_list().size()==4 && project->output().at(0)==f.lt && project->output().at(1)==f.lk,"source final projection preserves left output");
        auto inner_filter=cast<const Filter>(project->child());
        check(bool(inner_filter)==!left_outer,"true LeftOuter branch omits the IsNotNull filter, Inner retains it");
        auto scalar_host=cast<const Project>(inner_filter?inner_filter->child():project->child());
        check(scalar_host && scalar_host->child()==f.left && scalar_host->project_list().size()==3,"left project appends one correlated scalar result");
        auto scalar_alias=cast<const Alias>(scalar_host->project_list().back());
        auto scalar=scalar_alias?cast<const ScalarSubquery>(scalar_alias->child()):nullptr;
        check(scalar && scalar_alias->name()=="__right__" && scalar->outer_attrs().size()==2 && scalar->outer_attrs()[0]==f.lt && scalar->outer_attrs()[1]==f.lk,"source scalar subquery carries all left attributes");
        auto aggregate=cast<const Aggregate>(scalar->plan());
        check(aggregate && aggregate->grouping_expressions().empty() && aggregate->aggregate_expressions().size()==1,"one global right-side nearest-row aggregate");
        auto nearest_alias=cast<const Alias>(aggregate->aggregate_expressions().at(0));
        auto aggregate_expression=nearest_alias?cast<const AggregateExpression>(nearest_alias->child()):nullptr;
        auto minimum=aggregate_expression?cast<const NativeAggregateFunction>(aggregate_expression->aggregate_function()):nullptr;
        check(minimum && nearest_alias->name()=="__nearest_right__" && minimum->definition()->name()=="arg_min_null" && minimum->children().size()==2,"source MinBy role is backed by existing DuckDB aggregate definition");
        auto right_struct=cast<const CreateNamedStruct>(minimum->children()[0]);
        check(right_struct && right_struct->val_exprs().size()==2 && right_struct->val_exprs().at(0)==f.rt && right_struct->val_exprs().at(1)==f.rk,"nearest-row value is the complete right struct");
        auto correlated=cast<const Filter>(aggregate->child());
        check(correlated && correlated->child()==f.right && outer_ids(correlated->condition())==std::unordered_set<ExprId,ExprIdHash>{f.lt->expr_id(),f.lk->expr_id()} &&
            outer_ids(minimum->children()[1])==std::unordered_set<ExprId,ExprIdHash>{f.lt->expr_id()},"only left keys become OuterReference in predicate and distance");
        std::unordered_set<ExprId,ExprIdHash> local_predicate;
        correlated->condition()->foreach([&](const Expr &e){if(const auto a=cast<const AttributeReference>(e))local_predicate.insert(a->expr_id());});
        check(local_predicate==std::unordered_set<ExprId,ExprIdHash>{f.rt->expr_id(),f.rk->expr_id()},"right keys remain local references");
        for(size_t i=0;i<2;++i) {
            auto field_alias=cast<const Alias>(project->project_list()[i+2]);
            auto field=field_alias?cast<const GetStructField>(field_alias->child()):nullptr;
            check(field && field->ordinal()==int32_t(i) && field_alias->name()==f.right->output().at(i)->name() && field_alias->expr_id()!=f.right->output().at(i)->expr_id(),"source right field extraction has new output identity and original name");
        }
        check(rule->apply(project)==project,"ordinary rewritten plan is idempotent");
    }
    auto source=make(create<Inner>());
    auto parent=create<Project>(Project::ProjectList{f.rk},source);
    auto mapped=cast<const Project>(rule->apply(parent));
    auto mapped_child=mapped?cast<const Project>(mapped->child()):nullptr;
    check(mapped_child && mapped_child->output().size() == 4 && mapped->project_list()[0]->to_attribute()->expr_id()==mapped_child->output().at(3)->expr_id() &&
        mapped->project_list()[0]->to_attribute()->expr_id()!=f.rk->expr_id() && parent->project_list()[0]==f.rk,"transformUpWithNewOutput remaps original right reference in parent");
    auto one=create<Project>(Project::ProjectList{create<Alias>(integer(1),"one")},source);
    auto scalar=create<ScalarSubquery>(one);
    auto held=create<Project>(Project::ProjectList{create<Alias>(scalar,"held")},create<OneRowRelation>());
    check(rule->apply(held)==held && scalar->plan()->children()[0]==source,"ordinary source rewrite does not prematurely traverse held subquery plans");
    rejects<std::invalid_argument>([&]{rule->apply({});},"null rewrite plan rejected");
    rejects<std::invalid_argument>([]{create<RewriteAsOfJoin>(PlanningBorrow<const AsOfJoinBackend>{});},"native MinBy construction service is required");
}
}

TEST(AsOfJoin, Descriptor) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto connection = lease.get();
        auto backend = create<lemo::NativeAsOfJoinBackend>(lease);
        descriptor_contracts();
    });
}

TEST(AsOfJoin, Factory) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto connection = lease.get();
        auto backend = create<lemo::NativeAsOfJoinBackend>(lease);
        factory_contracts(connection, backend);
    });
}

TEST(AsOfJoin, Analysis) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto connection = lease.get();
        auto backend = create<lemo::NativeAsOfJoinBackend>(lease);
        analysis_contracts(lease, backend);
    });
}

TEST(AsOfJoin, Rewrite) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto connection = lease.get();
        auto backend = create<lemo::NativeAsOfJoinBackend>(lease);
        rewrite_contracts(backend);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
