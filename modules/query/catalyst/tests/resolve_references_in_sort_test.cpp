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
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include "lemo/catalyst/analysis/temp_resolved_column.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
};
ColumnResolutionSettings exact_settings(){auto access=CurrentAccess::get();return {PlanningClosure<bool(const std::string &,const std::string &)>::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;}),true};}
class Hint final : public SortHint {struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Hint>;static GCArgs prepare(PlanningOwnerAccess &){return {};}public:Hint(PlanningOwnerAccess &access,GCArgs &&)noexcept:SortHint(access){}};
auto attr(const std::string &name) { return make_node<UnresolvedAttribute>(std::vector<std::string>{name}); }
PlanningBorrow<const Sort> sorted(const LogicalPlan::Ptr &p) {
    auto result = CurrentAccess::get().cast<const Sort>(p);
    check(bool(result), "expected Sort"); return result;
}
}

static int run_contract() {
    try {
        lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){
        using namespace lemo::catalyst;
        auto manager = make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>());
        const auto settings=exact_settings();
        auto helper=make_node<ResolveReferencesInSort>(manager,settings);
        auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        auto data = make_node<LocalRelation>(LogicalPlan::Attributes{a,b});
        auto hint = make_node<Hint>();
        auto order = make_node<SortOrder>(attr("a"), SortDirection::descending(), NullOrdering::nulls_first(), Expression::Children{b});
        auto basic = make_node<Sort>(SortOrder::Ordering{order}, true, data, hint);
        auto bound = sorted(helper->apply(basic));
        check(bound->order().at(0)->child()->fast_equals(*a) && bound->child() == data && bound->global() && bound->hint() == hint,
              "basic reference binding retains child/global/hint");
        check(bound->order().at(0)->same_order_expressions().at(0) == b && !bound->order().at(0)->native_binding(),
              "reference binding retains same-order keys and does not forge native capability");
        auto project = make_node<Project>(Project::ProjectList{a}, data);
        auto missing = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(attr("b"), SortDirection::ascending())}, true, project, hint);
        auto recovered = CurrentAccess::get().cast<const Project>(helper->apply(missing));
        check(recovered && recovered->output().size() == 1 && recovered->output().at(0)->fast_equals(*a), "missing sort key is projected away from public output");
        auto inner = sorted(recovered->child());
        check(inner->child()->output().size() == 2 && inner->order().at(0)->child()->fast_equals(*b) && inner->hint() == hint,
              "descendant key propagated only through the sort child");
        check(helper->apply(inner)->fast_equals(*inner), "reanalysis preserves recovered sort");
        auto frontend_bound = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(b, SortDirection::ascending())}, true, project, hint);
        check(b->resolved() && !frontend_bound->order().at(0)->resolved(),
              "frontend value identity is resolved before a native ordering certificate exists");
        const auto bound_recovered = CurrentAccess::get().cast<const Project>(ResolveReferencesInSort::apply_bound(frontend_bound));
        check(bound_recovered && bound_recovered->fast_equals(*recovered),
              "frontend-bound identities share the analyzer missing-attribute propagation and public output");
        check(ResolveReferencesInSort::apply_bound(inner)->fast_equals(*inner),
              "bound propagation does not add a second public projection when no key is missing");
        bool unresolved_rejected = false;
        try { (void)ResolveReferencesInSort::apply_bound(missing); }
        catch (const std::invalid_argument &) { unresolved_rejected = true; }
        check(unresolved_rejected, "bound entry never performs name resolution for an unresolved key");
        for (bool ascending : {false,true}) for (bool first : {false,true}) {
            const auto direction = ascending ? SortDirection::ascending() : SortDirection::descending();
            const auto nulls = first ? NullOrdering::nulls_first() : NullOrdering::nulls_last();
            auto all_order = make_node<SortOrder>(attr("aLl"), direction, nulls, Expression::Children{b});
            auto all = sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{all_order}, true, data, hint)));
            check(all->order().size() == 2 && all->hint() == hint, "global ALL expands every output column");
            const auto output = data->output();
            for (size_t i=0; i<2; ++i) check(all->order().at(i)->child()->fast_equals(*output.at(i)) &&
                all->order().at(i)->direction() == direction && all->order().at(i)->null_ordering() == nulls &&
                all->order().at(i)->same_order_expressions().at(0) == b && !all->order().at(i)->native_binding(),
                "ALL preserves direction/nulls/same-order fields without native binding");
        }
        auto all_order = make_node<SortOrder>(attr("ALL"), SortDirection::ascending());
        auto local = sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{all_order}, false, data)));
        check(!local->order().at(0)->child()->resolved(), "local SORT BY ALL is not expanded");
        auto multi = sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{all_order,order}, true, data)));
        check(multi->order().size()==2 && !multi->order().at(0)->child()->resolved(), "ALL with multiple keys is not expanded");
        auto qualified = make_node<SortOrder>(make_node<UnresolvedAttribute>(std::vector<std::string>{"x","ALL"}), SortDirection::ascending());
        check(!sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{qualified}, true, data)))->order().at(0)->child()->resolved(),
              "qualified ALL is an ordinary unresolved attribute");
        auto real_all = make_node<AttributeReference>("ALL", duckdb::LogicalType::INTEGER);
        auto all_data = make_node<LocalRelation>(LogicalPlan::Attributes{a,real_all});
        auto shadowed = sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{all_order}, true, all_data)));
        check(shadowed->order().size()==1 && shadowed->order().at(0)->child()->fast_equals(*real_all), "real ALL column shadows expansion");
        auto hidden = make_node<Project>(Project::ProjectList{a},all_data);
        auto hidden_result = CurrentAccess::get().cast<const Project>(helper->apply(make_node<Sort>(SortOrder::Ordering{all_order},true,hidden)));
        check(hidden_result && sorted(hidden_result->child())->order().at(0)->child()->fast_equals(*real_all), "descendant ALL resolves before syntax expansion");
        AnalysisContext::with_outer_plan(make_node<Project>(Project::ProjectList{real_all}, all_data), [&] {
            auto all = sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{all_order},true,data)));
            check(all->order().size()==2 && all->order().at(0)->child()->fast_equals(*a), "ALL expansion precedes outer reference lookup");
        });
        auto key = make_node<Alias>(a,"key");
        auto aggregate = make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{key},data);
        auto alias_order = make_node<SortOrder>(attr("key"),SortDirection::ascending());
        check(sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{alias_order},true,aggregate)))->order().at(0)->child()->fast_equals(*key->to_attribute()),
              "aggregate output alias resolves before aggregate input candidates");
        auto having = make_node<Filter>(make_node<Literal>(duckdb::Value::BOOLEAN(true)),aggregate);
        for (const LogicalPlan::Ptr child : {LogicalPlan::Ptr(aggregate), LogicalPlan::Ptr(having)}) {
            const auto candidate=sorted(helper->apply(make_node<Sort>(SortOrder::Ordering{order},true,child)));
            const auto temp=CurrentAccess::get().cast<const TempResolvedColumn>(candidate->order().at(0)->child());
            check(temp && temp->child()->fast_equals(*a) && temp->resolved(),"Aggregate and Filter(Aggregate) probe input names as temporary columns");
        }
        auto parent=make_node<ResolveReferences>(manager,settings,PlanningBorrow<const CollationRulesRunner>{},false);
        check(sorted(parent->apply(basic))->order().at(0)->child()->fast_equals(*a), "parent dispatches to source Sort helper");
        });
        std::cout << "ResolveReferencesInSort contracts passed\n";
        return 0;
    } catch (const std::exception &e) { ADD_FAILURE() << e.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveReferencesInSort, SortAliasesAndHiddenReferenceScope) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
