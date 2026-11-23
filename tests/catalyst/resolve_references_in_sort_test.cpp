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
#include "cspark/catalyst/analysis/resolve_references_in_sort.hpp"
#include "cspark/catalyst/analysis/temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) override { f(s); }
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class Hint final : public SortHint {};
auto attr(const std::string &name) { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{name}); }
std::shared_ptr<const Sort> sorted(const LogicalPlan::Ptr &p) {
    auto result = std::dynamic_pointer_cast<const Sort>(p);
    check(bool(result), "expected Sort"); return result;
}
}
int main() {
    try {
        using namespace cspark::catalyst;
        auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
        const ColumnResolutionSettings settings{[](const std::string &a, const std::string &b) { return a == b; }, true};
        ResolveReferencesInSort helper(manager, settings);
        auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
        auto hint = std::make_shared<Hint>();
        auto order = std::make_shared<SortOrder>(attr("a"), SortDirection::descending(), NullOrdering::nulls_first(), Expression::Children{b});
        auto basic = std::make_shared<Sort>(SortOrder::Ordering{order}, true, data, hint);
        auto bound = sorted(helper.apply(basic));
        check(bound->order()[0]->child()->fast_equals(*a) && bound->child() == data && bound->global() && bound->hint() == hint,
              "basic reference binding retains child/global/hint");
        check(bound->order()[0]->same_order_expressions()[0] == b && !bound->order()[0]->native_binding(),
              "reference binding retains same-order keys and does not forge native capability");
        auto project = std::make_shared<Project>(Project::ProjectList{a}, data);
        auto missing = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(attr("b"), SortDirection::ascending())}, true, project, hint);
        auto recovered = std::dynamic_pointer_cast<const Project>(helper.apply(missing));
        check(recovered && recovered->output().size() == 1 && recovered->output()[0]->fast_equals(*a), "missing sort key is projected away from public output");
        auto inner = sorted(recovered->child());
        check(inner->child()->output().size() == 2 && inner->order()[0]->child()->fast_equals(*b) && inner->hint() == hint,
              "descendant key propagated only through the sort child");
        check(helper.apply(inner)->fast_equals(*inner), "reanalysis preserves recovered sort");
        for (bool ascending : {false,true}) for (bool first : {false,true}) {
            const auto direction = ascending ? SortDirection::ascending() : SortDirection::descending();
            const auto nulls = first ? NullOrdering::nulls_first() : NullOrdering::nulls_last();
            auto all_order = std::make_shared<SortOrder>(attr("aLl"), direction, nulls, Expression::Children{b});
            auto all = sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{all_order}, true, data, hint)));
            check(all->order().size() == 2 && all->hint() == hint, "global ALL expands every output column");
            const auto output = data->output();
            for (size_t i=0; i<2; ++i) check(all->order()[i]->child()->fast_equals(*output[i]) &&
                all->order()[i]->direction() == direction && all->order()[i]->null_ordering() == nulls &&
                all->order()[i]->same_order_expressions()[0] == b && !all->order()[i]->native_binding(),
                "ALL preserves direction/nulls/same-order fields without native binding");
        }
        auto all_order = std::make_shared<SortOrder>(attr("ALL"), SortDirection::ascending());
        auto local = sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{all_order}, false, data)));
        check(!local->order()[0]->child()->resolved(), "local SORT BY ALL is not expanded");
        auto multi = sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{all_order,order}, true, data)));
        check(multi->order().size()==2 && !multi->order()[0]->child()->resolved(), "ALL with multiple keys is not expanded");
        auto qualified = std::make_shared<SortOrder>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x","ALL"}), SortDirection::ascending());
        check(!sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{qualified}, true, data)))->order()[0]->child()->resolved(),
              "qualified ALL is an ordinary unresolved attribute");
        auto real_all = std::make_shared<AttributeReference>("ALL", duckdb::LogicalType::INTEGER);
        auto all_data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,real_all});
        auto shadowed = sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{all_order}, true, all_data)));
        check(shadowed->order().size()==1 && shadowed->order()[0]->child()->fast_equals(*real_all), "real ALL column shadows expansion");
        auto hidden = std::make_shared<Project>(Project::ProjectList{a},all_data);
        auto hidden_result = std::dynamic_pointer_cast<const Project>(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{all_order},true,hidden)));
        check(hidden_result && sorted(hidden_result->child())->order()[0]->child()->fast_equals(*real_all), "descendant ALL resolves before syntax expansion");
        AnalysisContext::with_outer_plan(std::make_shared<Project>(Project::ProjectList{real_all}, all_data), [&] {
            auto all = sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{all_order},true,data)));
            check(all->order().size()==2 && all->order()[0]->child()->fast_equals(*a), "ALL expansion precedes outer reference lookup");
        });
        auto key = std::make_shared<Alias>(a,"key");
        auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{key},data);
        auto alias_order = std::make_shared<SortOrder>(attr("key"),SortDirection::ascending());
        check(sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{alias_order},true,aggregate)))->order()[0]->child()->fast_equals(*key->to_attribute()),
              "aggregate output alias resolves before aggregate input candidates");
        auto having = std::make_shared<Filter>(std::make_shared<Literal>(duckdb::Value::BOOLEAN(true)),aggregate);
        for (const LogicalPlan::Ptr child : {LogicalPlan::Ptr(aggregate), LogicalPlan::Ptr(having)}) {
            const auto candidate=sorted(helper.apply(std::make_shared<Sort>(SortOrder::Ordering{order},true,child)));
            const auto temp=std::dynamic_pointer_cast<const TempResolvedColumn>(candidate->order()[0]->child());
            check(temp && temp->child()->fast_equals(*a) && temp->resolved(),"Aggregate and Filter(Aggregate) probe input names as temporary columns");
        }
        ResolveReferences parent(manager,settings,{},false);
        check(sorted(parent.apply(basic))->order()[0]->child()->fast_equals(*a), "parent dispatches to source Sort helper");
        std::cout << "ResolveReferencesInSort contracts passed\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
