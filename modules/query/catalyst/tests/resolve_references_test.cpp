#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/data_frame_drop_columns.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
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
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_ordinal.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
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
class CollationFailure final : public Rule<LogicalPlan> {
    struct GCArgs{std::string name;};friend struct lemo::catalyst::NodeFactory<CollationFailure>;static GCArgs prepare(PlanningOwnerAccess &){return {"CollationFailureFixture"};}
public:CollationFailure(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)){}
    Ptr apply(const Ptr &) const override { throw std::domain_error("collation provider failure"); }
};
auto unresolved(const std::string &name) { return make_node<UnresolvedAttribute>(std::vector<std::string>{name}); }
}

static int run_contract() {
    try {
        lemo::test::initialize_planner_conf();
        lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){
        using namespace lemo::catalyst;
        auto manager = make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>());
        const auto settings=exact_settings();
        rejects<std::invalid_argument>([&] { auto missing=make_node<ResolveReferences>(manager,settings); }, "default enabled collation cannot be silently skipped");
        // Explicit legal SQLConf=false fixture; no claim of native collation execution.
        auto rule=make_node<ResolveReferences>(manager,settings,PlanningBorrow<const CollationRulesRunner>{},false);
        auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        auto flag = make_node<AttributeReference>("flag", duckdb::LogicalType::BOOLEAN);
        auto data = make_node<LocalRelation>(LogicalPlan::Attributes{a,b,flag});
        auto project = make_node<Project>(Project::ProjectList{unresolved("a")}, data);
        const auto resolved = CurrentAccess::get().cast<const Project>(rule->apply(project));
        check(resolved->resolved() && resolved->output().at(0)->expr_id() == a->expr_id() && !resolved->analyzed(), "Project basic attributes resolve without analysis certification");
        check(rule->apply(resolved)->fast_equals(*resolved), "Project rule stable at fixed point");
        auto pending = make_node<Project>(Project::ProjectList{unresolved("a")},
            make_node<UnresolvedRelation>(std::vector<std::string>{"t"}));
        check(rule->apply(pending) == pending, "unresolved child waits before reference lookup");
        auto conflicting = make_node<Union>(data, data);
        check(rule->has_conflicting_attrs(conflicting) && rule->apply(conflicting) == conflicting, "inter-child conflicts defer to DeduplicateRelations");
        auto duplicates = make_node<LocalRelation>(LogicalPlan::Attributes{a,a});
        auto distinct_ids = make_node<LocalRelation>(LogicalPlan::Attributes{
            make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER),
            make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER)});
        auto union_plan = make_node<Union>(duplicates, distinct_ids);
        check(!rule->has_conflicting_attrs(union_plan), "duplicates inside one child are not inter-child conflicts");
        const auto rewritten_union = CurrentAccess::get().cast<const Union>(rule->apply(union_plan));
        const auto duplicate_project = CurrentAccess::get().cast<const Project>(rewritten_union->children()[0]);
        check(duplicate_project && duplicate_project->output().at(0)->expr_id() == a->expr_id() &&
              !(duplicate_project->output().at(1)->expr_id() == a->expr_id()) && duplicate_project->output().at(1)->metadata().contains("__is_duplicate"),
              "Union aliases only later duplicates and marks metadata");
        auto resolved_aggregate = make_node<Aggregate>(LogicalPlan::Expressions{make_node<Alias>(a, "group")}, Aggregate::AggregateList{a}, data);
        check(resolved_aggregate->resolved(), "Aggregate counterexample is already resolved");
        const auto cleaned_aggregate = CurrentAccess::get().cast<const Aggregate>(rule->apply(resolved_aggregate));
        check(cleaned_aggregate && cleaned_aggregate->grouping_expressions().at(0) == a, "resolved Aggregate delegates grouping alias cleanup");
        auto selected = make_node<Project>(Project::ProjectList{a}, data);
        auto filter = make_node<Filter>(unresolved("flag"), selected);
        const auto filtered = CurrentAccess::get().cast<const Project>(rule->apply(filter));
        check(filtered && filtered->output().size() == 1 && filtered->output().at(0)->expr_id() == a->expr_id(), "Filter restores original output projection");
        const auto new_filter = CurrentAccess::get().cast<const Filter>(filtered->child());
        check(new_filter && new_filter->condition()->resolved() && new_filter->input_set().contains(*flag), "Filter recovers descendant missing attribute before last resort");
        auto repartition = make_node<RepartitionByExpression>(LogicalPlan::Expressions{unresolved("b")}, selected, 7);
        const auto partitioned = CurrentAccess::get().cast<const Project>(rule->apply(repartition));
        const auto new_repartition = CurrentAccess::get().cast<const RepartitionByExpression>(partitioned->child());
        check(new_repartition && new_repartition->num_partitions() == 7 && !new_repartition->opt_advisory_partition_size() &&
              new_repartition->partition_expressions().at(0)->resolved() && partitioned->output().size() == 1, "Repartition binds missing field without changing parallelism or output contract");
        auto advisory_input = make_node<RepartitionByExpression>(LogicalPlan::Expressions{unresolved("b")}, selected,
            std::nullopt, 4096, PartitionExpressionOptions{11});
        const auto advisory_project = CurrentAccess::get().cast<const Project>(rule->apply(advisory_input));
        const auto advisory = CurrentAccess::get().cast<const RepartitionByExpression>(advisory_project->child());
        check(advisory && !advisory->opt_num_partitions() && advisory->num_partitions() == 11 &&
              advisory->opt_advisory_partition_size() == 4096 && advisory->partition_expressions().at(0)->resolved(),
              "Repartition preserves query default count separately from advisory size");
        auto xs = make_node<AttributeReference>("xs", duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
        auto generator_data = make_node<LocalRelation>(LogicalPlan::Attributes{xs});
        auto generator = make_node<Generate>(make_node<Explode>(unresolved("xs")), std::vector<int32_t>{}, false,
            std::nullopt, LogicalPlan::Attributes{make_node<AttributeReference>("col",duckdb::LogicalType::INTEGER)}, generator_data);
        const auto generated = CurrentAccess::get().cast<const Generate>(rule->apply(generator));
        check(generated->generator()->resolved() && generated->generator()->children()[0]->fast_equals(*xs), "Generate resolves generator against child output only");
        auto star = make_node<ResolvedStar>(ResolvedStar::Expressions{a,b});
        check(!star->resolved() && !star->foldable() && star->children().empty() && star->fast_equals(*star->clone()) &&
              star->hash_code() == star->clone()->hash_code(), "source ResolvedStar remains unevaluable leaf with structural payload");
        rejects<std::logic_error>([&] { star->data_type(); }, "Star unresolved accessors reject");
        auto star_project = make_node<Project>(Project::ProjectList{star}, data);
        const auto expanded = CurrentAccess::get().cast<const Project>(rule->apply(star_project));
        check(expanded->project_list().size() == 2 && expanded->output().at(0)->expr_id() == a->expr_id(), "ResolvedStar expands without computing rows");
        auto count = make_node<UnresolvedFunction>(std::vector<std::string>{"COUNT"}, Expression::Children{star}, false,
            Literal::true_literal(), true, SortOrder::Ordering{}, true);
        const auto expanded_count = CurrentAccess::get().cast<const UnresolvedFunction>(rule->expand_star_expression(count, data));
        check(expanded_count->name_parts() == std::vector<std::string>{"count"} && expanded_count->arguments().size() == 1 &&
              CurrentAccess::get().cast<const Literal>(expanded_count->arguments()[0])->value().GetValue<int32_t>() == 1 &&
              expanded_count->is_internal() && expanded_count->ignore_nulls() && expanded_count->filter() == count->filter(), "COUNT ResolvedStar becomes native integer literal and preserves function flags");
        auto distinct_count = make_node<UnresolvedFunction>(std::vector<std::string>{"count"}, Expression::Children{star}, true);
        const auto expanded_distinct = CurrentAccess::get().cast<const UnresolvedFunction>(rule->expand_star_expression(distinct_count, data));
        check(expanded_distinct->arguments().size() == 2 && expanded_distinct->arguments()[0] == a, "distinct count expands columns rather than count one");
        auto aggregate = make_node<Aggregate>(LogicalPlan::Expressions{unresolved("a")}, Aggregate::AggregateList{unresolved("a")}, data);
        check(rule->apply(aggregate)->resolved(), "Aggregate binds group/select through dedicated source resolver");
        auto sort = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(unresolved("a"), SortDirection::ascending())}, true, data);
        const auto resolved_sort = CurrentAccess::get().cast<const Sort>(rule->apply(sort));
        check(resolved_sort && resolved_sort->order().at(0)->child()->fast_equals(*a), "Sort delegates source reference resolution");
        auto empty_star = make_node<ResolvedStar>(ResolvedStar::Expressions{});
        const auto empty_projection = CurrentAccess::get().cast<const Project>(
            rule->apply(make_node<Project>(Project::ProjectList{empty_star}, data)));
        check(empty_projection && empty_projection->project_list().empty() && empty_projection->child() == data,
            "empty star shrinks the projection without changing its child");
        const auto trailing_from = make_node<Alias>(unresolved("FROM"), "FROM");
        const auto trailing_project = make_node<Project>(Project::ProjectList{empty_star, trailing_from},
            make_node<OneRowRelation>());
        try {
            rule->apply(trailing_project);
            throw std::runtime_error("expected shrinking-star trailing comma diagnostic");
        } catch (const AnalysisException &error) {
            check(error.condition == "TRAILING_COMMA_IN_SELECT" && error.sql_state == "42601",
                "shrinking star preserves the exact trailing comma diagnostic");
        }
        auto failure = make_node<CollationFailure>();
        auto collation = make_node<CollationRulesRunner>(failure, failure);
        auto enabled=make_node<ResolveReferences>(manager,settings,collation);
        rejects<std::domain_error>([&] { enabled->apply(project); }, "enabled native collation failures cannot be bypassed");
        });
        std::cout << "ResolveReferences contracts passed\n";
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveReferences, ReferenceIdentityAndResolutionOrder) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystResolveReferences, DataFrameDropDistinguishesAbsentColumnsFromForeignPlanIdentity) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto manager = make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>());
        const auto rule = make_node<ResolveReferences>(manager, exact_settings(), PlanningBorrow<const CollationRulesRunner>{}, false);
        const auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        const auto b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER, false);
        const auto data = make_node<LocalRelation>(LogicalPlan::Attributes{a, b});
        data->set_tag_value(LogicalPlan::plan_id_tag, int64_t(7));
        const auto drop = [&](Expression::Children columns, LogicalPlan::Ptr child) {
            return make_node<DataFrameDropColumns>(std::move(columns), std::move(child));
        };
        for (const auto &columns : std::vector<Expression::Children>{{}, {unresolved("absent")},
                {make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER)}}) {
            EXPECT_EQ(rule->apply(drop(columns, data)), data);
        }
        const auto original = drop({a->with_name("renamed"), unresolved("absent")}, data);
        const auto result = CurrentAccess::get().cast<const Project>(rule->apply(original));
        ASSERT_TRUE(result);
        EXPECT_EQ(result->child(), data);
        ASSERT_EQ(result->project_list().size(), 1U);
        EXPECT_EQ(result->project_list()[0], b);
        EXPECT_FALSE(result->analyzed());
        EXPECT_EQ(original->drop_list().size(), 2U);
        EXPECT_EQ(data->output(), LogicalPlan::Attributes({a, b}));
        const auto all = CurrentAccess::get().cast<const Project>(rule->apply(drop({a, b, a}, data)));
        ASSERT_TRUE(all);
        EXPECT_TRUE(all->project_list().empty());
        EXPECT_EQ(all->child(), data);
        const auto named = CurrentAccess::get().cast<const Project>(rule->apply(drop({unresolved("a")}, data)));
        ASSERT_TRUE(named);
        EXPECT_EQ(named->output(), LogicalPlan::Attributes({b}));
        const auto identified = unresolved("a"); identified->set_tag_value(LogicalPlan::plan_id_tag, int64_t(7));
        const auto identified_result = CurrentAccess::get().cast<const Project>(rule->apply(drop({identified}, data)));
        ASSERT_TRUE(identified_result);
        EXPECT_EQ(identified_result->output(), LogicalPlan::Attributes({b}));
        const auto absent = unresolved("absent"); absent->set_tag_value(LogicalPlan::plan_id_tag, int64_t(7));
        EXPECT_EQ(rule->apply(drop({absent}, data)), data);
        const auto hidden = make_node<Project>(Project::ProjectList{b}, data);
        EXPECT_EQ(rule->apply(drop({identified}, hidden)), hidden);
        Origin origin; origin.line = 91;
        const auto foreign = CurrentOrigin::with_origin(origin, [&] { return unresolved("a"); });
        foreign->set_tag_value(LogicalPlan::plan_id_tag, int64_t(99));
        try {
            (void)rule->apply(drop({foreign}, data));
            FAIL() << "expected unknown DataFrame identity to refuse rather than drop by name";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "CANNOT_RESOLVE_DATAFRAME_COLUMN");
            EXPECT_EQ(error.sql_state, "42704");
            EXPECT_EQ(error.origin.line, 91);
        }
        const auto blocked = drop({identified}, make_node<UnresolvedRelation>(std::vector<std::string>{"pending"}));
        EXPECT_EQ(rule->apply(blocked), blocked);
        const auto analyzed = drop({a}, data); analyzed->set_analyzed();
        EXPECT_EQ(rule->apply(analyzed), analyzed);
        EXPECT_TRUE(rule->apply(named)->fast_equals(*named));
        EXPECT_EQ(rule->apply(drop({absent}, data)), data);
    });
}

TEST(CatalystResolveReferences, StarContainersRetainFieldsAndRejectInvalidOperatorContexts) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto rule = make_node<ResolveReferences>(make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>()),
            exact_settings(), PlanningBorrow<const CollationRulesRunner>{}, false);
        const auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        const auto b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        const auto data = make_node<LocalRelation>(LogicalPlan::Attributes{a, b});
        const auto star = make_node<ResolvedStar>(ResolvedStar::Expressions{a, b});
        const auto literal = make_node<Literal>(duckdb::Value::INTEGER(9));
        const TreeNodeTag<int> tag{"star-container-contract"};
        const auto array = make_node<CreateArray>(Expression::Children{literal, star});
        EXPECT_THROW(rule->expand_star_expression(array, data), std::invalid_argument);
        const auto single_star = make_node<ResolvedStar>(ResolvedStar::Expressions{a});
        const auto fixed_width_array = make_node<CreateArray>(Expression::Children{literal, single_star});
        const auto expanded_array = CurrentAccess::get().cast<const CreateArray>(rule->expand_star_expression(fixed_width_array, data));
        ASSERT_TRUE(expanded_array);
        EXPECT_EQ(expanded_array->children().to_vector(), Expression::Children({literal, a}));
        EXPECT_EQ(array->children()[1], star);
        const auto structure = make_node<CreateNamedStruct>(Expression::Children{
            make_node<Literal>(duckdb::Value("keep")), literal, make_node<Literal>(duckdb::Value("replaced")), star});
        structure->set_tag_value(tag, 11);
        const auto expanded_struct = CurrentAccess::get().cast<const CreateNamedStruct>(rule->expand_star_expression(structure, data));
        ASSERT_TRUE(expanded_struct);
        ASSERT_EQ(expanded_struct->children().size(), 6U);
        EXPECT_EQ(expanded_struct->children()[1], literal);
        EXPECT_EQ(expanded_struct->children()[3], a);
        EXPECT_EQ(expanded_struct->children()[5], b);
        EXPECT_EQ(CurrentAccess::get().cast<const Literal>(expanded_struct->children()[2])->value(), duckdb::Value("a"));
        EXPECT_EQ(CurrentAccess::get().cast<const Literal>(expanded_struct->children()[4])->value(), duckdb::Value("b"));
        EXPECT_EQ(expanded_struct->get_tag_value(tag), 11);
        EXPECT_EQ(structure->children()[3], star);
        const auto in = make_node<In>(literal, Expression::Children{star}, true);
        in->set_tag_value(tag, 12);
        const auto filter = make_node<Filter>(in, data);
        const auto expanded_filter = CurrentAccess::get().cast<const Filter>(rule->apply(filter));
        ASSERT_TRUE(expanded_filter);
        const auto expanded_in = CurrentAccess::get().cast<const In>(expanded_filter->condition());
        ASSERT_TRUE(expanded_in);
        EXPECT_EQ(expanded_in->value(), literal);
        EXPECT_EQ(expanded_in->list().to_vector(), Expression::Children({a, b}));
        EXPECT_TRUE(expanded_in->legacy_null_in_empty_behavior());
        EXPECT_EQ(expanded_in->get_tag_value(tag), 12);
        EXPECT_EQ(expanded_filter->child(), data);
        const auto metrics = make_node<CollectMetrics>("observation", CollectMetrics::Metrics{star}, data, 123);
        const auto expanded_metrics = CurrentAccess::get().cast<const CollectMetrics>(rule->apply(metrics));
        ASSERT_TRUE(expanded_metrics);
        EXPECT_EQ(expanded_metrics->metrics(), CollectMetrics::Metrics({a, b}));
        EXPECT_EQ(expanded_metrics->name(), "observation");
        EXPECT_EQ(expanded_metrics->dataframe_id(), 123);
        const auto unpivot = make_node<Unpivot>(Unpivot::NamedList{}, Unpivot::Values{{star}}, std::nullopt,
            "variable", std::vector<std::string>{"value"}, data);
        const auto expanded_unpivot = CurrentAccess::get().cast<const Unpivot>(rule->apply(unpivot));
        ASSERT_TRUE(expanded_unpivot);
        EXPECT_EQ(expanded_unpivot->values(), std::optional<Unpivot::Values>(Unpivot::Values{{a}, {b}}));
        EXPECT_EQ(expanded_unpivot->variable_column_name(), "variable");
        EXPECT_EQ(expanded_unpivot->value_column_names(), std::vector<std::string>({"value"}));
        Origin origin; origin.line = 117;
        const auto aggregate = CurrentOrigin::with_origin(origin, [&] {
            return make_node<Aggregate>(LogicalPlan::Expressions{make_node<UnresolvedOrdinal>(1)}, Aggregate::AggregateList{star}, data);
        });
        try { (void)rule->apply(aggregate); FAIL() << "expected GROUP BY ordinal with star to refuse"; }
        catch (const AnalysisException &error) { EXPECT_EQ(error.condition, "STAR_GROUP_BY_POS"); EXPECT_EQ(error.origin.line, 117); }
        const auto generate = CurrentOrigin::with_origin(origin, [&] {
            return make_node<Generate>(make_node<Explode>(star), std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, data);
        });
        try { (void)rule->apply(generate); FAIL() << "expected generator star input to refuse"; }
        catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "INVALID_USAGE_OF_STAR_OR_REGEX");
            EXPECT_EQ(error.parameters.at("prettyName"), "explode/json_tuple/UDTF");
            EXPECT_EQ(error.origin.line, 117);
        }
        EXPECT_EQ(star->expressions().to_vector(), ResolvedStar::Expressions({a, b}));
        EXPECT_FALSE(star->resolved());
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
