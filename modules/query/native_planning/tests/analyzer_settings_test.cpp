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
#include "lemo/native_planning/catalyst_analyzer_settings.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/analysis/datetime_type_coercion.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/catalyst/analysis/analyzer_resolution_services.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include <iostream>
#include <utility>
#include <tuple>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo;
namespace c = lemo::catalyst;
namespace d = duckdb;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("required native read analysis error was not preserved");
}
LP read_query(d::Connection &connection) {
    LogicalSchema schema{{7, "key", {LogicalTypeId::BigInt}, false}, {31, "value", {LogicalTypeId::Varchar}, true}};
    auto query = test::scan_query_fixture("fixed_table", TableDefinition({"must_not_be_read.parquet"}, schema));
    query.native_blocks[0].filter = comparison_expression(">", test::query_column(query, 1, "key"), integer_expression(2));
    test::query_outputs(query, {{"first", test::query_column(query, 1, "value")},
        {"second", test::query_column(query, 1, "key")}, {"repeat", test::query_column(query, 1, "value")}});
    return build_catalyst_query(connection, query);
}
// Metadata collaborators only. No view/catalog lookup is fabricated by the
// read query, and no testing Analyzer stage or checker replaces the real one.
class Session final:public c::SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(c::PlanningOwnerAccess &access){return {prepare_base(access,make_node<c::SimpleFunctionRegistry>())};}
public:Session(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{throw std::logic_error("not used");}
    void set_current_database_with_name_check(const std::string &,const std::function<void(const std::string &)> &)const override{throw std::logic_error("not used");}
};
class Plugin final:public c::CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(c::PlanningOwnerAccess &){return {};}
public:Plugin(c::PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,c::CaseInsensitiveStringMap)const override{throw std::logic_error("not used");}std::string name()const override{return "spark_catalog";}
};
class Handler final:public c::HintErrorHandler {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Handler>;static GCArgs prepare(c::PlanningOwnerAccess &){return {};}
public:Handler(c::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &)const override{throw std::logic_error("unexpected hint");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected hint");}
    void join_not_found_for_join_hint(const c::HintInfo &)const override{throw std::logic_error("unexpected hint");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &)const override{throw std::logic_error("unexpected hint");}
    void hint_overridden(const c::HintInfo &)const override{throw std::logic_error("unexpected hint");}
};
class AnalyzerHost final:public c::Analyzer {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<AnalyzerHost>;static GCArgs prepare(c::PlanningOwnerAccess &access,c::PlanningBorrow<const c::CatalogManager> manager,c::AnalyzerSettings settings){return {prepare_base(access,manager,std::move(settings))};}
public:AnalyzerHost(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
protected:bool is_view(const std::vector<std::string> &)const override{throw c::UnsupportedAnalysisPath("test has no view lookup");}
};
using Names=c::PlanningClosure<bool(const std::string &,const std::string &)>;
Names names(){auto access=c::CurrentAccess::get();return Names::make(access,std::tuple<>{},[](c::PlanningOwnerAccess &,const std::tuple<> &,const std::string &left,const std::string &right)->bool{return d::Identifier(left)==d::Identifier(right);});}
c::AnalyzerSettings native_settings(NativePlanningConnection owner,c::PlanningBorrow<const c::CatalogManager> manager,c::PlanningBorrow<const c::HintErrorHandler> hints,c::NativeSQLConfLease conf,Names resolver){auto access=c::CurrentAccess::get();return make_native_read_analyzer_settings(access,std::move(owner),manager,hints,std::move(conf),std::move(resolver));}
void collection_generate_contract(const c::Analyzer &analyzer, const c::AnalyzerSettings &settings,
                                  const c::QueryPlanningTracker &tracker) {
    auto access = c::CurrentAccess::get();
    const auto integer = d::LogicalType::INTEGER;
    const auto list = d::LogicalType::LIST(integer);
    const auto map = d::LogicalType::MAP(d::LogicalType::VARCHAR, integer);
    const auto record = d::LogicalType::STRUCT({{"n", integer}, {"xs", list}});
    const auto records = d::LogicalType::LIST(record);
    const auto metadata = c::MetadataBuilder().put("origin", std::string("inline_field")).build();
    const auto structure = c::TypeAnnotations::struct_type(record, {
        {"n", integer, false, metadata, {}},
        {"xs", list, false, {}, c::TypeAnnotations::collection(list, false)}});
    using Case = std::tuple<d::Value, c::TypeAnnotationsPtr, int>;
    // 0 = Explode, 1 = PosExplode, 2 = Inline. These are analysis-only
    // scenarios: row cardinality/NULL padding stays in existing Task assertions.
    const std::vector<Case> cases{
        {d::Value::LIST(integer, {d::Value::INTEGER(1)}), c::TypeAnnotations::collection(list, false), 0},
        {d::Value(list), c::TypeAnnotations::collection(list, true), 1},
        {d::Value::LIST(integer, {}), c::TypeAnnotations::collection(list, true), 0},
        {d::Value::ARRAY(integer, {d::Value::INTEGER(1)}), {}, 1},
        {d::Value::MAP(d::LogicalType::VARCHAR, integer, {d::Value("k")}, {d::Value(integer)}),
            c::TypeAnnotations::map(map, true), 0},
        {d::Value(map), c::TypeAnnotations::map(map, true), 1},
        {d::Value(records), c::TypeAnnotations::collection(records, true, structure), 2},
        {d::Value::LIST(record, {}), c::TypeAnnotations::collection(records, false, structure), 2}};
    for (const auto &item : cases) for (bool outer : {false, true}) for (bool renamed : {false, true}) {
        const auto &value = std::get<0>(item);
        const auto kind = std::get<2>(item);
        const auto child = make_node<c::Project>(c::Project::ProjectList{
            make_node<c::Alias>(make_node<c::Literal>(d::Value::INTEGER(7)), "id"),
            make_node<c::Alias>(make_node<c::Literal>(value, std::get<1>(item)), "items")},
            make_node<c::OneRowRelation>());
        c::PlanningBorrow<const c::Generator> generator;
        if (kind == 2) generator = make_node<c::Inline>(child->output()[1]);
        else if (kind == 1) generator = make_node<c::PosExplode>(child->output()[1]);
        else generator = make_node<c::Explode>(child->output()[1]);
        std::vector<std::string> names;
        if (kind == 2) names = {"n", "xs"};
        else {
            if (kind == 1) names.push_back("pos");
            if (value.type().id() == d::LogicalTypeId::MAP) { names.push_back("key"); names.push_back("value"); }
            else names.push_back("col");
        }
        c::LogicalPlan::Attributes aliases;
        if (renamed) for (size_t i = 0; i < names.size(); ++i)
            aliases.push_back(make_node<c::UnresolvedAttribute>(std::vector<std::string>{"out_" + std::to_string(i)}));
        auto pending = make_node<c::Generate>(generator, std::vector<int32_t>{1}, outer,
            std::optional<std::string>("g"), aliases, child);
        auto result = access.cast<const c::Generate>(analyzer.execute_and_check(pending, tracker));
        check(result && result->resolved() && result->analyzed() && !pending->analyzed() &&
            result->generator_output().size() == names.size() && result->output().size() == names.size() + 1 &&
            result->output()[0]->expr_id() == child->output()[0]->expr_id() &&
            result->unrequired_child_index() == std::vector<int32_t>{1},
            "default collection Generate did not resolve output while retaining its required parent");
        const auto fields = generator->element_schema_annotations()->fields();
        for (size_t i = 0; i < names.size(); ++i) {
            const auto output = result->output()[i + 1];
            check(output->name() == (renamed ? "out_" + std::to_string(i) : names[i]) &&
                output->qualifier() == std::vector<std::string>{"g"} &&
                output->data_type().EqualsIncludingCollation(fields[i].data_type) &&
                output->nullable() == (outer || fields[i].nullable) &&
                c::same_type_annotations(output->type_annotations(), fields[i].type_annotations) &&
                output->expr_id() != child->output()[1]->expr_id(),
                "default collection Generate lost names, qualifier, type, NULL annotations or field identity");
        }
        if (kind == 1) check(result->generator_output()[0]->data_type() == integer &&
            !result->generator_output()[0]->nullable(), "PosExplode position must be a non-NULL INTEGER before outer");
        if (value.type().id() == d::LogicalTypeId::MAP)
            check(!result->generator_output()[kind == 1 ? 1 : 0]->nullable(),
                "Explode map key must remain non-NULL before outer");
        if (kind == 2) check(result->generator_output()[0]->metadata() == metadata &&
            result->generator_output()[0]->nullable() == *std::get<1>(item)->contains_null() &&
            result->generator_output()[1]->type_annotations()->contains_null().value() == *std::get<1>(item)->contains_null(),
            "Inline lost field metadata or recursive NULL refinement");
        check(analyzer.execute_and_check(result, tracker) == result,
            "default collection Generate did not retain analyzed identity");
        // A pre-resolved output cannot smuggle in a different type or an input
        // identity. Output aliases alone are intentionally handled by Spark's rule.
        auto bad_fields = result->generator_output();
        bad_fields[0] = bad_fields[0]->with_data_type(d::LogicalType::BOOLEAN);
        rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(
            make_node<c::Generate>(generator, std::vector<int32_t>{1}, outer, std::optional<std::string>{}, bad_fields, child)); });
        bad_fields = result->generator_output();
        bad_fields[0] = bad_fields[0]->with_expr_id(child->output()[0]->expr_id());
        rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(
            make_node<c::Generate>(generator, std::vector<int32_t>{1}, outer, std::optional<std::string>{}, bad_fields, child)); });
        if (fields[0].nullable) {
            bad_fields = result->generator_output();
            bad_fields[0] = bad_fields[0]->with_nullability(false);
            rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(
                make_node<c::Generate>(generator, std::vector<int32_t>{1}, outer,
                    std::optional<std::string>{}, bad_fields, child)); });
        }
        if (kind == 2 && *std::get<1>(item)->contains_null()) {
            bad_fields = result->generator_output();
            const auto field = bad_fields[1];
            bad_fields[1] = make_node<c::AttributeReference>(field->name(), list, field->nullable(),
                field->metadata(), field->expr_id(), field->qualifier(), c::TypeAnnotations::collection(list, false));
            rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(
                make_node<c::Generate>(generator, std::vector<int32_t>{1}, outer,
                    std::optional<std::string>{}, bad_fields, child)); });
        }
        auto bad_aliases = aliases;
        while (bad_aliases.size() <= names.size())
            bad_aliases.push_back(make_node<c::UnresolvedAttribute>(std::vector<std::string>{"extra"}));
        rejects<c::AnalysisException>([&] { analyzer.execute_and_check(
            make_node<c::Generate>(generator, std::vector<int32_t>{1}, outer, std::optional<std::string>{}, bad_aliases, child), tracker); });
    }
    auto foreign = make_node<c::AttributeReference>("items", list);
    rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(
        make_node<c::Generate>(make_node<c::Explode>(foreign), std::vector<int32_t>{}, false,
            std::optional<std::string>{}, c::LogicalPlan::Attributes{}, make_node<c::OneRowRelation>())); });
    for (const auto &invalid : std::vector<c::PlanningBorrow<const c::Generator>>{
            make_node<c::Explode>(make_node<c::Literal>(d::Value::INTEGER(1))),
            make_node<c::Inline>(make_node<c::Literal>(d::Value(list))),
            make_node<c::Inline>(make_node<c::Literal>(d::Value(map)))})
        rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(
            make_node<c::Generate>(invalid, std::vector<int32_t>{}, false, std::optional<std::string>{},
                c::LogicalPlan::Attributes{}, make_node<c::OneRowRelation>())); });
}
void factory_contract(d::DuckDB &database) {
    (void)test::initialize_planner_conf();
    auto conf_lease=c::NativeSQLConfLease::create();auto conf=conf_lease.get();
    sql::internal::SQLConf::set_sql_conf_getter([conf]{return conf;});
    execution::PlanningHeapHost heap;
    auto manager_root=heap.export_root([](c::PlanningOwnerAccess &){return make_node<c::CatalogManager>(make_node<Plugin>(),make_node<Session>());});
    auto hints_root=heap.export_root([](c::PlanningOwnerAccess &){return make_node<Handler>();});
    heap.invoke([&](c::PlanningOwnerAccess &access){sql::internal::SQLConf::with_existing_conf(conf,[&]{
    auto manager=access.borrow(manager_root);auto hints=access.borrow(hints_root);
    auto owner=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto make=[&]{return native_settings(owner,manager,hints,conf_lease,names());};
    // Exercise the actual producer with a representable empty lease.
    rejects<std::logic_error>([&]{native_settings(NativePlanningConnection{},manager,hints,conf_lease,names());});
    // The typed construction gate is distinct from the producer's empty-lease gate.
    rejects<std::invalid_argument>([]{NativePlanningConnection::create(std::unique_ptr<d::Connection>{});});
    rejects<std::invalid_argument>([&]{native_settings(owner,{},hints,conf_lease,names());});
    rejects<std::invalid_argument>([&]{native_settings(owner,manager,{},conf_lease,names());});
    // SQLConf's typed provenance gate cannot produce a nullable lease.
    rejects<std::invalid_argument>([&]{native_settings(owner,manager,hints,c::NativeSQLConfLease::acquire({}),names());});
    rejects<std::invalid_argument>([&]{native_settings(owner,manager,hints,conf_lease,{});});
    rejects<std::invalid_argument>([&]{native_settings(owner,manager,hints,conf_lease,Names::make(access,std::tuple<>{},[](c::PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;}));});
    for (bool ansi : {false, true}) {
        conf->set_conf_string("spark.sql.ansi.enabled", ansi ? "true" : "false");
        auto settings = make();
        check(settings.resolution_services->values().relations && settings.resolution_services->values().functions &&
            settings.check_analysis.grouping_type_check && settings.check_analysis.constant_evaluator,
            "factory supplies shared catalog services and real CheckAnalysis dependencies");
        auto plan = read_query(*owner.get());
        auto analyzer=make_node<AnalyzerHost>(manager,settings);
        auto tracker=make_node<c::QueryPlanningTracker>();
        const auto analyzed = analyzer->execute_and_check(plan, *tracker);
        check(analyzed->analyzed() && analyzer->execute_and_check(analyzed, *tracker) == analyzed,
            "factory settings are consumed by original Analyzer and CheckAnalysis without stage overrides");
        // Real default factory + fixed-point Analyzer, without a manual Stack
        // binding or a replacement resolution/checking stage.
        for (bool null_value : {false, true}) {
            auto rows = settings.resolution_services->values().cast(
                make_node<c::Literal>(d::Value("2")), d::LogicalType::INTEGER);
            auto raw = make_node<c::Stack>(c::Expression::Children{rows,
                make_node<c::Literal>(null_value ? d::Value() : d::Value::INTEGER(7)),
                make_node<c::Literal>(d::Value("x")), make_node<c::Literal>(d::Value::INTEGER(9))});
            c::LogicalPlan::Attributes aliases{
                make_node<c::UnresolvedAttribute>(std::vector<std::string>{"number"}),
                make_node<c::UnresolvedAttribute>(std::vector<std::string>{"text"})};
            auto pending = make_node<c::Generate>(raw, std::vector<int32_t>{}, true,
                std::optional<std::string>("stack_result"), aliases, make_node<c::OneRowRelation>());
            auto result = access.cast<const c::Generate>(analyzer->execute_and_check(pending, *tracker));
            auto stack = access.cast<const c::Stack>(result->generator());
            check(result->resolved() && result->analyzed() && stack->binding_matches_input() && stack->num_rows() == 2,
                "default Analyzer did not automatically bind computed Stack rows");
            check(stack->children()[0] == rows && !raw->binding_matches_input(),
                "Stack binding rewrote the control expression or mutated the input");
            check(stack->children()[1]->data_type() == d::LogicalType::INTEGER &&
                result->output()[0]->name() == "number" && result->output()[1]->name() == "text" &&
                result->output()[0]->nullable() && result->output()[0]->qualifier() == std::vector<std::string>{"stack_result"},
                "default Stack lost NULL coercion, output alias, qualifier or nullable schema");
            check(analyzer->execute_and_check(result, *tracker) == result,
                "analyzed Stack did not retain its fixed-point identity");
            auto forged = make_node<c::Stack>(raw->children().to_vector(), c::NativeStackBinding{rows, 3});
            rejects<std::invalid_argument>([&] {
                settings.resolution_services->values().validate_read_plan(make_node<c::Generate>(forged,
                    std::vector<int32_t>{}, false, std::optional<std::string>{},
                    c::LogicalPlan::Attributes{}, make_node<c::OneRowRelation>()));
            });
            c::Expression::Children changed{make_node<c::Literal>(d::Value::INTEGER(3)),
                make_node<c::Literal>(d::Value::INTEGER(7)), make_node<c::Literal>(d::Value::INTEGER(8)),
                make_node<c::Literal>(d::Value::INTEGER(9))};
            auto stale = access.cast<const c::Stack>(stack->with_new_children(changed));
            auto rebound = access.cast<const c::Generate>(analyzer->execute_and_check(
                make_node<c::Generate>(stale, std::vector<int32_t>{}, false, std::optional<std::string>{},
                    c::LogicalPlan::Attributes{}, make_node<c::OneRowRelation>()), *tracker));
            check(access.cast<const c::Stack>(rebound->generator())->num_rows() == 3 && rebound->output().size() == 1,
                "default Analyzer retained stale Stack rows/schema after a control rewrite");
        }
        collection_generate_contract(*analyzer, settings, *tracker);
        for (double probability : {0.0,0.5,1.0}) {
            auto sample = make_node<c::Sample>(0.0,probability,false,int64_t(123),plan);
            auto result = analyzer->execute_and_check(sample,*tracker);
            check(result->resolved() && result->analyzed() && result->output().size() == plan->output().size(),
                "default Analyzer did not retain its qualified native Sample");
        }
        for (const auto &sample : std::vector<c::LogicalPlan::Ptr>{
                make_node<c::Sample>(0.1,0.5,false,int64_t(7),plan),
                make_node<c::Sample>(0.0,0.5,true,int64_t(7),plan),
                make_node<c::Sample>(0.0,0.5,false,int64_t(-1),plan)})
            rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(sample); });
        auto wrong = std::make_shared<sql::internal::SQLConf>();
        sql::internal::SQLConf::with_existing_conf(wrong, [&] {
            rejects<c::UnsupportedAnalysisPath>([&] { analyzer->execute_and_check(analyzed, *tracker); });
            rejects<c::UnsupportedAnalysisPath>([&] { analyzer->execute(plan); });
        });
        for (const auto &change : std::vector<std::pair<std::string, std::string>>{
                {"spark.sql.caseSensitive", "true"},
                {"spark.sql.ansi.enabled", ansi ? "false" : "true"}}) {
            const auto before = conf->get_conf_string(change.first);
            conf->set_conf_string(change.first, change.second);
            rejects<c::UnsupportedAnalysisPath>([&] { settings.resolution_services->values().validate_read_plan(plan); });
            if (before) conf->set_conf_string(change.first, *before); else conf->unset_conf(change.first);
            settings.resolution_services->values().validate_read_plan(plan);
        }
        const auto project = c::CurrentAccess::get().cast<const c::Project>(plan);
        auto escaped = make_node<c::Project>(c::Project::ProjectList{
            make_node<c::AttributeReference>("key", d::LogicalType::BIGINT, false)}, project->child());
        rejects<std::invalid_argument>([&] { settings.resolution_services->values().validate_read_plan(escaped); });
    }
    });});
    // Only an explicit root of the actual helper state crosses owner frames.
    // End the producer frame before observing liveness or forcing collection.
    std::weak_ptr<d::Connection> weak;
    auto cast_root=heap.export_root([&](c::PlanningOwnerAccess &access){return sql::internal::SQLConf::with_existing_conf(conf,[&]{
        auto isolated=NativePlanningConnection::create(std::make_unique<d::Connection>(database));weak=isolated.get();
        auto settings=native_settings(isolated,access.borrow(manager_root),access.borrow(hints_root),conf_lease,names());
        return settings.resolution_services->values().cast.state();
    });});
    heap.collect();
    check(!weak.expired(), "standalone cast helper retains actual native connection");
    auto literal_root=heap.export_root([](c::PlanningOwnerAccess &){return make_node<c::Literal>(d::Value::BIGINT(7));});
    heap.invoke([&](c::PlanningOwnerAccess &access){
        c::CastSupport::CastFactory cast(access.borrow(cast_root));
        auto bound=cast(access.borrow(literal_root),d::LogicalType::DOUBLE);
        check(bound->native_binding().has_value(), "retained cast helper still performs actual native binding");
    });
    cast_root.reset();heap.collect();
    check(weak.expired(), "no hidden cycle retains query connection after final helper release");
    using Action=c::PlanningClosure<void()>;
    const auto retained_helper=[&](const auto &extract){
        auto action_root=heap.export_root([&](c::PlanningOwnerAccess &access){return sql::internal::SQLConf::with_existing_conf(conf,[&]{
            auto isolated=NativePlanningConnection::create(std::make_unique<d::Connection>(database));weak=isolated.get();
            auto plan=read_query(*isolated.get());
            auto settings=native_settings(isolated,access.borrow(manager_root),access.borrow(hints_root),conf_lease,names());
            return extract(access,settings,plan,access.borrow(literal_root)).state();
        });});
        heap.collect();
        check(!weak.expired(), "a standalone typed helper owns its borrowed connection");
        heap.invoke([&](c::PlanningOwnerAccess &access){sql::internal::SQLConf::with_existing_conf(conf,[&]{Action(access.borrow(action_root))();});});
        action_root.reset();heap.collect();
        check(weak.expired(), "standalone helper releases connection without an owner side-slot");
    };
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &,c::Expression::Ptr literal){
        using Captures=std::tuple<c::ConstantEvaluator,c::Expression::Ptr>;
        return Action::make(access,Captures{settings.check_analysis.constant_evaluator,literal},[](c::PlanningOwnerAccess &,const Captures &captured){
            const auto result=std::get<0>(captured)(std::get<1>(captured));
            check(result.value() && result.value()->GetValue<int64_t>() == 7,
                "retained constant provider evaluates with native engine");
        });
    });
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &,c::Expression::Ptr){
        auto grouping=settings.check_analysis.grouping_type_check;
        return Action::make(access,grouping,[](c::PlanningOwnerAccess &,const decltype(grouping) &captured){captured(d::LogicalType::BIGINT);});
    });
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &,c::Expression::Ptr literal){
        auto helper=settings.resolution_services->values().implicit_casts;using Captures=std::tuple<decltype(helper),c::Expression::Ptr>;
        return Action::make(access,Captures{helper,literal},[](c::PlanningOwnerAccess &,const Captures &captured){check(std::get<0>(captured)->apply(std::get<1>(captured))==std::get<1>(captured), "retained ImplicitTypeCoercion preserves literal");});
    });
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &,c::Expression::Ptr literal){
        auto helper=settings.resolution_services->values().string_promotion;using Captures=std::tuple<decltype(helper),c::Expression::Ptr>;
        return Action::make(access,Captures{helper,literal},[](c::PlanningOwnerAccess &,const Captures &captured){check(std::get<0>(captured)->apply(std::get<1>(captured))==std::get<1>(captured), "retained ordinary promotion preserves literal");});
    });
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &,c::Expression::Ptr literal){
        auto helper=settings.resolution_services->values().ansi_string_promotion;using Captures=std::tuple<decltype(helper),c::Expression::Ptr>;
        return Action::make(access,Captures{helper,literal},[](c::PlanningOwnerAccess &,const Captures &captured){check(std::get<0>(captured)->apply(std::get<1>(captured))==std::get<1>(captured), "retained ANSI promotion preserves literal");});
    });
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &plan,c::Expression::Ptr){
        auto helper=settings.resolution_services->values().collation_type_casts;using Captures=std::tuple<decltype(helper),LP>;
        return Action::make(access,Captures{helper,plan},[](c::PlanningOwnerAccess &,const Captures &captured){std::get<0>(captured)->apply(std::get<1>(captured));});
    });
    retained_helper([](c::PlanningOwnerAccess &access,const c::AnalyzerSettings &settings,const LP &plan,c::Expression::Ptr){
        auto validate=settings.resolution_services->values().validate_read_plan;using Captures=std::tuple<decltype(validate),LP>;
        return Action::make(access,Captures{validate,plan},[](c::PlanningOwnerAccess &,const Captures &captured){std::get<0>(captured)(std::get<1>(captured));});
    });
}

} // namespace

TEST(NativeAnalyzerSettings, ImplicitTypeBindingsKeepNativeTargetSelectionAndRejectUnqualifiedFamilies) {
    d::DuckDB database(nullptr);
    execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto owner = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        const auto bindings = native_implicit_type_coercion_bindings(access, owner);
        const auto common = bindings.common(c::AnnotatedType(d::LogicalType::INTEGER),
            c::AnnotatedType(d::LogicalType::BIGINT));
        ASSERT_TRUE(common);
        EXPECT_EQ(common->native_type, d::LogicalType::BIGINT);
        const auto reversed = bindings.common(c::AnnotatedType(d::LogicalType::BIGINT),
            c::AnnotatedType(d::LogicalType::INTEGER));
        ASSERT_TRUE(reversed);
        EXPECT_EQ(reversed->native_type, common->native_type);
        const auto integer = make_node<c::Literal>(d::Value::INTEGER(7));
        const auto unchanged = bindings.implicit(integer, c::NativeInputType::exact(d::LogicalType::INTEGER));
        ASSERT_TRUE(unchanged);
        EXPECT_EQ(*unchanged, integer);
        const auto requirement = c::NativeInputType::one_of({
            c::NativeInputType::exact(d::LogicalType::BIGINT),
            c::NativeInputType::exact(d::LogicalType::DOUBLE)});
        EXPECT_EQ(bindings.concrete(requirement).native_type, d::LogicalType::BIGINT);
        const auto null_cast = bindings.implicit(make_node<c::Literal>(d::Value()), requirement);
        ASSERT_TRUE(null_cast);
        EXPECT_EQ((*null_cast)->data_type(), d::LogicalType::BIGINT);
        EXPECT_TRUE((*null_cast)->resolved());
        const auto wider = bindings.implicit(integer, c::NativeInputType::exact(d::LogicalType::BIGINT));
        ASSERT_TRUE(wider);
        EXPECT_EQ((*wider)->data_type(), d::LogicalType::BIGINT);
        EXPECT_TRUE((*wider)->resolved());
        EXPECT_THROW(bindings.concrete(c::NativeInputType::numeric()), c::UnsupportedAnalysisPath);
        EXPECT_THROW(bindings.common(c::AnnotatedType(d::LogicalType::LIST(d::LogicalType::INTEGER)),
            c::AnnotatedType(d::LogicalType::INTEGER)), c::UnsupportedAnalysisPath);
        EXPECT_THROW(bindings.concrete(c::NativeInputType::exact(d::LogicalType::LIST(d::LogicalType::INTEGER))),
            c::UnsupportedAnalysisPath);
        EXPECT_EQ(bindings.concrete(requirement).native_type, d::LogicalType::BIGINT);
    });
}

TEST(NativeAnalyzerSettings, AnsiDateFieldCoercionUsesNativeDateCastOnlyForTimestampInputs) {
    d::DuckDB database(nullptr);
    execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto owner = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        const auto bindings = native_implicit_type_coercion_bindings(access, owner);
        const auto helper = make_node<c::AnsiGetDateFieldOperationsTypeCoercion>(bindings.cast);
        const c::TreeNodeTag<int> tag{"ansi_date_field_coercion"};
        for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::TIMESTAMP,
                d::LogicalType::TIMESTAMP_TZ, d::LogicalType::TIMESTAMP_S,
                d::LogicalType::TIMESTAMP_MS, d::LogicalType::TIMESTAMP_NS}) {
            const auto input = make_node<c::AttributeReference>("timestamp_input", type, false);
            const auto original = make_node<c::Year>(input);
            original->set_tag_value(tag, 17);
            const auto result = access.cast<const c::Year>(helper->apply(original));
            ASSERT_TRUE(result);
            const auto cast = access.cast<const c::Cast>(result->child());
            ASSERT_TRUE(cast);
            EXPECT_EQ(cast->child(), input);
            EXPECT_EQ(cast->data_type(), d::LogicalType::DATE);
            EXPECT_EQ(cast->mode(), c::CastMode::Native);
            EXPECT_TRUE(cast->binding_matches_input());
            EXPECT_TRUE(cast->resolved());
            EXPECT_TRUE(result->resolved());
            EXPECT_EQ(result->get_tag_value(tag), std::optional<int>{17});
            EXPECT_EQ(original->child(), input);
            EXPECT_EQ(helper->apply(result), result);
        }
        const auto missing = make_node<c::AnsiGetDateFieldOperationsTypeCoercion>();
        for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::DATE, d::LogicalType::VARCHAR}) {
            const auto field = make_node<c::Year>(make_node<c::AttributeReference>("other_input", type));
            EXPECT_EQ(missing->apply(field), field);
        }
        const auto timestamp_field = make_node<c::Year>(
            make_node<c::AttributeReference>("needs_cast", d::LogicalType::TIMESTAMP));
        EXPECT_THROW(missing->apply(timestamp_field), std::logic_error);
    });
}

TEST(NativeAnalyzerSettings, ImplicitCastDistinguishesNoResultFromNullExpressionWithoutReplacingFunction) {
    d::DuckDB database(nullptr);
    execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto owner = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        const auto function = bind_native_scalar_function(*owner.get(), "main", "abs",
            {c::AnnotatedType(d::LogicalType::DOUBLE)});
        const auto input = make_node<c::Literal>(d::Value::INTEGER(7));
        const auto original = make_node<c::ApplyFunctionExpression>(function, c::Expression::Children{input});
        const auto no_result = c::ImplicitTypeCoercion::ImplicitCast::make(access, std::tuple<>{},
            [](c::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &,
                    const c::NativeInputType &) -> std::optional<c::Expression::Ptr> { return {}; });
        const auto declined = make_node<c::ImplicitTypeCoercion>(
            c::ImplicitTypeCoercion::FindTightestCommonType{}, no_result);
        EXPECT_EQ(declined->apply(original), original);
        EXPECT_FALSE(original->resolved());
        const auto null_expression = c::ImplicitTypeCoercion::ImplicitCast::make(access, std::tuple<>{},
            [](c::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &,
                    const c::NativeInputType &) -> std::optional<c::Expression::Ptr> {
                return std::optional<c::Expression::Ptr>{c::Expression::Ptr{}};
            });
        const auto invalid = make_node<c::ImplicitTypeCoercion>(
            c::ImplicitTypeCoercion::FindTightestCommonType{}, null_expression);
        for (unsigned repeat = 0; repeat != 2; ++repeat) {
            try {
                (void)invalid->apply(original);
                FAIL() << "expected null implicit Cast result refusal";
            } catch (const std::logic_error &error) {
                EXPECT_EQ(std::string(error.what()), "native implicit cast returned null expression");
            }
            EXPECT_EQ(original->function(), function);
            ASSERT_EQ(original->children().size(), 1U);
            EXPECT_EQ(original->children()[0], input);
        }
        const auto unchanged = c::ImplicitTypeCoercion::ImplicitCast::make(access, std::tuple<>{},
            [](c::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &child,
                    const c::NativeInputType &) -> std::optional<c::Expression::Ptr> { return child; });
        const auto identity = make_node<c::ImplicitTypeCoercion>(
            c::ImplicitTypeCoercion::FindTightestCommonType{}, unchanged);
        EXPECT_EQ(identity->apply(original), original);
        EXPECT_FALSE(original->resolved());
        EXPECT_EQ(declined->apply(original), original);
    });
}

TEST(NativeAnalyzerSettings, FactoryPreservesSessionSettings) {
    d::DuckDB database(nullptr);
    factory_contract(database);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
