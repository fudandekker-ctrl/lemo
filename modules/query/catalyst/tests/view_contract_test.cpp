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
#include "lemo/catalyst/analysis/eliminate_view.hpp"
#include "lemo/catalyst/analysis/view_resolution.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/catalyst/analysis/get_column_by_ordinal.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "lemo/catalyst/analysis/add_metadata_columns.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/resolve_hints.hpp"
#include "lemo/catalyst/analysis/resolve_relations.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Exception, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Exception &) { rejected = true; }
    check(rejected, message);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
RelationResolution::NameComparator comparator(){auto access=CurrentAccess::get();return RelationResolution::NameComparator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string&a,const std::string&b){return a==b;});}
const LogicalPlan::Resolver exact = [](const std::string &a, const std::string &b) { return a == b; };
auto integer(int n) { return make<Literal>(d::Value::INTEGER(n)); }
auto alias(Expression::Ptr expression, std::string name = "v") { return make<Alias>(std::move(expression),std::move(name)); }
auto project(Expression::Ptr expression, Plan child = make<OneRowRelation>()) {
    return make<Project>(Project::ProjectList{alias(std::move(expression))},std::move(child));
}
class ViewResolutionEvents final : public lemo::execution::PlanningHeapObject {
    struct GCArgs { std::tuple<std::vector<std::string>> fields; };
    friend struct NodeFactory<ViewResolutionEvents>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {{std::vector<std::string>{}}}; }
public:
    ViewResolutionEvents(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void record(std::string event) const { fields_.get<0>().push_back(std::move(event)); }
    void clear() const { fields_.get<0>().clear(); }
    const std::vector<std::string> &values() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    mutable PlanningFields<std::vector<std::string>> fields_;
};

CatalogTable descriptor() {
    CatalogColumnStat col{BigInt(2),std::string("-1"),std::string("10"),BigInt(0),int64_t(4),int64_t(4),Histogram{1.0,{{-1,10,2}}},2};
    return CatalogTable(TableIdentifier("view", "db", "cat"),CatalogTableType::VIEW,
        CatalogStorageFormat{std::string("file:///owned/path"),std::string("input"),std::string("output"),std::string("serde"),true,{{"storage","setting"}}},
        PlanSchema{{StructField{"x",d::LogicalType::INTEGER,false,{},{}},StructField{"p",d::LogicalType::VARCHAR,true,{},{}}}},
        std::string("provider"),std::vector<std::string>{"p"},BucketSpec(2,{"x"},{"x"},16),"alice",123,456,"4.0.1",
        {{"view.sqlConfig.native.setting","captured"},{"unrelated","kept"}},CatalogStatistics{BigInt(100),BigInt(2),{{"x",col}}},
        std::string("select x,p from source"),std::string("comment"),std::string("collation"),std::vector<std::string>{"unsupported"},
        true,false,{{"ignored","property"}},std::string("SELECT x,p FROM source"));
}
void metadata_contracts() {
    TableIdentifier id("a`b", "d.b", "c");
    check(id.name_parts() == std::vector<std::string>({"c","d.b","a`b"}) && id.quoted_string() == "`c`.`d.b`.`a``b`" &&
        id.to_string() == id.quoted_string() && id.unquoted_string() == "c.d.b.a`b", "source identifier escaping and quoted display");
    check(TableIdentifier("x").quoted_string() == "`x`" && TableIdentifier("x","db").quoted_string() == "`db`.`x`", "one/two part identifiers");
    rejects<std::invalid_argument>([] { TableIdentifier("x",{},"cat"); }, "catalog requires database");
    const auto table = descriptor();
    const auto copy = descriptor();
    check(table == copy && table.hash_code() == copy.hash_code(), "all metadata has value identity");
    check(table.identifier == TableIdentifier("view","db","cat") && table.table_type == CatalogTableType::VIEW &&
        table.storage.location_uri == std::optional<std::string>("file:///owned/path") && table.storage.compressed &&
        table.storage.input_format == std::optional<std::string>("input") && table.storage.output_format == std::optional<std::string>("output") &&
        table.storage.serde == std::optional<std::string>("serde") && table.storage.properties.at("storage") == "setting", "storage descriptor retains all fields");
    check(table.schema.fields.size() == 2 && table.provider == std::optional<std::string>("provider") &&
        table.partition_column_names == std::vector<std::string>{"p"} && table.bucket_spec->num_buckets == 2 &&
        table.bucket_spec->bucket_column_names == std::vector<std::string>{"x"} && table.bucket_spec->sort_column_names == std::vector<std::string>{"x"} &&
        table.owner == "alice" && table.create_time == 123 && table.last_access_time == 456 && table.create_version == "4.0.1", "schema and creation authority retained");
    const auto &col = table.stats->col_stats.at("x");
    check(table.stats->size_in_bytes == 100 && table.stats->row_count == std::optional<BigInt>(2) &&
        col.distinct_count == std::optional<BigInt>(2) && col.min == std::optional<std::string>("-1") && col.max == std::optional<std::string>("10") &&
        col.null_count == std::optional<BigInt>(0) && col.avg_len == std::optional<int64_t>(4) && col.max_len == std::optional<int64_t>(4) &&
        col.histogram->bins.size() == 1 && col.version == 2, "catalog stats retain external strings and no Attribute identity");
    check(table.view_text == std::optional<std::string>("select x,p from source") && table.comment == std::optional<std::string>("comment") &&
        table.collation == std::optional<std::string>("collation") && table.unsupported_features == std::vector<std::string>{"unsupported"} &&
        table.tracks_partitions_in_catalog && !table.schema_preserves_case && table.ignored_properties.at("ignored") == "property" &&
        table.view_original_text == std::optional<std::string>("SELECT x,p FROM source"), "all remaining source catalog fields retained");
    const std::vector<std::function<void(CatalogTable &)>> mutations = {
        [](auto &t) { t.identifier.table = "other"; }, [](auto &t) { t.table_type = CatalogTableType::EXTERNAL; },
        [](auto &t) { t.storage.properties["storage"] = "other"; }, [](auto &t) { t.schema.fields.push_back(StructField{"extra",d::LogicalType::INTEGER,true,{},{}}); },
        [](auto &t) { t.provider = "other"; }, [](auto &t) { t.partition_column_names = {}; }, [](auto &t) { t.bucket_spec.reset(); },
        [](auto &t) { t.owner = "bob"; }, [](auto &t) { ++t.create_time; }, [](auto &t) { ++t.last_access_time; },
        [](auto &t) { t.create_version = "other"; }, [](auto &t) { t.properties["unrelated"] = "other"; },
        [](auto &t) { t.stats->col_stats.at("x").min = "0"; }, [](auto &t) { t.view_text = "other"; },
        [](auto &t) { t.comment.reset(); }, [](auto &t) { t.collation.reset(); }, [](auto &t) { t.unsupported_features.clear(); },
        [](auto &t) { t.tracks_partitions_in_catalog = false; }, [](auto &t) { t.schema_preserves_case = true; },
        [](auto &t) { t.ignored_properties.clear(); }, [](auto &t) { t.view_original_text.reset(); }
    };
    check(mutations.size() == 21, "all 21 constructor fields covered");
    for (const auto &mutate : mutations) { auto changed = table; mutate(changed); check(!(changed == table), "every catalog field participates in equality"); }
    check(table.partition_schema().fields == std::vector<StructField>{table.schema.fields[1]} &&
        table.data_schema().fields == std::vector<StructField>{table.schema.fields[0]}, "partition and data schemas preserve full fields");
    check(table.view_sql_configs() == std::map<std::string,std::string>{{"native.setting","captured"}}, "captured view config prefix extraction");
    auto wrong = table; wrong.partition_column_names = {"x"};
    rejects<std::exception>([&] { wrong.partition_schema(); }, "partition suffix schema inconsistency rejected");
    for (int count : {0,-1,17}) {
        bool rejected = false;
        try { BucketSpec(count,{"x"},{},16); } catch (const AnalysisException &e) {
            rejected = true;
            check(e.condition == "_LEGACY_ERROR_TEMP_1083" && e.sql_state.empty() &&
                e.parameters.at("bucketingMaxBuckets") == "16" && e.parameters.at("numBuckets") == std::to_string(count), "source invalid bucket error and query config");
        }
        check(rejected,"invalid bucket rejected");
    }
    check(BucketSpec(16,{"x"},{},16).num_buckets == 16, "configured bucket maximum accepted");
    const auto bound = col.to_plan_stat("x", d::LogicalType::INTEGER);
    check(bound.min == d::Value::INTEGER(-1) && bound.max == d::Value::INTEGER(10) &&
        bound.distinct_count == col.distinct_count && bound.null_count == col.null_count &&
        bound.avg_len == col.avg_len && bound.max_len == col.max_len &&
        bound.histogram == col.histogram && bound.version == col.version,
        "catalog statistics bind integer bounds and preserve column metadata");
    auto legacy = col;
    legacy.version = 1;
    legacy.min = "2020-01-01";
    legacy.max = "2020-01-02";
    rejects<std::logic_error>([&] { legacy.to_plan_stat("x", d::LogicalType::DATE); },
        "legacy date statistics require a conversion provider");
    rejects<std::logic_error>([&] { col.to_map("x"); }, "catalog column stats encoding explicitly unsupported");
    const auto output = make<AttributeReference>("x", d::LogicalType::INTEGER, false);
    const auto plan_stats = table.stats->to_plan_stats({output}, true);
    check(plan_stats.row_count == table.stats->row_count &&
        plan_stats.attribute_stats.size() == 1 && plan_stats.attribute_stats.get(*output) == bound,
        "plan statistics attach the bound column statistics to the output identity");
}
void view_and_canonical_contracts() {
    auto x = make<AttributeReference>("x",d::LogicalType::INTEGER,false);
    auto y = make<AttributeReference>("y",d::LogicalType::INTEGER,false);
    auto relation = make<LocalRelation>(LogicalPlan::Attributes{x,y});
    auto desc = descriptor(); auto view = make<View>(desc,false,relation);
    desc.properties["unrelated"] = "changed"; desc.storage.properties["storage"] = "changed";
    check(view->desc().properties.at("unrelated") == "kept" && view->desc().storage.properties.at("storage") == "setting", "view owns complete immutable metadata snapshot");
    check(view->output() == relation->output() && view->metadata_output().empty() && view->expressions().empty() && !view->max_rows(), "view output and source metadata/cardinality contracts");
    auto row = make<OneRowRelation>();
    auto rewritten = cast<const View>(view->with_new_children({row}));
    check(rewritten && rewritten->desc() == view->desc() && !rewritten->is_temp_view() && rewritten->child() == row && view->child() == relation,
        "immutable child copy retains complete view identity");
    auto unresolved = make<UnresolvedRelation>(std::vector<std::string>{"unresolved"});
    auto marked = descriptor(); marked.properties[CatalogTable::view_storing_analyzed_plan] = "false";
    rejects<std::invalid_argument>([&] { make<View>(marked,true,unresolved); }, "analyzed temp plan requires resolved child based on property presence, not value");
    check(!make<View>(marked,false,unresolved)->is_temp_view_storing_analyzed_plan(), "permanent view does not inherit temporary analyzed-plan mode");
    check(make<View>(marked,true,relation)->is_temp_view_storing_analyzed_plan(), "resolved temporary view accepts present marker");
    d::DuckDB db(nullptr); d::Connection connection(db);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({x,y}));
    auto cast_x = compiler.bind_cast(make<Cast>(x,d::LogicalType::INTEGER));
    auto cast_y = compiler.bind_cast(make<Cast>(y,d::LogicalType::INTEGER));
    auto identity = make<Project>(Project::ProjectList{alias(cast_x,"x"),alias(cast_y,"y")},relation);
    check(identity->resolved(), "native-bound cast identity projection is resolved");
    check(make<View>(descriptor(),false,identity)->canonicalized()->fast_equals(*relation->canonicalized()), "source canonicalizer removes only no-op cast/alias projection");
    auto retained = [&](const PlanningBorrow<const Project> &p) {
        auto canonical = make<View>(descriptor(),false,p)->canonicalized();
        check(canonical->fast_equals(*p->canonicalized()), "view delegates non-removable projection to its own canonical form");
    };
    retained(make<Project>(Project::ProjectList{alias(cast_x,"renamed"),alias(cast_y,"y")},relation));
    retained(make<Project>(Project::ProjectList{alias(cast_y,"y"),alias(cast_x,"x")},relation));
    auto widen = compiler.bind_cast(make<Cast>(x,d::LogicalType::BIGINT));
    retained(make<Project>(Project::ProjectList{alias(widen,"x"),alias(cast_y,"y")},relation));
    retained(make<Project>(Project::ProjectList{x,y},relation));
    auto unbound = make<Project>(Project::ProjectList{alias(make<Cast>(x,d::LogicalType::INTEGER),"x"),alias(cast_y,"y")},relation);
    check(!unbound->resolved(), "native binding is required before cast canonical removal"); retained(unbound);
    check(view->canonicalized()->fast_equals(*relation->canonicalized()), "ordinary view container canonicalizes directly to body");
}
void complete_view_description_contracts() {
    LogicalPlan::Attributes columns;
    for (int i = 0; i < 27; ++i) columns.push_back(make<AttributeReference>("view_column_" + std::to_string(i), d::LogicalType::INTEGER));
    const auto relation = make<LocalRelation>(columns);
    const auto permanent = make<View>(descriptor(), false, relation);
    const auto temporary = make<View>(descriptor(), true, relation);
    const auto code = permanent->as_code(), json = permanent->to_json();
    check(code != temporary->as_code() && json != temporary->to_json() &&
        json.find("\"desc\":{") != std::string::npos && json.find("\"isTempView\":false") != std::string::npos &&
        code.find("),false,") != std::string::npos && code.find(relation->as_code()) != std::string::npos,
        "View Product diagnostics retain complete descriptor, temporary flag and actual child");
    for (const auto *fact : {"file:///owned/path", "storage", "schema", "bucketSpec", "alice", "createTime", "createVersion",
            "stats", "histogram", "select x,p from source", "comment", "collation", "unsupportedFeatures", "ignoredProperties", "viewOriginalText"})
        check(code.find(fact) != std::string::npos && json.find(fact) != std::string::npos, "View diagnostics retain every existing CatalogTable field domain");
    check(code.find(columns.back()->as_code()) != std::string::npos && json.find(columns.back()->to_json()) != std::string::npos,
        "complete View diagnostics retain child fields beyond display truncation");
    const auto displayed = permanent->simple_string(1);
    check(displayed == "View (" + descriptor().identifier.to_string() + ", [" + columns[0]->simple_string(1) + ", ... 26 more fields])" &&
        permanent->simple_string(0) == "View (" + descriptor().identifier.to_string() + ", [... 27 more fields])" &&
        make<View>(descriptor(), false, make<OneRowRelation>())->simple_string(-1) == "View (" + descriptor().identifier.to_string() + ", [])",
        "View simpleString follows source identifier/output and maxFields boundaries");
    auto changed = descriptor(); changed.comment = "another descriptor";
    const auto other = make<View>(changed, false, relation);
    check(other->as_code() != code && other->to_json() != json && !other->fast_equals(*permanent), "View descriptor fields are observable beyond identifier identity");
    const auto clone = cast<const View>(temporary->clone());
    check(clone && clone->desc() == temporary->desc() && clone->is_temp_view() && clone->fast_equals(*temporary) &&
        clone->hash_code() == temporary->hash_code() && clone->as_code() == temporary->as_code() && clone->to_json() == temporary->to_json(),
        "View clone preserves all three Product fields and structural hash");
}
void view_canonical_type_contracts() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    const auto scalar = d::LogicalType::STRUCT({{"nested", d::LogicalType::INTEGER}});
    const std::vector<d::LogicalType> types{scalar, d::LogicalType::LIST(scalar),
        d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::LIST(scalar))};
    for (const auto &type : types) {
        for (const bool missing_input : {true, false}) {
            const auto defaults = TypeAnnotations::native_empty(type);
            const auto input_annotations = missing_input ? TypeAnnotationsPtr{} : defaults;
            const auto target_annotations = missing_input ? defaults : TypeAnnotationsPtr{};
            const auto field = make<AttributeReference>("x", type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{},
                std::optional<TypeAnnotationsPtr>{input_annotations});
            const auto relation = make<LocalRelation>(LogicalPlan::Attributes{field});
            lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({field}));
            const auto casted = compiler.bind_cast(make<Cast>(field, type, CastMode::Native, std::optional<NativeCastBinding>{}, target_annotations));
            check(bool(field->type_annotations()) == !missing_input && bool(casted->type_annotations()) == missing_input,
                "View canonical regression fixture actually preserves absent versus present default annotations after binding");
            const auto projection = make<Project>(Project::ProjectList{alias(casted, "x")}, relation);
            check(projection->resolved() && make<View>(descriptor(), false, projection)->canonicalized()->fast_equals(*relation->canonicalized()),
                "View source DataType equality ignores unknown versus explicit default annotations in either direction recursively");
        }
    }
    const auto list_type = d::LogicalType::LIST(scalar);
    const auto partial = TypeAnnotations::collection(list_type, true);
    const auto partial_field = make<AttributeReference>("x", list_type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, partial);
    const auto partial_relation = make<LocalRelation>(LogicalPlan::Attributes{partial_field});
    lemo::CatalystExpressionCompiler partial_compiler(connection, AttributeSeq({partial_field}));
    const auto complete = TypeAnnotations::native_empty(list_type);
    const auto partial_cast = partial_compiler.bind_cast(make<Cast>(partial_field, list_type, CastMode::Native, std::optional<NativeCastBinding>{}, complete));
    check(partial_field->type_annotations() && !partial_field->type_annotations()->children()[0] &&
        partial_cast->type_annotations()->children()[0], "View regression includes missing annotations nested inside present containers");
    const auto partial_projection = make<Project>(Project::ProjectList{alias(partial_cast, "x")}, partial_relation);
    check(make<View>(descriptor(), false, partial_projection)->canonicalized()->fast_equals(*partial_relation->canonicalized()),
        "source DataType defaults normalize recursively even when only a nested annotation container is absent");
    const auto defaults = TypeAnnotations::native_empty(scalar);
    const auto not_null = TypeAnnotations::struct_type(scalar, {{"nested", d::LogicalType::INTEGER, false, {}, {}}});
    const auto tagged = TypeAnnotations::struct_type(scalar, {{"nested", d::LogicalType::INTEGER, true, MetadataBuilder{}.put("comment", std::string("kept")).build(), {}}});
    for (const auto &facts : {not_null, tagged}) {
        const auto field = make<AttributeReference>("x", scalar, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
        const auto relation = make<LocalRelation>(LogicalPlan::Attributes{field});
        lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({field}));
        const auto casted = compiler.bind_cast(make<Cast>(field, scalar, CastMode::Native, std::optional<NativeCastBinding>{}, defaults));
        const auto projection = make<Project>(Project::ProjectList{alias(casted, "x")}, relation);
        check(make<View>(descriptor(), false, projection)->canonicalized()->fast_equals(*projection->canonicalized()),
            "View cannot discard actual nested nullability or metadata differences as annotation-container noise");
    }
    const auto renamed_type = d::LogicalType::STRUCT({{"NESTED", d::LogicalType::INTEGER}});
    const auto field = make<AttributeReference>("x", scalar);
    const auto relation = make<LocalRelation>(LogicalPlan::Attributes{field});
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({field}));
    const auto renamed_cast = compiler.bind_cast(make<Cast>(field, renamed_type, CastMode::Native, std::optional<NativeCastBinding>{}, TypeAnnotations::native_empty(renamed_type)));
    const auto renamed_projection = make<Project>(Project::ProjectList{alias(renamed_cast, "x")}, relation);
    check(make<View>(descriptor(), false, renamed_projection)->canonicalized()->fast_equals(*renamed_projection->canonicalized()),
        "source DataType equality remains case-sensitive for actual nested field names");
}
void effective_view_configuration_contracts() {
    const auto active = lemo::sql::internal::SQLConf::get();
    const auto previous = active->get_all_confs();
    active->set_conf_string("spark.sql.legacy.useCurrentConfigsForView", "true");
    active->set_conf_string("spark.sql.assumeAnsiFalseIfNotPersisted.enabled", "true");
    active->set_conf_string("spark.sql.caseSensitive", "true");
    active->set_conf_string("spark.sql.catalog.view_test", "active.catalog");
    const std::map<std::string, std::string> captured{{"spark.sql.caseSensitive", "false"},
        {"spark.sql.catalog.view_test", "captured.catalog"}, {"view.test.opaque", "kept"}};
    check(View::effective_sql_conf(captured, false, "4.0.1") == active,
        "permanent View may reuse exact active SQLConf under source legacy flag");
    const auto temporary = View::effective_sql_conf(captured, true, "4.0.1");
    check(temporary != active && !temporary->case_sensitive_analysis() && temporary->get_conf_string("view.test.opaque") == std::optional<std::string>("kept") &&
        temporary->get_conf_string("spark.sql.catalog.view_test") == std::optional<std::string>("active.catalog") && temporary->ansi_enabled(),
        "temporary View always uses captured settings with source retained catalog flags and 4.x ANSI default");
    active->set_conf_string("spark.sql.legacy.useCurrentConfigsForView", "false");
    check(!View::effective_sql_conf(captured, false, "3.5.0")->ansi_enabled() && !View::effective_sql_conf(captured, false)->ansi_enabled(),
        "source captured View without ANSI uses false for pre-4.x or absent create version");
    auto explicit_ansi = captured; explicit_ansi["spark.sql.ansi.enabled"] = "true";
    check(View::effective_sql_conf(explicit_ansi, false, "3.5.0")->ansi_enabled(), "explicit captured ANSI overrides version inference");
    check(active->case_sensitive_analysis(), "View configuration helper does not mutate active SQLConf");
    for (const auto *key : {"spark.sql.legacy.useCurrentConfigsForView", "spark.sql.assumeAnsiFalseIfNotPersisted.enabled", "spark.sql.caseSensitive", "spark.sql.catalog.view_test"}) {
        const auto found = previous.find(key);
        if (found == previous.end()) active->unset_conf(key); else active->set_conf_string(key, found->second);
    }
}
void legacy_view_projection_contracts() {
    auto metadata = descriptor();
    metadata.schema.fields.resize(1);
    metadata.schema.fields.front().name = "_c0";
    metadata.properties["view.query.out.numCols"] = "0";
    const auto body = project(integer(1));

    const auto binding = cast<const Project>(ViewResolution::project_saved_output(metadata, ViewSchemaMode::Binding, body));
    const auto saved_alias = cast<const Alias>(binding->project_list()[0]);
    const auto upcast = cast<const UpCast>(saved_alias->child());
    const auto ordinal = cast<const GetColumnByOrdinal>(upcast->child());
    check(saved_alias->name() == "_c0" && ordinal && ordinal->ordinal() == 0,
        "legacy Hive view binds its stored column by position");

    const auto compensation = cast<const Project>(ViewResolution::project_saved_output(metadata, ViewSchemaMode::Compensation, body));
    const auto compensated_alias = cast<const Alias>(compensation->project_list()[0]);
    const auto compensated_cast = cast<const Cast>(compensated_alias->child());
    check(compensated_cast && compensated_cast->mode() == CastMode::Native,
        "legacy view compensation uses a throwing native cast");
}
void elimination_contracts() {
    auto row = make<OneRowRelation>();
    auto inner = make<View>(descriptor(),false,row);
    auto nested = make<View>(descriptor(),false,inner);
    auto rule=make<EliminateView>();
    check(rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.EliminateView" && rule->apply(nested) == row && rule->apply(row) == row,
        "source ordinary transformUp removes adjacent view wrappers in one pass");
    auto selected = project(integer(9),nested); selected->set_analyzed();
    auto cleaned = cast<const Project>(rule->apply(selected));
    check(cleaned && cleaned->child() == row && selected->child() == nested && rule->apply(cleaned) == cleaned, "post-analysis cleanup is immutable and idempotent");
    auto held = make<ScalarSubquery>(project(integer(1),nested));
    auto host = project(held);
    check(rule->apply(host) == host && held->plan()->children()[0] == nested, "ordinary elimination does not prematurely recurse held subquery plan");
    rejects<std::invalid_argument>([&] { rule->apply({}); }, "null view cleanup input rejected");
}
class HintHandler final:public HintErrorHandler {
    struct GCArgs{std::tuple<int>fields;};friend struct NodeFactory<HintHandler>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    HintHandler(PlanningOwnerAccess &access,GCArgs &&args)noexcept:HintErrorHandler(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{HintErrorHandler::Trace(v);fields_.Trace(v);}
    int missing()const{return fields_.get<0>();}
    void hint_not_recognized(const std::string &,const Expression::Children &)const override{throw std::runtime_error("unexpected unknown hint");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &names)const override{check(names==std::set<std::vector<std::string>>{{"inside"}},"hidden relation remains unmatched");++fields_.get<0>();}
    void join_not_found_for_join_hint(const HintInfo &)const override{throw std::runtime_error("unexpected join callback");}
    void join_hint_not_supported(const HintInfo &,const std::string &)const override{throw std::runtime_error("unexpected strategy callback");}
    void hint_overridden(const HintInfo &)const override{throw std::runtime_error("unexpected override callback");}
private:mutable PlanningFields<int>fields_;
};
class MetadataSource final:public ExposesMetadataColumns<LeafNode> {
    using Local=std::tuple<Attributes,Attributes,bool>;using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};friend struct NodeFactory<MetadataSource>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes data,Attributes metadata,bool exposed=false){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Local>::store(access,Local(std::move(data),std::move(metadata),exposed))}};}
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    MetadataSource(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ExposesMetadataColumns<LeafNode>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ExposesMetadataColumns<LeafNode>::Trace(v);fields_.Trace(v);}
    Attributes output()const override{const auto data=values();auto output=std::get<0>(data);const auto &metadata=std::get<1>(data);if(std::get<2>(data))output.insert(output.end(),metadata.begin(),metadata.end());return output;}
    Attributes metadata_output()const override{return std::get<1>(values());}
    Ptr with_metadata_columns()const override{const auto data=values();return make<MetadataSource>(std::get<0>(data),std::get<1>(data),true);}
    bool exposed()const{return std::get<2>(fields_.get<0>());}
    std::string node_name()const override{return "ViewMetadataSource";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"metadata leaf expressions");return copy_with_children({});}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"metadata leaf children");const auto data=values();return make<MetadataSource>(std::get<0>(data),std::get<1>(data),std::get<2>(data));}
    bool same_parameters(const LogicalPlan&p)const override{const auto a=values(),b=static_cast<const MetadataSource&>(p).values();return std::get<2>(a)==std::get<2>(b)&&std::get<0>(a)==std::get<0>(b)&&std::get<1>(a)==std::get<1>(b);}
    size_t parameter_hash()const override{const auto data=values();return size_t(exposed())+std::get<0>(data).size()+std::get<1>(data).size();}
private:PlanningFields<Stored>fields_;
};
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
    std::optional<PlanningBorrow<const TemporaryViewRelation>>get_raw_local_or_global_temp_view(const std::vector<std::string>&)const override{return {};}
private:PlanningFields<>fields_;
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
private:PlanningFields<>fields_;
};
class CountingResolution final:public RelationResolution {
    struct GCArgs{BaseGCArgs base;std::tuple<int>fields;};friend struct NodeFactory<CountingResolution>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager){return {prepare_base(access,manager,comparator()),{0}};}
public:
    CountingResolution(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RelationResolution(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RelationResolution::Trace(v);fields_.Trace(v);}
    std::optional<Plan>resolve_relation(const PlanningBorrow<const UnresolvedRelation> &,std::optional<TimeTravelSpec>)const override{++fields_.get<0>();return make<OneRowRelation>();}
    int calls()const{return fields_.get<0>();}
private:mutable PlanningFields<int>fields_;
};
auto consumer_contracts() {
    auto hidden_relation = make<UnresolvedRelation>(std::vector<std::string>{"inside"});
    auto view = make<View>(descriptor(),false,hidden_relation);
    auto handler=make<HintHandler>();
    auto hint = make<UnresolvedHint>("BROADCAST",Expression::Children{make<Literal>(d::Value("inside"))},view);
    check(make<ResolveHints::ResolveJoinStrategyHints>(handler)->apply(hint) == view && handler->missing() == 1 && view->child() == hidden_relation,
        "source typed View scope prevents outer hint from targeting internal relation");
    auto visible = make<AttributeReference>("visible",d::LogicalType::INTEGER);
    auto hidden = MetadataAttribute::create("hidden",d::LogicalType::BIGINT);
    auto source = make<MetadataSource>(LogicalPlan::Attributes{visible},LogicalPlan::Attributes{hidden});
    auto metadata_view = make<View>(descriptor(),false,source);
    check(source->metadata_output().size() == 1 && metadata_view->metadata_output().empty() && !metadata_view->resolve({"hidden"},exact), "hidden scan metadata is unavailable through view output resolution");
    // Source restores old, unannotated attributes only from immediate child metadataOutput.
    auto stale = make<AttributeReference>(hidden->name(),hidden->data_type(),hidden->nullable(),Metadata{},hidden->expr_id());
    auto stale_host = project(stale,metadata_view);
    check(make<AddMetadataColumns>()->apply(stale_host) == stale_host && !source->exposed(), "metadata restoration cannot infer hidden view attributes from deeper scan");
    auto manager = make<CatalogManager>(make<Plugin>(),make<Session>());
    auto relations = make<CountingResolution>(manager);
    auto resolver=make<ResolveRelations>(relations);
    rejects<UnsupportedAnalysisPath>([&] { resolver->apply(project(integer(1),view)); }, "unresolved View rejects missing captured context/configuration workflow");
    check(relations->calls() == 0, "View is rejected before any inner relation binds in ambient context");
    check(resolver->apply(hidden_relation)->resolved() && relations->calls() == 1, "same consumer fixture actually binds ordinary unresolved relations");
    auto resolved_view = make<View>(descriptor(),false,make<OneRowRelation>());
    check(resolver->apply(resolved_view) == resolved_view && relations->calls() == 1, "resolved view does not require new namespace binding");
    return metadata_view;
}
}

TEST(ViewContract, MetadataContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { metadata_contracts(); });
}

TEST(ViewContract, ViewAndCanonicalContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { view_and_canonical_contracts(); });
}

TEST(ViewContract, CompleteViewDescriptionContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { complete_view_description_contracts(); });
}

TEST(ViewContract, ViewCanonicalTypeContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { view_canonical_type_contracts(); });
}

TEST(ViewContract, EffectiveViewConfigurationContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { effective_view_configuration_contracts(); });
}

TEST(ViewContract, LegacyViewProjectionContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { legacy_view_projection_contracts(); });
}

TEST(ViewContract, EliminationContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { elimination_contracts(); });
}

TEST(ViewContract, ConsumerContractsAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){return consumer_contracts();});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto view=access.borrow(root);check(view->metadata_output().empty() && view->desc()==descriptor() && !cast<const MetadataSource>(view->child())->exposed() && make<EliminateView>()->apply(view)==view->child(),"Root retains complete view metadata and scope barrier across frames");});
}


TEST(ViewContract, StoredTemporaryReferencesPreserveOrderedComponentsAndAbsentDefaults) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
    auto table = descriptor();
    EXPECT_TRUE(table.view_referred_temp_view_names().empty());
    EXPECT_TRUE(table.view_referred_temp_function_names().empty());
    EXPECT_TRUE(table.view_referred_temp_variable_names().empty());
    table.properties["view.referredTempViewNames"] = R"([["db","a.b"],[],["db","a.b"]])";
    table.properties["view.referredTempFunctionsNames"] = R"(["Mixed","","Mixed"] )";
    table.properties["view.referredTempVariablesNames"] = R"([["system","session","v"],["a.b"]])";
    const std::vector<std::vector<std::string>> views{{"db", "a.b"}, {}, {"db", "a.b"}};
    const std::vector<std::string> functions{"Mixed", "", "Mixed"};
    const std::vector<std::vector<std::string>> variables{{"system", "session", "v"}, {"a.b"}};
    EXPECT_EQ(table.view_referred_temp_view_names(), views);
    EXPECT_EQ(table.view_referred_temp_function_names(), functions);
    EXPECT_EQ(table.view_referred_temp_variable_names(), variables);
    });
}

TEST(ViewContract, CorruptStoredTemporaryReferencesKeepDistinctStructuredErrors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto verify = [](const char *key, const char *condition, auto read) {
            auto table = descriptor();
            for (const auto &invalid : {"", "null", "{}", "[1]"}) {
                table.properties[key] = invalid;
                try {
                    read(table);
                    FAIL() << key << " accepted " << invalid;
                } catch (const AnalysisException &error) {
                    EXPECT_EQ(error.condition, condition);
                    EXPECT_TRUE(error.sql_state.empty());
                    EXPECT_TRUE(error.parameters.empty());
                }
            }
        };
        verify("view.referredTempViewNames", "INTERNAL_ERROR_METADATA_CATALOG.TEMP_VIEW_REFERENCE",
               [](const CatalogTable &table) { return table.view_referred_temp_view_names(); });
        verify("view.referredTempFunctionsNames", "INTERNAL_ERROR_METADATA_CATALOG.TEMP_FUNCTION_REFERENCE",
               [](const CatalogTable &table) { return table.view_referred_temp_function_names(); });
        verify("view.referredTempVariablesNames", "INTERNAL_ERROR_METADATA_CATALOG.TEMP_VARIABLE_REFERENCE",
               [](const CatalogTable &table) { return table.view_referred_temp_variable_names(); });
    });
}


TEST(ViewContract, StoredSchemaModeDefaultsAndFeatureGateRemainExplicit) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        auto table = descriptor();
        EXPECT_EQ(table.view_schema_mode(true), ViewSchemaMode::Binding);
        for (const auto &entry : std::vector<std::pair<std::string, ViewSchemaMode>>{
                 {"BINDING", ViewSchemaMode::Binding}, {"COMPENSATION", ViewSchemaMode::Compensation},
                 {"TYPE EVOLUTION", ViewSchemaMode::TypeEvolution}, {"EVOLUTION", ViewSchemaMode::Evolution}}) {
            table.properties["view.schemaMode"] = entry.first;
            EXPECT_EQ(table.view_schema_mode(true), entry.second);
            EXPECT_EQ(table.view_schema_mode(false), ViewSchemaMode::Unsupported);
        }
        for (const auto &invalid : {"", "binding", " BINDING", "unknown"}) {
            table.properties["view.schemaMode"] = invalid;
            EXPECT_THROW(table.view_schema_mode(true), std::logic_error);
            EXPECT_EQ(table.view_schema_mode(false), ViewSchemaMode::Unsupported);
        }
    });
}

TEST(ViewContract, StoredNamespaceUsesDeclaredPartsBeforeLegacyFallbackAndRejectsCorruption) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        auto table = descriptor();
        EXPECT_TRUE(table.view_catalog_and_namespace().empty());
        table.properties["view.default.database"] = "legacy.db";
        const std::vector<std::string> legacy{"spark_catalog", "legacy.db"};
        EXPECT_EQ(table.view_catalog_and_namespace(), legacy);
        table.properties["view.catalogAndNamespace.numParts"] = "2";
        table.properties["view.catalogAndNamespace.part.0"] = "cat.name";
        table.properties["view.catalogAndNamespace.part.1"] = "";
        const std::vector<std::string> declared{"cat.name", ""};
        EXPECT_EQ(table.view_catalog_and_namespace(), declared);
        table.properties.erase("view.catalogAndNamespace.part.1");
        try {
            table.view_catalog_and_namespace();
            FAIL() << "missing declared namespace part fell back to legacy database";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "INTERNAL_ERROR_METADATA_CATALOG.TABLE_NAME_CONTEXT");
            EXPECT_EQ(error.parameters.at("numParts"), "2");
            EXPECT_EQ(error.parameters.at("index"), "1");
        }
        table.properties["view.catalogAndNamespace.numParts"] = "0";
        EXPECT_TRUE(table.view_catalog_and_namespace().empty());
        for (const auto &invalid : {"", "2suffix", "nonnumeric"}) {
            table.properties["view.catalogAndNamespace.numParts"] = invalid;
            EXPECT_THROW(table.view_catalog_and_namespace(), std::invalid_argument);
        }
        table.properties["view.catalogAndNamespace.numParts"] = "999999999999999999999999";
        EXPECT_THROW(table.view_catalog_and_namespace(), std::out_of_range);
    });
}


TEST(ViewContract, ColumnStatisticsExternalBoundsRoundTripAndRejectInvalidDomains) {
    const std::vector<std::pair<d::Value, std::string>> values{
        {d::Value::INTEGER(-7), "-7"}, {d::Value::BIGINT(42), "42"},
        {d::Value::BOOLEAN(true), "true"}, {d::Value::DOUBLE(1.25), "1.25"},
        {d::Value::TINYINT(-2), "-2"}, {d::Value::SMALLINT(300), "300"},
        {d::Value::FLOAT(1.25f), "1.25"}, {d::Value::DECIMAL(int32_t(123), 5, 2), "1.23"}};
    for (const auto &entry : values) {
        ColumnStat stat;
        stat.min = entry.first;
        stat.max = entry.first;
        stat.distinct_count = BigInt(3);
        stat.null_count = BigInt(1);
        stat.avg_len = 4;
        stat.max_len = 8;
        const auto external = stat.to_catalog_column_stat("x", entry.first.type());
        EXPECT_EQ(external.min, std::optional<std::string>(entry.second));
        EXPECT_EQ(external.max, std::optional<std::string>(entry.second));
        EXPECT_TRUE(external.to_plan_stat("x", entry.first.type()) == stat);
    }
    ColumnStat stat;
    stat.min = d::Value::INTEGER(1);
    EXPECT_THROW(stat.to_catalog_column_stat("x", d::LogicalType::BIGINT), std::invalid_argument);
    stat.min = d::Value(d::LogicalType::INTEGER);
    EXPECT_THROW(stat.to_catalog_column_stat("x", d::LogicalType::INTEGER), std::invalid_argument);
    stat.min = d::Value("string-bound");
    EXPECT_THROW(stat.to_catalog_column_stat("x", d::LogicalType::VARCHAR), std::logic_error);
    stat.min.reset();
    EXPECT_FALSE(stat.to_catalog_column_stat("x", d::LogicalType::VARCHAR).min);
    CatalogColumnStat strings;
    strings.min = "ignored";
    strings.max = "ignored too";
    const auto bound = strings.to_plan_stat("s", d::LogicalType::VARCHAR);
    ASSERT_TRUE(bound.min && bound.max);
    EXPECT_TRUE(bound.min->IsNull() && bound.max->IsNull());
    EXPECT_EQ(bound.min->type(), d::LogicalType::VARCHAR);
}

TEST(ViewContract, DisabledOrUnknownCatalogRowCountsDoNotConvertColumnBounds) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        CatalogColumnStat corrupt;
        corrupt.min = "not-an-integer";
        CatalogStatistics stats{BigInt(123), BigInt(7), {{"x", corrupt}}};
        const auto output = make<AttributeReference>("x", d::LogicalType::INTEGER, false);
        const auto disabled = stats.to_plan_stats({output}, false);
        EXPECT_EQ(disabled.size_in_bytes, BigInt(123));
        EXPECT_FALSE(disabled.row_count);
        EXPECT_EQ(disabled.attribute_stats.size(), 0U);
        stats.row_count.reset();
        const auto unknown = stats.to_plan_stats({output}, true);
        EXPECT_EQ(unknown.size_in_bytes, BigInt(123));
        EXPECT_FALSE(unknown.row_count);
        EXPECT_EQ(unknown.attribute_stats.size(), 0U);
    });
}

TEST(ViewContract, CatalogNormalizationAndPartitionLocationPreserveOwnedMetadata) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        auto table = descriptor();
        table.properties["CreateTime"] = "remove";
        table.properties["transient_lastDdlTime"] = "remove";
        table.properties["createtime"] = "case-sensitive survivor";
        const auto normalized = CatalogTable::normalize(table);
        EXPECT_EQ(normalized.create_time, 0);
        EXPECT_EQ(normalized.last_access_time, 0);
        EXPECT_FALSE(normalized.stats);
        EXPECT_TRUE(normalized.ignored_properties.empty());
        EXPECT_EQ(normalized.properties.count("CreateTime"), 0U);
        EXPECT_EQ(normalized.properties.count("transient_lastDdlTime"), 0U);
        EXPECT_EQ(normalized.properties.at("createtime"), "case-sensitive survivor");
        EXPECT_TRUE(normalized.storage == table.storage);
        EXPECT_TRUE(normalized.schema.fields == table.schema.fields);
        EXPECT_EQ(table.create_time, 123);
        EXPECT_TRUE(table.stats);
        EXPECT_EQ(table.properties.at("CreateTime"), "remove");
        CatalogTablePartition partition;
        partition.create_time = 0;
        EXPECT_THROW(partition.location(), std::logic_error);
        partition.storage.location_uri = "";
        EXPECT_EQ(partition.location(), "");
        partition.storage.location_uri = "relative/path";
        EXPECT_EQ(partition.location(), "relative/path");
    });
}


TEST(ViewContract, TemporalStatisticsRequireSupportedNativeVersionAndFormattingDomain) {
    for (const auto &entry : std::vector<std::pair<d::LogicalType, std::string>>{
             {d::LogicalType::DATE, "2020-01-02"},
             {d::LogicalType::TIMESTAMP, "2020-01-02 03:04:05"}}) {
        CatalogColumnStat catalog;
        catalog.min = entry.second;
        catalog.max = entry.second;
        const auto bound = catalog.to_plan_stat("t", entry.first);
        const auto restored = bound.to_catalog_column_stat("t", entry.first);
        EXPECT_EQ(restored.min, catalog.min);
        EXPECT_EQ(restored.max, catalog.max);
        catalog.version = 1;
        EXPECT_THROW(catalog.to_plan_stat("t", entry.first), std::logic_error);
        auto legacy = bound;
        legacy.version = 1;
        EXPECT_THROW(legacy.to_catalog_column_stat("t", entry.first), std::logic_error);
    }
    CatalogColumnStat unsupported;
    unsupported.min = "1";
    EXPECT_THROW(unsupported.to_plan_stat("x", d::LogicalType::LIST(d::LogicalType::INTEGER)), std::logic_error);
    unsupported.min.reset();
    EXPECT_FALSE(unsupported.to_plan_stat("x", d::LogicalType::LIST(d::LogicalType::INTEGER)).min);
}

TEST(ViewContract, PartitionSchemaValidatesSuffixAndPreservesZeroAndAllColumnShapes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        auto table = descriptor();
        table.partition_column_names.clear();
        EXPECT_TRUE(table.partition_schema().fields.empty());
        EXPECT_TRUE(table.data_schema().fields == table.schema.fields);
        table.partition_column_names = {"x", "p"};
        EXPECT_TRUE(table.partition_schema().fields == table.schema.fields);
        EXPECT_TRUE(table.data_schema().fields.empty());
        table.partition_column_names = {"p", "x"};
        EXPECT_THROW(table.partition_schema(), std::invalid_argument);
        table.partition_column_names = {"x", "p", "extra"};
        EXPECT_THROW(table.partition_schema(), std::invalid_argument);
        EXPECT_TRUE(table.data_schema().fields.empty());
        table.schema.fields.clear();
        table.partition_column_names.clear();
        EXPECT_TRUE(table.partition_schema().fields.empty());
        EXPECT_TRUE(table.data_schema().fields.empty());
    });
}

TEST(ViewContract, ResolutionRestoresCallerBeforeChecksAndAfterEveryFailureBoundary) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        const auto lease = NativeSQLConfLease::create();
        const auto caller_conf = lease.get();
        caller_conf->set_conf_string("spark.sql.caseSensitive", "true");
        caller_conf->set_conf_string("spark.sql.legacy.useCurrentConfigsForView", "false");
        caller_conf->set_conf_string("spark.sql.view.maxNestedViewDepth", "1");
        lemo::sql::internal::SQLConf::ExistingScope conf_scope(caller_conf);
        AnalysisContext::with_new_analysis_context([&] {
            const auto caller = AnalysisContext::get();
            auto metadata = descriptor();
            metadata.collation.reset();
            metadata.properties["view.sqlConfig.spark.sql.caseSensitive"] = "false";
            metadata.properties["view.catalogAndNamespace.numParts"] = "2";
            metadata.properties["view.catalogAndNamespace.part.0"] = "captured";
            metadata.properties["view.catalogAndNamespace.part.1"] = "namespace";
            const auto raw = make<UnresolvedRelation>(std::vector<std::string>{"source"});
            const Plan resolved = make<LocalRelation>(LogicalPlan::Attributes{
                make<AttributeReference>("x", d::LogicalType::INTEGER, false),
                make<AttributeReference>("p", d::LogicalType::VARCHAR, true)});
            Origin origin;
            origin.line = 73;
            const auto input = CurrentOrigin::with_origin(origin, [&] { return make<View>(metadata, false, raw); });
            const TreeNodeTag<int> tag{"view_resolution_retained_tag"};
            input->set_tag_value(tag, 9);
            const auto events = make<ViewResolutionEvents>();
            using Captures = std::tuple<AnalysisContext::Ptr, Plan, Plan,
                PlanningBorrow<const ViewResolutionEvents>, QualifiedNative<NativeSQLConfLease>>;
            const Captures captures{caller, raw, resolved, events, qualify_native(lease)};
            const auto resolve = ViewResolution::ResolveChild::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &captured, const Plan &body) -> Plan {
                    const auto current = AnalysisContext::get();
                    check(current != std::get<0>(captured) && current->values().nested_view_depth == 1 &&
                        current->values().catalog_and_namespace == std::vector<std::string>({"captured", "namespace"}),
                        "child resolver sees captured view namespace and depth");
                    check(current->values().relation_cache == std::get<0>(captured)->values().relation_cache,
                        "view resolution retains the actual query relation cache");
                    check(!lemo::sql::internal::SQLConf::get()->case_sensitive_analysis() && body == std::get<1>(captured),
                        "child resolver sees captured SQLConf and exact original body");
                    std::get<3>(captured)->record("resolve");
                    return std::get<2>(captured);
                });
            const auto inspect = ViewResolution::CheckChild::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &captured, const Plan &body) {
                    check(AnalysisContext::get() == std::get<0>(captured) &&
                        lemo::sql::internal::SQLConf::get() == std::get<4>(captured).get().get(),
                        "CheckChild runs after exact caller context and SQLConf restore");
                    check(body == std::get<2>(captured) && body->resolved(), "checker receives exact resolved child");
                    std::get<3>(captured)->record("check");
                });
            const auto result = ViewResolution::resolve(input, resolve, inspect);
            EXPECT_EQ(events->values(), (std::vector<std::string>{"resolve", "check"}));
            EXPECT_NE(result, input);
            EXPECT_EQ(result->child(), resolved);
            EXPECT_EQ(result->desc(), metadata);
            EXPECT_FALSE(result->is_temp_view());
            EXPECT_EQ(result->origin().line, origin.line);
            EXPECT_EQ(result->get_tag_value(tag), std::optional<int>{9});
            EXPECT_EQ(input->child(), raw);
            EXPECT_EQ(AnalysisContext::get(), caller);
            EXPECT_EQ(lemo::sql::internal::SQLConf::get(), caller_conf);
            events->clear();
            const auto failed_resolve = ViewResolution::ResolveChild::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &captured, const Plan &) -> Plan {
                    check(AnalysisContext::get() != std::get<0>(captured) &&
                        !lemo::sql::internal::SQLConf::get()->case_sensitive_analysis(), "failing child is inside view scope");
                    std::get<3>(captured)->record("resolve-failed");
                    throw std::domain_error("view resolver failed");
                });
            EXPECT_THROW(ViewResolution::resolve(input, failed_resolve, inspect), std::domain_error);
            EXPECT_EQ(events->values(), (std::vector<std::string>{"resolve-failed"}));
            EXPECT_EQ(AnalysisContext::get(), caller);
            EXPECT_EQ(lemo::sql::internal::SQLConf::get(), caller_conf);
            events->clear();
            const auto null_resolve = ViewResolution::ResolveChild::make(access, std::tuple<>{},
                [](PlanningOwnerAccess &, const std::tuple<> &, const Plan &) -> Plan { return {}; });
            try {
                (void)ViewResolution::resolve(input, null_resolve, inspect);
                FAIL() << "expected null resolved child refusal";
            } catch (const std::logic_error &error) {
                EXPECT_EQ(std::string(error.what()), "view Analyzer returned null plan");
            }
            EXPECT_TRUE(events->values().empty());
            EXPECT_EQ(AnalysisContext::get(), caller);
            EXPECT_EQ(lemo::sql::internal::SQLConf::get(), caller_conf);
            const auto failed_check = ViewResolution::CheckChild::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &captured, const Plan &) {
                    check(AnalysisContext::get() == std::get<0>(captured) &&
                        lemo::sql::internal::SQLConf::get() == std::get<4>(captured).get().get(),
                        "failing checker still runs in caller environment");
                    std::get<3>(captured)->record("check-failed");
                    throw std::domain_error("view check failed");
                });
            EXPECT_THROW(ViewResolution::resolve(input, resolve, failed_check), std::domain_error);
            EXPECT_EQ(events->values(), (std::vector<std::string>{"resolve", "check-failed"}));
            EXPECT_EQ(AnalysisContext::get(), caller);
            EXPECT_EQ(lemo::sql::internal::SQLConf::get(), caller_conf);
            events->clear();
            AnalysisContext::with_analysis_context(AnalysisContext::ViewMetadata{}, 1, [&] {
                const auto outer = AnalysisContext::get();
                try {
                    (void)ViewResolution::resolve(input, resolve, inspect);
                    FAIL() << "expected nested depth refusal before callbacks";
                } catch (const AnalysisException &error) {
                    EXPECT_EQ(error.condition, "VIEW_EXCEED_MAX_NESTED_DEPTH");
                    EXPECT_EQ(error.parameters.at("maxNestedDepth"), "1");
                    EXPECT_EQ(error.origin.line, origin.line);
                }
                EXPECT_TRUE(events->values().empty());
                EXPECT_EQ(AnalysisContext::get(), outer);
                EXPECT_EQ(lemo::sql::internal::SQLConf::get(), caller_conf);
            });
            EXPECT_EQ(AnalysisContext::get(), caller);
            EXPECT_EQ(ViewResolution::resolve(input, resolve, inspect)->child(), resolved);
            EXPECT_EQ(events->values(), (std::vector<std::string>{"resolve", "check"}));
            EXPECT_EQ(input->child(), raw);
        });
    });
}

TEST(ViewContract, SavedProjectionPreservesDuplicateNameOrdinalsModesAndRejectsCorruptDescriptors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto first_metadata = MetadataBuilder().put("label", std::string("first")).build();
        const auto second_metadata = MetadataBuilder().put("label", std::string("second")).build();
        const CatalogTable metadata(TableIdentifier("view", "db", "cat"), CatalogTableType::VIEW,
            CatalogStorageFormat{}, PlanSchema{{{"saved_first", d::LogicalType::INTEGER, false, first_metadata, {}},
                {"saved_second", d::LogicalType::INTEGER, true, second_metadata, {}}}},
            {}, {}, {}, "owner", 0, 0, "4.0.1",
            {{"view.query.out.numCols", "2"}, {"view.query.out.col.0", "A"}, {"view.query.out.col.1", "a"}},
            {}, "SELECT A,a FROM source", {}, {}, {}, false, true, {}, "SELECT A,a FROM source");
        const Plan body = make<LocalRelation>(LogicalPlan::Attributes{
            make<AttributeReference>("A", d::LogicalType::INTEGER, false),
            make<AttributeReference>("a", d::LogicalType::INTEGER, true)});
        for (const bool sensitive : {false, true}) {
            const auto lease = NativeSQLConfLease::create();
            lease.get()->set_conf_string("spark.sql.caseSensitive", sensitive ? "true" : "false");
            lemo::sql::internal::SQLConf::ExistingScope scope(lease.get());
            for (const auto mode : {ViewSchemaMode::Binding, ViewSchemaMode::Compensation, ViewSchemaMode::TypeEvolution}) {
                const auto projected = cast<const Project>(ViewResolution::project_saved_output(metadata, mode, body));
                ASSERT_TRUE(projected);
                EXPECT_EQ(projected->child(), body);
                ASSERT_EQ(projected->project_list().size(), 2U);
                for (size_t i = 0; i < 2; ++i) {
                    const auto named = cast<const Alias>(projected->project_list()[i]);
                    ASSERT_TRUE(named);
                    EXPECT_EQ(named->name(), metadata.schema.fields[i].name);
                    EXPECT_EQ(named->metadata(), metadata.schema.fields[i].metadata);
                    Expression::Ptr selected = named->child();
                    if (mode == ViewSchemaMode::Binding) {
                        const auto upcast = cast<const UpCast>(selected);
                        ASSERT_TRUE(upcast);
                        EXPECT_EQ(std::get<d::LogicalType>(upcast->target()), d::LogicalType::INTEGER);
                        selected = upcast->child();
                    } else if (mode == ViewSchemaMode::Compensation) {
                        const auto converted = cast<const Cast>(selected);
                        ASSERT_TRUE(converted);
                        EXPECT_EQ(converted->mode(), CastMode::Native);
                        EXPECT_EQ(converted->data_type(), d::LogicalType::INTEGER);
                        EXPECT_FALSE(converted->resolved());
                        selected = converted->child();
                    }
                    const auto reference = cast<const GetViewColumnByNameAndOrdinal>(selected);
                    ASSERT_TRUE(reference);
                    EXPECT_EQ(reference->view_name(), "`cat`.`db`.`view`");
                    EXPECT_EQ(reference->col_name(), i == 0 ? "A" : "a");
                    EXPECT_EQ(reference->ordinal(), sensitive ? 0 : static_cast<int32_t>(i));
                    EXPECT_EQ(reference->expected_num_candidates(), sensitive ? 1 : 2);
                }
                EXPECT_NE(projected->project_list()[0]->expr_id(), projected->project_list()[1]->expr_id());
            }
            EXPECT_EQ(ViewResolution::project_saved_output(metadata, ViewSchemaMode::Evolution, body), body);
        }
        auto legacy_named = metadata;
        legacy_named.properties.clear();
        legacy_named.view_text = "SELECT saved_first,saved_second FROM source";
        const Plan legacy_body = make<LocalRelation>(LogicalPlan::Attributes{
            make<AttributeReference>("saved_first", d::LogicalType::INTEGER, false),
            make<AttributeReference>("saved_second", d::LogicalType::INTEGER, true)});
        const auto legacy_project = cast<const Project>(ViewResolution::project_saved_output(
            legacy_named, ViewSchemaMode::TypeEvolution, legacy_body));
        ASSERT_TRUE(legacy_project);
        for (size_t i = 0; i < 2; ++i) {
            const auto named = cast<const Alias>(legacy_project->project_list()[i]);
            ASSERT_TRUE(named);
            const auto reference = cast<const GetViewColumnByNameAndOrdinal>(named->child());
            ASSERT_TRUE(reference);
            EXPECT_EQ(reference->col_name(), legacy_named.schema.fields[i].name);
            EXPECT_EQ(reference->ordinal(), 0);
            EXPECT_EQ(reference->expected_num_candidates(), 1);
        }
        auto wrong_count = metadata;
        wrong_count.properties["view.query.out.numCols"] = "1";
        try {
            (void)ViewResolution::project_saved_output(wrong_count, ViewSchemaMode::Binding, body);
            FAIL() << "expected saved column count refusal";
        } catch (const UnsupportedAnalysisPath &error) {
            EXPECT_EQ(error.feature(), "persistent view column counts do not match");
        }
        auto missing_name = metadata;
        missing_name.properties.erase("view.query.out.col.1");
        try {
            (void)ViewResolution::project_saved_output(missing_name, ViewSchemaMode::Binding, body);
            FAIL() << "expected missing saved column name refusal";
        } catch (const UnsupportedAnalysisPath &error) {
            EXPECT_EQ(error.feature(), "persistent view is missing a saved query column name");
        }
        EXPECT_THROW(ViewResolution::project_saved_output(metadata, ViewSchemaMode::Unsupported, body), std::invalid_argument);
        EXPECT_THROW(ViewResolution::project_saved_output(metadata, ViewSchemaMode::Binding, {}), std::logic_error);
        EXPECT_EQ(metadata.properties.at("view.query.out.numCols"), "2");
        EXPECT_EQ(metadata.properties.at("view.query.out.col.1"), "a");
    });
}

int main(int argc, char **argv) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
