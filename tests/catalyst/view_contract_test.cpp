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
#include "cspark/catalyst/analysis/eliminate_view.hpp"
#include "cspark/catalyst/analysis/add_metadata_columns.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/resolve_hints.hpp"
#include "cspark/catalyst/analysis/resolve_relations.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/view.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Exception, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Exception &) { rejected = true; }
    check(rejected, message);
}
const LogicalPlan::Resolver exact = [](const std::string &a, const std::string &b) { return a == b; };
auto integer(int n) { return std::make_shared<Literal>(d::Value::INTEGER(n)); }
auto alias(Expression::Ptr expression, std::string name = "v") { return std::make_shared<Alias>(std::move(expression),std::move(name)); }
auto project(Expression::Ptr expression, Plan child = std::make_shared<OneRowRelation>()) {
    return std::make_shared<Project>(Project::ProjectList{alias(std::move(expression))},std::move(child));
}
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
    rejects<std::logic_error>([&] { col.to_plan_stat("x",d::LogicalType::INTEGER); }, "native catalog text binding explicitly unsupported");
    rejects<std::logic_error>([&] { col.to_map("x"); }, "catalog column stats encoding explicitly unsupported");
    rejects<std::logic_error>([&] { table.stats->to_plan_stats({},true); }, "catalog attribute stats binding explicitly unsupported");
}
void view_and_canonical_contracts() {
    auto x = std::make_shared<AttributeReference>("x",d::LogicalType::INTEGER,false);
    auto y = std::make_shared<AttributeReference>("y",d::LogicalType::INTEGER,false);
    auto relation = std::make_shared<LocalRelation>(LogicalPlan::Attributes{x,y});
    auto desc = descriptor(); auto view = std::make_shared<View>(desc,false,relation);
    desc.properties["unrelated"] = "changed"; desc.storage.properties["storage"] = "changed";
    check(view->desc().properties.at("unrelated") == "kept" && view->desc().storage.properties.at("storage") == "setting", "view owns complete immutable metadata snapshot");
    check(view->output() == relation->output() && view->metadata_output().empty() && view->expressions().empty() && !view->max_rows(), "view output and source metadata/cardinality contracts");
    auto row = std::make_shared<OneRowRelation>();
    auto rewritten = std::dynamic_pointer_cast<const View>(view->with_new_children({row}));
    check(rewritten && rewritten->desc() == view->desc() && !rewritten->is_temp_view() && rewritten->child() == row && view->child() == relation,
        "immutable child copy retains complete view identity");
    auto unresolved = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"unresolved"});
    auto marked = descriptor(); marked.properties[CatalogTable::view_storing_analyzed_plan] = "false";
    rejects<std::invalid_argument>([&] { std::make_shared<View>(marked,true,unresolved); }, "analyzed temp plan requires resolved child based on property presence, not value");
    check(!std::make_shared<View>(marked,false,unresolved)->is_temp_view_storing_analyzed_plan(), "permanent view does not inherit temporary analyzed-plan mode");
    check(std::make_shared<View>(marked,true,relation)->is_temp_view_storing_analyzed_plan(), "resolved temporary view accepts present marker");
    d::DuckDB db(nullptr); d::Connection connection(db);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({x,y}));
    auto cast_x = compiler.bind_cast(std::make_shared<Cast>(x,d::LogicalType::INTEGER));
    auto cast_y = compiler.bind_cast(std::make_shared<Cast>(y,d::LogicalType::INTEGER));
    auto identity = std::make_shared<Project>(Project::ProjectList{alias(cast_x,"x"),alias(cast_y,"y")},relation);
    check(identity->resolved(), "native-bound cast identity projection is resolved");
    check(std::make_shared<View>(descriptor(),false,identity)->canonicalized()->fast_equals(*relation->canonicalized()), "source canonicalizer removes only no-op cast/alias projection");
    auto retained = [&](const std::shared_ptr<Project> &p) {
        auto canonical = std::make_shared<View>(descriptor(),false,p)->canonicalized();
        check(canonical->fast_equals(*p->canonicalized()), "view delegates non-removable projection to its own canonical form");
    };
    retained(std::make_shared<Project>(Project::ProjectList{alias(cast_x,"renamed"),alias(cast_y,"y")},relation));
    retained(std::make_shared<Project>(Project::ProjectList{alias(cast_y,"y"),alias(cast_x,"x")},relation));
    auto widen = compiler.bind_cast(std::make_shared<Cast>(x,d::LogicalType::BIGINT));
    retained(std::make_shared<Project>(Project::ProjectList{alias(widen,"x"),alias(cast_y,"y")},relation));
    retained(std::make_shared<Project>(Project::ProjectList{x,y},relation));
    auto unbound = std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<Cast>(x,d::LogicalType::INTEGER),"x"),alias(cast_y,"y")},relation);
    check(!unbound->resolved(), "native binding is required before cast canonical removal"); retained(unbound);
    check(view->canonicalized()->fast_equals(*relation->canonicalized()), "ordinary view container canonicalizes directly to body");
}
void elimination_contracts() {
    auto row = std::make_shared<OneRowRelation>();
    auto inner = std::make_shared<View>(descriptor(),false,row);
    auto nested = std::make_shared<View>(descriptor(),false,inner);
    EliminateView rule;
    check(rule.rule_name() == "org.apache.spark.sql.catalyst.analysis.EliminateView" && rule.apply(nested) == row && rule.apply(row) == row,
        "source ordinary transformUp removes adjacent view wrappers in one pass");
    auto selected = project(integer(9),nested); selected->set_analyzed();
    auto cleaned = std::dynamic_pointer_cast<const Project>(rule.apply(selected));
    check(cleaned && cleaned->child() == row && selected->child() == nested && rule.apply(cleaned) == cleaned, "post-analysis cleanup is immutable and idempotent");
    auto held = std::make_shared<ScalarSubquery>(project(integer(1),nested));
    auto host = project(held);
    check(rule.apply(host) == host && held->plan()->children()[0] == nested, "ordinary elimination does not prematurely recurse held subquery plan");
    rejects<std::invalid_argument>([&] { rule.apply({}); }, "null view cleanup input rejected");
}
class HintHandler final : public HintErrorHandler {
public:
    int missing = 0;
    void hint_not_recognized(const std::string &,const Expression::Children &) override { throw std::runtime_error("unexpected unknown hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &names) override { check(names == std::set<std::vector<std::string>>{{"inside"}},"hidden relation remains unmatched"); ++missing; }
    void join_not_found_for_join_hint(const HintInfo &) override { throw std::runtime_error("unexpected join callback"); }
    void join_hint_not_supported(const HintInfo &,const std::string &) override { throw std::runtime_error("unexpected strategy callback"); }
    void hint_overridden(const HintInfo &) override { throw std::runtime_error("unexpected override callback"); }
};
class MetadataSource final : public ExposesMetadataColumns<LeafNode> {
public:
    MetadataSource(Attributes data,Attributes metadata,bool exposed=false) : data_(std::move(data)),metadata_(std::move(metadata)),exposed_(exposed) {}
    Attributes output() const override { auto a=data_; if(exposed_)a.insert(a.end(),metadata_.begin(),metadata_.end()); return a; }
    Attributes metadata_output() const override { return metadata_; }
    Ptr with_metadata_columns() const override { return std::make_shared<MetadataSource>(data_,metadata_,true); }
    bool exposed() const { return exposed_; }
    std::string node_name() const override { return "ViewMetadataSource"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(),"metadata leaf expressions"); return std::make_shared<MetadataSource>(data_,metadata_,exposed_); }
    Ptr copy_with_children(Children children) const override { check(children.empty(),"metadata leaf children"); return std::make_shared<MetadataSource>(data_,metadata_,exposed_); }
    bool same_parameters(const LogicalPlan &p) const override { const auto &o=static_cast<const MetadataSource &>(p); return exposed_==o.exposed_ && data_==o.data_ && metadata_==o.metadata_; }
    size_t parameter_hash() const override { return size_t(exposed_) + data_.size() + metadata_.size(); }
private:
    const Attributes data_,metadata_; const bool exposed_;
};
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f) override { f(s); }
    std::optional<std::shared_ptr<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(const std::vector<std::string> &) const override { return {}; }
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string,CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class CountingResolution final : public RelationResolution {
public:
    explicit CountingResolution(std::shared_ptr<CatalogManager> manager) : RelationResolution(std::move(manager),exact) {}
    std::optional<Plan> resolve_relation(const std::shared_ptr<const UnresolvedRelation> &,std::optional<TimeTravelSpec>) override {
        ++calls; return std::make_shared<OneRowRelation>();
    }
    int calls = 0;
};
void consumer_contracts() {
    auto hidden_relation = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"inside"});
    auto view = std::make_shared<View>(descriptor(),false,hidden_relation);
    HintHandler handler;
    auto hint = std::make_shared<UnresolvedHint>("BROADCAST",Expression::Children{std::make_shared<Literal>(d::Value("inside"))},view);
    check(ResolveHints::ResolveJoinStrategyHints(handler).apply(hint) == view && handler.missing == 1 && view->child() == hidden_relation,
        "source typed View scope prevents outer hint from targeting internal relation");
    auto visible = std::make_shared<AttributeReference>("visible",d::LogicalType::INTEGER);
    auto hidden = MetadataAttribute::create("hidden",d::LogicalType::BIGINT);
    auto source = std::make_shared<MetadataSource>(LogicalPlan::Attributes{visible},LogicalPlan::Attributes{hidden});
    auto metadata_view = std::make_shared<View>(descriptor(),false,source);
    check(source->metadata_output().size() == 1 && metadata_view->metadata_output().empty() && !metadata_view->resolve({"hidden"},exact), "hidden scan metadata is unavailable through view output resolution");
    // Source restores old, unannotated attributes only from immediate child metadataOutput.
    auto stale = std::make_shared<AttributeReference>(hidden->name(),hidden->data_type(),hidden->nullable(),Metadata{},hidden->expr_id());
    auto stale_host = project(stale,metadata_view);
    check(AddMetadataColumns().apply(stale_host) == stale_host && !source->exposed(), "metadata restoration cannot infer hidden view attributes from deeper scan");
    auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(),std::make_shared<Session>());
    auto relations = std::make_shared<CountingResolution>(manager);
    ResolveRelations resolver(relations);
    rejects<UnsupportedAnalysisPath>([&] { resolver.apply(project(integer(1),view)); }, "unresolved View rejects missing captured context/configuration workflow");
    check(relations->calls == 0, "View is rejected before any inner relation binds in ambient context");
    check(resolver.apply(hidden_relation)->resolved() && relations->calls == 1, "same consumer fixture actually binds ordinary unresolved relations");
    auto resolved_view = std::make_shared<View>(descriptor(),false,std::make_shared<OneRowRelation>());
    check(resolver.apply(resolved_view) == resolved_view && relations->calls == 1, "resolved view does not require new namespace binding");
}
}
int main() {
    try { metadata_contracts(); view_and_canonical_contracts(); elimination_contracts(); consumer_contracts(); }
    catch(const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
