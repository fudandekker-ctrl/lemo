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
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
RelationResolution::NameComparator comparator(){auto access=CurrentAccess::get();return RelationResolution::NameComparator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string&a,const std::string&b){return a==b;});}
const LogicalPlan::Resolver exact = [](const std::string &a, const std::string &b) { return a == b; };
auto integer(int n) { return make<Literal>(d::Value::INTEGER(n)); }
auto alias(Expression::Ptr expression, std::string name = "v") { return make<Alias>(std::move(expression),std::move(name)); }
auto project(Expression::Ptr expression, Plan child = make<OneRowRelation>()) {
    return make<Project>(Project::ProjectList{alias(std::move(expression))},std::move(child));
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
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({x,y}));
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
    std::string node_name()const override{return "ViewMetadataSource";}std::string arg_string(size_t)const override{return {};}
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
int main() {
    try {cspark::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){metadata_contracts();view_and_canonical_contracts();elimination_contracts();return consumer_contracts();});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto view=access.borrow(root);check(view->metadata_output().empty() && view->desc()==descriptor() && !cast<const MetadataSource>(view->child())->exposed() && make<EliminateView>()->apply(view)==view->child(),"Root retains complete view metadata and scope barrier across frames");});}
    catch(const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
