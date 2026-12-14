#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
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
#include "lemo/catalyst/catalog/supports_read.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/connector/read/supports_report_statistics.hpp"
#include <iostream>
#include <type_traits>
namespace {
namespace c = lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action,const std::string &message={}) {
    try { action(); } catch (const Error &error) {
        if(message.empty() || std::string(error.what()).find(message)!=std::string::npos)return;
        throw;
    }
    throw std::runtime_error("required scan error was not preserved");
}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class Partition final : public c::InputPartition {
    struct GCArgs{std::tuple<> fields;};friend struct c::NodeFactory<Partition>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {{}};}
public:
    Partition(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:InputPartition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{InputPartition::Trace(v);fields_.Trace(v);}
private:c::PlanningFields<>fields_;
};
class Batch final : public c::Batch {
    using Stored=std::vector<cppgc::Member<const c::InputPartition>>;
    struct GCArgs{std::tuple<Stored,int>fields;};friend struct c::NodeFactory<Batch>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {{Stored{},0}};}
public:
    Batch(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Batch(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Batch::Trace(v);fields_.Trace(v);}
    int plans()const{return fields_.get<1>();}
    Partitions partitions()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void set_partitions(Partitions values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<Partitions>::store(access,values);}
    Partitions plan_input_partitions() const override { ++fields_.get<1>();return partitions(); }
private:mutable c::PlanningFields<Stored,int>fields_;
};
class Scan : public c::Scan {
    friend class BatchScan;
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>,bool>fields;};friend struct c::NodeFactory<Scan>;
    static GCArgs prepare(c::PlanningOwnerAccess &,c::PlanSchema schema){return {{c::qualify_native(std::move(schema)),false}};}
public:
    Scan(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Scan(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Scan::Trace(v);fields_.Trace(v);}
    c::PlanSchema read_schema() const override {
        if (fail_schema()) throw std::runtime_error("scan schema failure");return fields_.get<0>().get();
    }
    std::string description() const override { return "fixed test scan"; }
    bool &fail_schema()const{return fields_.get<1>();}
private:mutable c::PlanningFields<c::QualifiedNative<c::PlanSchema>,bool>fields_;
};
class BatchScan final : public Scan {
    struct GCArgs{Scan::GCArgs base;std::tuple<cppgc::Member<const c::Batch>,int>fields;};friend struct c::NodeFactory<BatchScan>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::PlanSchema schema,c::Batch::Ptr batch){return {Scan::prepare(access,std::move(schema)),{access.member(batch),0}};}
public:
    BatchScan(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Scan(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Scan::Trace(v);fields_.Trace(v);}
    c::Batch::Ptr to_batch() const override {++fields_.get<1>();auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
    int batch_calls()const{return fields_.get<1>();}
private:mutable c::PlanningFields<cppgc::Member<const c::Batch>,int>fields_;
};
class ReportingScan final : public c::Scan, public c::SupportsReportStatistics {
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>,std::optional<int64_t>,std::optional<int64_t>,unsigned,bool,bool,bool>fields;};
    friend struct c::NodeFactory<ReportingScan>;
    static GCArgs prepare(c::PlanningOwnerAccess &,c::PlanSchema schema){return {{c::qualify_native(std::move(schema)),{},{},0,false,false,false}};}
public:
    ReportingScan(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Scan(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Scan::Trace(v);fields_.Trace(v);}
    c::PlanSchema read_schema() const override { if (fail_schema()) throw std::runtime_error("scan schema failure"); return fields_.get<0>().get(); }
    c::ScanStatistics estimate_statistics() const override {
        ++reports();if (fail()) throw std::runtime_error("statistics provider failure");
        c::ScanStatistics result{size_in_bytes(),num_rows()};
        if (report_columns()) result.column_stats[{"same"}].distinct_count = 4;
        return result;
    }
    void set_reported(c::ScanStatistics values)const{size_in_bytes()=values.size_in_bytes;num_rows()=values.num_rows;}
    std::optional<int64_t>&size_in_bytes()const{return fields_.get<1>();}
    std::optional<int64_t>&num_rows()const{return fields_.get<2>();}
    unsigned &reports()const{return fields_.get<3>();}
    bool &fail()const{return fields_.get<4>();}
    bool &fail_schema()const{return fields_.get<5>();}
    bool &report_columns()const{return fields_.get<6>();}
private:mutable c::PlanningFields<c::QualifiedNative<c::PlanSchema>,std::optional<int64_t>,std::optional<int64_t>,unsigned,bool,bool,bool>fields_;
};
class Builder final : public c::ScanBuilder {
    struct GCArgs{std::tuple<cppgc::Member<const c::Scan>,int>fields;};friend struct c::NodeFactory<Builder>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::Scan::Ptr scan){return {{access.member(scan),0}};}
public:
    Builder(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:ScanBuilder(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ScanBuilder::Trace(v);fields_.Trace(v);}
    c::Scan::Ptr build()const override{++fields_.get<1>();auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
    int builds()const{return fields_.get<1>();}
private:mutable c::PlanningFields<cppgc::Member<const c::Scan>,int>fields_;
};
class Table final : public c::Table, public c::SupportsRead {
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>,cppgc::Member<const c::Scan>,int>fields;};
    friend struct c::NodeFactory<Table>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {{c::qualify_native(c::PlanSchema{}),{},0}};}
public:
    Table(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Table(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Table::Trace(v);c::SupportsRead::Trace(v);fields_.Trace(v);}
    std::string name() const override { return "pinned_table"; }
    c::PlanSchema schema() const override { return fields_.get<0>().get(); }
    void set_schema(c::PlanSchema schema)const{fields_.get<0>()=c::qualify_native(std::move(schema));}
    void set_scan(c::Scan::Ptr scan)const{auto access=c::CurrentAccess::get();fields_.get<1>()=access.member(scan);}
    std::vector<c::Column::Ptr> columns() const override {
        auto access=c::CurrentAccess::get();std::vector<c::Column::Ptr> result;const auto layout=schema();
        for (const auto &field : layout.fields) {
            const auto comment = field.metadata.contains("comment") ? std::optional<std::string>(field.metadata.get<std::string>("comment")) : std::nullopt;
            result.push_back(c::Column::create(access,field.name, c::AnnotatedType(field.data_type, field.type_annotations), field.nullable, comment, std::nullopt));
        }
        return result;
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_READ}; }
    c::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &options) const override {
        ++fields_.get<2>();check(options.get("path") == std::optional<std::string>("fixed://object"), "scan options preserve case-insensitive lookup");
        auto access=c::CurrentAccess::get();return make<Builder>(access.local(fields_.get<1>()));
    }
    int builders()const{return fields_.get<2>();}
private:mutable c::PlanningFields<c::QualifiedNative<c::PlanSchema>,cppgc::Member<const c::Scan>,int>fields_;
};
c::PlanningBorrow<const Table> table() {
    auto result = make<Table>();
    const auto metadata = c::MetadataBuilder().put("comment", std::string("logical field")).build();
    result->set_schema(c::PlanSchema{{{"same", duckdb::LogicalType::INTEGER, true, metadata, {}},
        {"same", duckdb::LogicalType::BOOLEAN, false, {}, {}}}});
    return result;
}
void metadata_and_identity() {
    auto access=c::CurrentAccess::get();
    static_assert(!std::is_base_of<c::MultiInstanceRelation, c::DataSourceV2ScanRelation>::value);
    auto source = table(); auto batch = make<Batch>();
    auto partition = make<Partition>(); batch->set_partitions({partition,partition});
    auto scan = make<BatchScan>(source->schema(), batch); source->set_scan(scan);
    const c::CaseInsensitiveStringMap options({{"PaTh", "fixed://object"}});
    auto first = source->new_scan_builder(options), second = source->new_scan_builder(options);
    check(first != second && source->builders() == 2, "each scan owns an independent builder");
    check(first->build() == scan && second->build() == scan, "builder publishes the concrete fixed scan");
    const auto relation = c::DataSourceV2Relation::create(access,source, {}, {}, options);
    const auto plan = make<c::DataSourceV2ScanRelation>(relation, scan, relation->output());
    check(plan->resolved() && plan->children().empty() && !plan->is_streaming(), "scan relation is a resolved batch leaf");
    check(plan->relation() == relation && plan->scan() == scan && plan->name() == relation->name(), "source and scan ownership retained");
    check(plan->output() == relation->output() && plan->output().at(0)->expr_id() != plan->output().at(1)->expr_id(),
        "duplicate displayed column names keep independent attribute identities");
    check(plan->schema().fields == source->schema().fields && plan->output().at(0)->metadata() == source->schema().fields.at(0).metadata,
        "scan/output type nullability annotations and metadata preserved");
    check(scan->batch_calls() == 0 && batch->plans() == 0, "logical construction never materializes batch or partitions");
    auto clone = cast<const c::DataSourceV2ScanRelation>(plan->clone());
    check(clone && clone->scan() == scan && clone->relation() == relation && clone->output() == plan->output() &&
        clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code(), "clone preserves scan identity and output ExprIds");
    auto renamed = cast<const c::DataSourceV2ScanRelation>(plan->map_expressions([](const c::Expression::Ptr &expression) {
        return cast<const c::Attribute>(expression)->with_name("renamed");
    }));
    check(renamed && renamed->output().at(0)->name() == "renamed" && renamed->output().at(0)->expr_id() == plan->output().at(0)->expr_id() &&
        renamed->scan() == scan, "output rename does not create a different scan or identity");
    c::StatisticsOptions statistics; statistics.default_size_in_bytes = 123456;
    const auto unknown = plan->compute_stats(statistics);
    check(unknown.size_in_bytes == c::BigInt(123456) && !unknown.row_count && unknown.attribute_stats.size() == 0 && !unknown.is_runtime,
        "original unknown scan statistics do not fabricate rows or runtime facts");
    auto empty_options = make<c::DataSourceV2ScanRelation>(relation, scan, relation->output(), c::LogicalPlan::Expressions{}, c::SortOrder::Ordering{});
    check(empty_options->key_grouped_partitioning() && empty_options->key_grouped_partitioning()->empty() &&
        empty_options->ordering() && empty_options->ordering()->empty(), "optional empty property lists remain legal");
    check(!empty_options->fast_equals(*plan), "None and explicit empty Product fields are distinct");
    check(partition->preferred_locations().empty(), "default partition locality does not constrain execution");
    check(scan->to_batch()->plan_input_partitions() == batch->partitions() && batch->partitions().size() == 2,
        "partition occurrence multiplicity remains provider-owned");
    rejects<c::UnsupportedScanPath>([&] { make<Scan>(source->schema())->to_batch(); });
}
void wide_source_descriptions() {
    auto access = c::CurrentAccess::get();
    c::PlanSchema schema;
    for (int i = 0; i < 27; ++i) schema.fields.push_back({"source_" + std::to_string(i), duckdb::LogicalType::INTEGER, true, {}, {}});
    const auto provider = make<Table>(); provider->set_schema(schema);
    const auto source = c::DataSourceV2Relation::create(access, provider);
    const auto scan = make<Scan>(schema); scan->fail_schema() = true;
    c::LogicalPlan::Attributes output;
    for (int i = 0; i < 27; ++i) output.push_back(make<c::AttributeReference>("scan_slot_" + std::to_string(i), duckdb::LogicalType::INTEGER));
    const auto node = make<c::DataSourceV2ScanRelation>(source, scan, output);
    bool output_json = false;
    for (const auto &field : node->json_fields()) if (field.first == "output") output_json = field.second.find("scan_slot_26") != std::string::npos;
    check(output_json && node->as_code().find("scan_slot_26") != std::string::npos && node->simple_string(1).find("RelationV2[") == 0 &&
        node->clone()->as_code() == node->as_code(), "scan-specific output beyond25 is complete, not just hidden relation output, without provider schema calls");
}
void reported_statistics() {
    auto access=c::CurrentAccess::get();
    auto source = table();
    auto scan = make<ReportingScan>(source->schema());
    auto relation = c::DataSourceV2Relation::create(access,source);
    auto plan = make<c::DataSourceV2ScanRelation>(relation, scan, relation->output());
    c::StatisticsOptions first; first.cbo_enabled = true; first.default_size_in_bytes = 111;
    scan->num_rows() = 10; scan->size_in_bytes() = 80;
    auto stats = plan->stats(first);
    check(stats.row_count == std::optional<c::BigInt>(10) && stats.size_in_bytes == c::BigInt(80) &&
        stats.attribute_stats.size() == 0 && !stats.is_runtime, "scan reporter must publish independent rows/bytes without invented column facts");
    auto clone = cast<const c::DataSourceV2ScanRelation>(plan->clone());
    check(clone && clone->scan() == scan && clone->output() == plan->output() &&
        clone->compute_stats(first).row_count == stats.row_count, "reported scan clone must retain scan and output identity");
    plan->invalidate_stats_cache();
    scan->set_reported({}); scan->reports() = 0;
    stats = plan->stats(first);
    check(!stats.row_count && stats.size_in_bytes == c::BigInt(111), "absent reporter facts must preserve unknown rows/default bytes");
    auto second = first; second.default_size_in_bytes = 222;
    check(plan->stats(second).size_in_bytes == c::BigInt(111) && scan->reports() == 1,
        "statistics cache must retain the first options until explicit invalidation");
    plan->invalidate_stats_cache();
    check(plan->stats(second).size_in_bytes == c::BigInt(222) && scan->reports() == 2,
        "invalidation must recompute reporter/default from the new options");
    scan->num_rows() = 0; scan->size_in_bytes() = 0;
    stats = plan->compute_stats(first);
    check(stats.row_count == std::optional<c::BigInt>(0) && stats.size_in_bytes == c::BigInt(0),
        "known zero must remain distinct from absent facts");
    scan->num_rows().reset(); scan->size_in_bytes() = 17;
    stats = plan->compute_stats(first);
    check(!stats.row_count && stats.size_in_bytes == c::BigInt(17), "known bytes cannot manufacture row count");
    scan->num_rows() = 7; scan->size_in_bytes().reset();
    stats = plan->compute_stats(first);
    check(stats.row_count == std::optional<c::BigInt>(7) && stats.size_in_bytes == c::BigInt(111),
        "known rows cannot manufacture a logical byte estimate");
    scan->fail() = true;
    rejects<std::runtime_error>([&] { plan->compute_stats(first); },"statistics provider failure");
}
void statistics_without_schema() {
    auto access = c::CurrentAccess::get();
    const auto source = table();
    const auto scan = make<ReportingScan>(source->schema()); scan->fail_schema() = true;
    scan->set_reported({80, 10});
    const auto relation = c::DataSourceV2Relation::create(access, source);
    const auto empty = make<c::DataSourceV2ScanRelation>(relation, scan, c::LogicalPlan::Attributes{});
    c::StatisticsOptions options; options.default_size_in_bytes = 111;
    const auto stats = empty->compute_stats(options);
    check(stats.size_in_bytes == c::BigInt(80) && stats.row_count == c::BigInt(10) && stats.attribute_stats.size() == 0,
        "source size/rows statistics do not require scan schema or aligned output shape");
    scan->report_columns() = true;
    const auto renamed = make<c::DataSourceV2ScanRelation>(relation, scan,
        c::LogicalPlan::Attributes{make<c::AttributeReference>("renamed", duckdb::LogicalType::VARCHAR)});
    check(renamed->compute_stats(options).attribute_stats.size() == 0, "unmatched reported names do not get retargeted through underlying scan schema");
    const auto named = make<c::DataSourceV2ScanRelation>(relation, scan,
        c::LogicalPlan::Attributes{make<c::AttributeReference>("same", duckdb::LogicalType::VARCHAR)});
    const auto matched = named->compute_stats(options);
    const auto facts = matched.attribute_stats.get(*named->output().at(0));
    check(facts && facts->distinct_count == c::BigInt(4) && scan->reports() == 3,
        "source reported column facts attach by current output name/ExprId without consulting scan read schema");
    rejects<std::runtime_error>([&] { c::validate_scan_output(*scan, named->output()); },"scan schema failure");
}
void invalid_schemas_and_properties() {
    auto access=c::CurrentAccess::get();
    auto source = table(); auto scan = make<Scan>(source->schema());
    auto relation = c::DataSourceV2Relation::create(access,source);
    auto output = relation->output();
    check(output.size()==2,"schema rejection fixture requires both source columns");
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(c::PlanningBorrow<const c::DataSourceV2Relation>{},scan,output); });
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation,c::Scan::Ptr{},output); });
    auto short_output = output; short_output.pop_back();
    const auto short_plan = make<c::DataSourceV2ScanRelation>(relation, scan, short_output);
    rejects<std::invalid_argument>([&] { c::validate_scan_output(*scan, short_plan->output()); });
    auto null_output = output; null_output.at(0) = {};
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, null_output); });
    auto wrong_type = output; wrong_type.at(0) = make<c::AttributeReference>("same", duckdb::LogicalType::BIGINT);
    const auto wrong_plan = make<c::DataSourceV2ScanRelation>(relation, scan, wrong_type);
    rejects<std::invalid_argument>([&] { c::validate_scan_output(*scan, wrong_plan->output()); });
    auto unsafe_null = output; unsafe_null.at(0) = unsafe_null.at(0)->with_nullability(false);
    const auto unsafe_plan = make<c::DataSourceV2ScanRelation>(relation, scan, unsafe_null);
    rejects<std::invalid_argument>([&] { c::validate_scan_output(*scan, unsafe_plan->output()); });
    auto conservative_null = output; conservative_null.at(1) = conservative_null.at(1)->with_nullability(true);
    check(make<c::DataSourceV2ScanRelation>(relation, scan, conservative_null)->output().at(1)->nullable(),
        "logical output may conservatively widen scan nullability");
    const auto key = make<c::Literal>(duckdb::Value::INTEGER(5));
    const auto order = make<c::SortOrder>(output.at(0), c::SortDirection::ascending());
    const auto properties = make<c::DataSourceV2ScanRelation>(relation, scan, output, c::LogicalPlan::Expressions{key}, c::SortOrder::Ordering{order});
    check(properties->key_grouped_partitioning().value().at(0) == key && properties->ordering().value().at(0) == order && properties->expressions().size() == output.size() + 2 &&
        properties->expressions().at(output.size()) == key && properties->expressions().at(output.size() + 1) == order, "source output/key/order expression fields preserve nonempty reported metadata");
    const auto changed_key = make<c::Literal>(duckdb::Value::INTEGER(6));
    const auto rewritten = cast<const c::DataSourceV2ScanRelation>(properties->map_expressions([&](const c::Expression::Ptr &expression) { return expression == key ? c::Expression::Ptr(changed_key) : expression; }));
    check(rewritten && rewritten->key_grouped_partitioning().value().at(0) == changed_key && rewritten->ordering().value().at(0) == order && !rewritten->fast_equals(*properties), "key expression rewriting and Product equality include reported expressions");
    const auto clone = cast<const c::DataSourceV2ScanRelation>(properties->clone());
    check(clone && clone->fast_equals(*properties) && clone->hash_code() == properties->hash_code() && clone->scan() == scan && clone->relation() == relation &&
        properties->as_code().find("Some([") != std::string::npos && properties->to_json().find("keyGroupedPartitioning") != std::string::npos,
        "five-field clone/diagnostics retain actual property values and source provider identities");
    auto plan = make<c::DataSourceV2ScanRelation>(relation, scan, output);
    rejects<std::invalid_argument>([&] { plan->map_expressions([](const c::Expression::Ptr &) -> c::Expression::Ptr {
        return make<c::Literal>(duckdb::Value::INTEGER(1));
    }); });
    scan->fail_schema() = true;
    const auto description = make<c::DataSourceV2ScanRelation>(relation, scan, output);
    check(description->scan() == scan && bool(description->clone()), "source construction and clone do not call provider readSchema");
    rejects<std::runtime_error>([&] { c::validate_scan_output(*scan, description->output()); },"scan schema failure");
}
} // namespace

TEST(CatalystDataSourceV2ScanRelation, MetadataAndIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        metadata_and_identity();
    });
}

TEST(CatalystDataSourceV2ScanRelation, ReportedStatistics) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        reported_statistics();
    });
}

TEST(CatalystDataSourceV2ScanRelation, InvalidSchemasAndProperties) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        invalid_schemas_and_properties();
    });
}

TEST(CatalystDataSourceV2ScanRelation, WideSourceDescriptions) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        wide_source_descriptions();
    });
}

TEST(CatalystDataSourceV2ScanRelation, StatisticsWithoutSchema) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        statistics_without_schema();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
