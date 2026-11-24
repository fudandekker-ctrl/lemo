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
#include "cspark/catalyst/catalog/supports_read.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/connector/read/supports_report_statistics.hpp"
#include <iostream>
#include <type_traits>
namespace {
namespace c = cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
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
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>,std::optional<int64_t>,std::optional<int64_t>,unsigned,bool>fields;};
    friend struct c::NodeFactory<ReportingScan>;
    static GCArgs prepare(c::PlanningOwnerAccess &,c::PlanSchema schema){return {{c::qualify_native(std::move(schema)),{},{},0,false}};}
public:
    ReportingScan(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Scan(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Scan::Trace(v);fields_.Trace(v);}
    c::PlanSchema read_schema() const override { return fields_.get<0>().get(); }
    c::ScanStatistics estimate_statistics() const override {
        ++reports();if (fail()) throw std::runtime_error("statistics provider failure");return {size_in_bytes(),num_rows()};
    }
    void set_reported(c::ScanStatistics values)const{size_in_bytes()=values.size_in_bytes;num_rows()=values.num_rows;}
    std::optional<int64_t>&size_in_bytes()const{return fields_.get<1>();}
    std::optional<int64_t>&num_rows()const{return fields_.get<2>();}
    unsigned &reports()const{return fields_.get<3>();}
    bool &fail()const{return fields_.get<4>();}
private:mutable c::PlanningFields<c::QualifiedNative<c::PlanSchema>,std::optional<int64_t>,std::optional<int64_t>,unsigned,bool>fields_;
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
    check(plan->output() == relation->output() && plan->output()[0]->expr_id() != plan->output()[1]->expr_id(),
        "duplicate displayed column names keep independent attribute identities");
    check(plan->schema().fields == source->schema().fields && plan->output()[0]->metadata() == source->schema().fields[0].metadata,
        "scan/output type nullability annotations and metadata preserved");
    check(scan->batch_calls() == 0 && batch->plans() == 0, "logical construction never materializes batch or partitions");
    auto clone = cast<const c::DataSourceV2ScanRelation>(plan->clone());
    check(clone && clone->scan() == scan && clone->relation() == relation && clone->output() == plan->output() &&
        clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code(), "clone preserves scan identity and output ExprIds");
    auto renamed = cast<const c::DataSourceV2ScanRelation>(plan->map_expressions([](const c::Expression::Ptr &expression) {
        return cast<const c::Attribute>(expression)->with_name("renamed");
    }));
    check(renamed && renamed->output()[0]->name() == "renamed" && renamed->output()[0]->expr_id() == plan->output()[0]->expr_id() &&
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
    rejects<std::runtime_error>([&] { plan->compute_stats(first); });
}
void invalid_schemas_and_properties() {
    auto access=c::CurrentAccess::get();
    auto source = table(); auto scan = make<Scan>(source->schema());
    auto relation = c::DataSourceV2Relation::create(access,source);
    auto output = relation->output();
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(c::PlanningBorrow<const c::DataSourceV2Relation>{},scan,output); });
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation,c::Scan::Ptr{},output); });
    auto short_output = output; short_output.pop_back();
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, short_output); });
    auto null_output = output; null_output[0] = {};
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, null_output); });
    auto wrong_type = output; wrong_type[0] = make<c::AttributeReference>("same", duckdb::LogicalType::BIGINT);
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, wrong_type); });
    auto unsafe_null = output; unsafe_null[0] = unsafe_null[0]->with_nullability(false);
    rejects<std::invalid_argument>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, unsafe_null); });
    auto conservative_null = output; conservative_null[1] = conservative_null[1]->with_nullability(true);
    check(make<c::DataSourceV2ScanRelation>(relation, scan, conservative_null)->output()[1]->nullable(),
        "logical output may conservatively widen scan nullability");
    rejects<c::UnsupportedScanPath>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, output,
        c::LogicalPlan::Expressions{output[0]}); });
    rejects<c::UnsupportedScanPath>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, output,
        std::nullopt, c::SortOrder::Ordering{make<c::SortOrder>(output[0], c::SortDirection::ascending())}); });
    auto plan = make<c::DataSourceV2ScanRelation>(relation, scan, output);
    rejects<std::invalid_argument>([&] { plan->map_expressions([](const c::Expression::Ptr &) -> c::Expression::Ptr {
        return make<c::Literal>(duckdb::Value::INTEGER(1));
    }); });
    scan->fail_schema() = true;
    rejects<std::runtime_error>([&] { make<c::DataSourceV2ScanRelation>(relation, scan, output); });
}
} // namespace
int main() {
    try { cspark::execution::PlanningHeapHost host;host.invoke([](c::PlanningOwnerAccess &){metadata_and_identity(); reported_statistics(); invalid_schemas_and_properties();}); std::cout << "DataSourceV2 batch scan contracts passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
