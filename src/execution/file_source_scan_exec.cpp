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
// C++ adaptation of Spark 4.0.1 DataSourceScanExec.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/file_source_scan_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include <algorithm>
namespace lemo::execution {
namespace c = catalyst;
FileSourceScanExec::GCArgs FileSourceScanExec::prepare(PlanningOwnerAccess &access, FileSourceScanRelation::Ptr relation,
        Attributes output, c::PlanSchema schema, Expressions partition, std::optional<std::vector<int32_t>> buckets,
        std::optional<int32_t> coalesced, Expressions data, std::optional<c::TableIdentifier> table, bool disabled) {
    if (!relation || !relation->sql_conf()) throw std::invalid_argument("FileSourceScan requires its actual relation and Session");
    for (auto attribute : output) if (!attribute) throw std::invalid_argument("null FileSourceScan output");
    for (auto expression : partition) if (!expression) throw std::invalid_argument("null FileSourceScan partition filter");
    for (auto expression : data) if (!expression) throw std::invalid_argument("null FileSourceScan data filter");
    if (auto spec = relation->bucket_spec()) {
        if (spec->num_buckets <= 0) throw std::invalid_argument("FileSourceScan requires positive bucket count");
        if (coalesced && *coalesced <= 0)
            throw std::invalid_argument("FileSourceScan coalesced count must be positive");
    } else if (coalesced) throw std::invalid_argument("coalesced buckets require an actual bucket spec");
    if (buckets) {
        if (std::any_of(buckets->begin(), buckets->end(), [](int32_t id) { return id < 0; }))
            throw std::invalid_argument("negative bucket BitSet index");
        std::sort(buckets->begin(), buckets->end()); buckets->erase(std::unique(buckets->begin(), buckets->end()), buckets->end());
    }
    std::optional<c::QualifiedNative<c::TableIdentifier>> identifier;
    if (table) identifier = c::qualify_native(*table);
    return {LeafExecNode::prepare_base(access), {access.member(relation), c::FieldCodec<Attributes>::store(access, output),
        c::qualify_native(std::move(schema)), c::FieldCodec<Expressions>::store(access, partition),
        c::FieldCodec<std::optional<std::vector<int32_t>>>::store(access, buckets), coalesced,
        c::FieldCodec<Expressions>::store(access, data),
        c::FieldCodec<decltype(identifier)>::store(access, identifier), disabled}};
}
SparkPlan::Attributes FileSourceScanExec::output() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Attrs>::read(access, fields_.get<1>());
}
SparkPlan::Expressions FileSourceScanExec::partition_filters() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Exprs>::read(access, fields_.get<3>());
}
std::optional<std::vector<int32_t>> FileSourceScanExec::optional_bucket_set() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Buckets>::read(access, fields_.get<4>());
}
SparkPlan::Expressions FileSourceScanExec::data_filters() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Exprs>::read(access, fields_.get<6>());
}
std::optional<c::TableIdentifier> FileSourceScanExec::table_identifier() const {
    auto access = c::CurrentAccess::get(); auto value = c::FieldRead<Identifier>::read(access, fields_.get<7>());
    return value ? std::optional<c::TableIdentifier>(value->get()) : std::nullopt;
}
bool FileSourceScanExec::bucketed_scan() const {
    if (bucketed_) return *bucketed_;
    bool value = false;
    if (relation()->sql_conf()->bucketing_enabled() && relation()->bucket_spec() && !disable_bucketed_scan()) {
        const auto spec = *relation()->bucket_spec(); const auto attrs = output();
        value = std::all_of(spec.bucket_column_names.begin(), spec.bucket_column_names.end(), [&](const std::string &name) {
            return std::any_of(attrs.begin(), attrs.end(), [&](const auto &a) { return a->name() == name; });
        });
    }
    bucketed_ = value; return value;
}
void FileSourceScanExec::initialize_properties() const {
    if (partitioning_) return;
    auto access = c::CurrentAccess::get();
    c::PartitioningPtr partitioning;
    c::SortOrder::Ordering ordering;
    if (bucketed_scan()) {
        const auto spec = *relation()->bucket_spec(); const auto attrs = output();
        const auto attribute = [&](const std::string &name) -> c::AttributePtr {
            for (auto a : attrs) if (a->name() == name) return a;
            return {};
        };
        Expressions keys; for (const auto &name : spec.bucket_column_names) keys.push_back(attribute(name));
        partitioning = c::NodeFactory<c::HashPartitioning>::make(access, keys, optional_num_coalesced_buckets().value_or(spec.num_buckets));
        Attributes prefix;
        for (const auto &name : spec.sort_column_names) { auto a = attribute(name); if (!a) break; prefix.push_back(a); }
        if (sql::internal::SQLConf::get()->legacy_bucketed_table_scan_output_ordering() && !prefix.empty()) {
            const bool single = relation()->buckets_contain_single_file();
            if (single && !optional_num_coalesced_buckets()) for (auto a : prefix)
                ordering.push_back(c::NodeFactory<c::SortOrder>::make(access, a, c::SortDirection::ascending()));
        }
    } else partitioning = c::NodeFactory<c::UnknownPartitioning>::make(access, 0);
    std::vector<cppgc::Member<const c::SortOrder>> stored;
    for (auto order : ordering) stored.push_back(access.member(order));
    ordering_ = std::move(stored); partitioning_ = access.member(partitioning);
}
c::PartitioningPtr FileSourceScanExec::output_partitioning() const { initialize_properties(); return c::CurrentAccess::get().local(partitioning_); }
c::SortOrder::Ordering FileSourceScanExec::output_ordering() const {
    initialize_properties(); auto access = c::CurrentAccess::get(); c::SortOrder::Ordering result;
    for (auto order : ordering_) result.push_back(access.local(order)); return result;
}
SparkPlan::Ptr FileSourceScanExec::with_bucket_options(std::optional<int32_t> count, bool disable) const {
    auto access = c::CurrentAccess::get();
    auto result = c::NodeFactory<FileSourceScanExec>::make(access, relation(), output(), required_schema(), partition_filters(),
        optional_bucket_set(), count, data_filters(), table_identifier(), disable);
    result->copy_tags_from(*this); return result;
}
SparkPlan::Expressions FileSourceScanExec::expression_arguments() const {
    const auto attrs = output(); Expressions result(attrs.begin(), attrs.end());
    auto partition = partition_filters(), data = data_filters();
    result.insert(result.end(), partition.begin(), partition.end()); result.insert(result.end(), data.begin(), data.end()); return result;
}
SparkPlan::Ptr FileSourceScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("FileSourceScan remains a physical leaf");
    return with_bucket_options(optional_num_coalesced_buckets(), disable_bucketed_scan());
}
SparkPlan::Ptr FileSourceScanExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get(); const auto attrs = output(); const auto partition = partition_filters();
    if (expressions.size() != attrs.size() + partition.size() + data_filters().size()) throw std::invalid_argument("FileSourceScan expression arity");
    Attributes output;
    for (size_t i = 0; i < attrs.size(); ++i) {
        auto a = access.cast<const c::Attribute>(expressions[i]); if (!a) throw std::invalid_argument("FileSourceScan output must be Attribute"); output.push_back(a);
    }
    return c::NodeFactory<FileSourceScanExec>::make(access, relation(), output, required_schema(),
        Expressions(expressions.begin()+attrs.size(), expressions.begin()+attrs.size()+partition.size()), optional_bucket_set(),
        optional_num_coalesced_buckets(), Expressions(expressions.begin()+attrs.size()+partition.size(), expressions.end()),
        table_identifier(), disable_bucketed_scan());
}
bool FileSourceScanExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const FileSourceScanExec &>(plan);
    const auto expressions = expression_arguments(), other_expressions = other.expression_arguments();
    if (output().size() != other.output().size() || partition_filters().size() != other.partition_filters().size() ||
        data_filters().size() != other.data_filters().size()) return false;
    for (size_t i = 0; i < expressions.size(); ++i) if (!expressions[i]->fast_equals(*other_expressions[i])) return false;
    return relation() == other.relation() && required_schema().fields == other.required_schema().fields &&
        optional_bucket_set() == other.optional_bucket_set() && optional_num_coalesced_buckets() == other.optional_num_coalesced_buckets() &&
        table_identifier() == other.table_identifier() && disable_bucketed_scan() == other.disable_bucketed_scan();
}
size_t FileSourceScanExec::parameter_hash() const {
    auto access = c::CurrentAccess::get(); size_t hash = access.identity_hash(relation());
    for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
    hash = hash * 31U + optional_num_coalesced_buckets().value_or(0);
    return hash * 31U + disable_bucketed_scan();
}
PlanningRDD::Ptr FileSourceScanExec::do_execute() const {
    auto result = rdd_backend()->file_source_scan(local_self<FileSourceScanExec>(), false);
    if (!result) throw std::logic_error("FileSourceScan native backend returned no RDD");
    return result;
}
PlanningRDD::Ptr FileSourceScanExec::do_execute_columnar() const {
    auto result = rdd_backend()->file_source_scan(local_self<FileSourceScanExec>(), true);
    if (!result) throw std::logic_error("FileSourceScan native backend returned no columnar RDD");
    return result;
}
void FileSourceScanExec::Trace(cppgc::Visitor *v) const { LeafExecNode::Trace(v); fields_.Trace(v); v->Trace(partitioning_); for (auto x : ordering_) v->Trace(x); }
} // namespace lemo::execution
