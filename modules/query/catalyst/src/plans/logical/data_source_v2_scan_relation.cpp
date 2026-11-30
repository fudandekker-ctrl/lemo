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
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/connector/read/supports_report_statistics.hpp"
namespace lemo::catalyst {
DataSourceV2ScanRelation::GCArgs DataSourceV2ScanRelation::prepare(PlanningOwnerAccess &access, Relation relation,
        Scan::Ptr scan, Attributes output, std::optional<Expressions> partitioning,
        std::optional<SortOrder::Ordering> ordering) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!relation || !scan) throw std::invalid_argument("DataSourceV2ScanRelation requires relation and Scan");
    if ((partitioning && !partitioning->empty()) || (ordering && !ordering->empty()))
        throw UnsupportedScanPath("reported key-grouped partitioning or ordering has no native qualification");
    validate_scan_output(*scan, output);
    auto stored_output = FieldCodec<Attributes>::store(access, output);
    auto stored_partitioning = FieldCodec<std::optional<Expressions>>::store(access, partitioning);
    auto stored_ordering = FieldCodec<std::optional<SortOrder::Ordering>>::store(access, ordering);
    return {std::move(origin), std::move(children), {access.member(relation), access.member(scan), std::move(stored_output),
        std::move(stored_partitioning), std::move(stored_ordering)}};
}
DataSourceV2ScanRelation::DataSourceV2ScanRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
void validate_scan_output(const Scan &scan, const LogicalPlan::Attributes &output) {
    auto access = CurrentAccess::get();
    const auto schema = scan.read_schema();
    if (schema.fields.size() != output.size())
        throw std::invalid_argument("DataSourceV2ScanRelation scan/output width differs");
    for (size_t i = 0; i < output.size(); ++i) {
        const auto attribute = access.cast<const AttributeReference>(output[i]);
        if (!attribute) throw std::invalid_argument("DataSourceV2ScanRelation output requires AttributeReference");
        const auto &field = schema.fields[i];
        if (!attribute->data_type().EqualsIncludingCollation(field.data_type) ||
            !same_type_annotations(attribute->type_annotations(), field.type_annotations) ||
            (!attribute->nullable() && field.nullable))
            throw std::invalid_argument("DataSourceV2ScanRelation scan/output type or nullability differs");
        // Names, qualifiers and metadata belong to the retained LP attribute;
        // scan columns are positional, so ordinary rename/copy is not a new read.
    }
}

Statistics DataSourceV2ScanRelation::compute_stats(const StatisticsOptions &options) const {
    if (const auto *reporter = dynamic_cast<const SupportsReportStatistics *>(&*scan())) {
        const auto reported = reporter->estimate_statistics();
        const auto attributes = output();
        const auto schema = scan()->read_schema();
        return DataSourceV2Relation::transform_v2_stats(reported, {},
            options.default_size_in_bytes, attributes, schema);
    }
    // Original no-SupportsReportStatistics path: size-only, no fabricated rows.
    return Statistics(BigInt(options.default_size_in_bytes));
}
std::string DataSourceV2ScanRelation::arg_string(int32_t max_fields) const {
    std::string result = "[";
    for (size_t i = 0; i < this->output().size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += this->output()[i]->simple_string(max_fields);
    }
    if (this->output().size() > lemo::catalyst::diagnostic_field_count(max_fields)) result += "...";
    return result + "] " + name();
}
std::string DataSourceV2ScanRelation::code_arguments() const {
    return relation()->as_code() + ", " + quote_json(scan()->description()) + ", " + arg_string(INT32_MAX);
}
DataSourceV2ScanRelation::JsonFields DataSourceV2ScanRelation::json_fields() const {
    return {{"relation", relation()->to_json()}, {"scan", quote_json(scan()->description())},
        {"keyGroupedPartitioning", key_grouped_partitioning() ? "[]" : "null"},
        {"ordering", ordering() ? "[]" : "null"}};
}
LogicalPlan::Ptr DataSourceV2ScanRelation::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("DataSourceV2ScanRelation is a leaf");
    return NodeFactory<DataSourceV2ScanRelation>::make(access, relation(), scan(), this->output(), key_grouped_partitioning(), ordering());
}
LogicalPlan::Ptr DataSourceV2ScanRelation::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != this->output().size()) throw std::invalid_argument("DataSourceV2ScanRelation output arity differs");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = access.cast<const AttributeReference>(expression);
        if (!attribute) throw std::invalid_argument("DataSourceV2ScanRelation output requires AttributeReference");
        output.push_back(std::move(attribute));
    }
    return NodeFactory<DataSourceV2ScanRelation>::make(access, relation(), scan(), std::move(output), key_grouped_partitioning(), ordering());
}
bool DataSourceV2ScanRelation::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DataSourceV2ScanRelation &>(plan);
    if (!relation()->fast_equals(*other.relation()) || scan() != other.scan() || this->output().size() != other.output().size() ||
        bool(key_grouped_partitioning()) != bool(other.key_grouped_partitioning()) || bool(ordering()) != bool(other.ordering())) return false;
    for (size_t i = 0; i < this->output().size(); ++i) if (!this->output()[i]->fast_equals(*other.output()[i])) return false;
    return true;
}
size_t DataSourceV2ScanRelation::parameter_hash() const {
    auto access = CurrentAccess::get();
    size_t result = relation()->hash_code() ^ access.identity_hash(scan());
    for (const auto &attribute : this->output()) result = result * 31 + attribute->hash_code();
    return result * 31 + bool(key_grouped_partitioning()) * 2 + bool(ordering());
}
} // namespace lemo::catalyst
