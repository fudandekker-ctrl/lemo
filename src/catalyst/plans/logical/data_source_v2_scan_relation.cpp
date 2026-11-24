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
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/connector/read/supports_report_statistics.hpp"
namespace cspark::catalyst {
DataSourceV2ScanRelation::DataSourceV2ScanRelation(std::shared_ptr<const DataSourceV2Relation> relation,
        Scan::Ptr scan, Attributes output, std::optional<Expressions> partitioning,
        std::optional<SortOrder::Ordering> ordering)
    : relation_(std::move(relation)), scan_(std::move(scan)), output_(std::move(output)),
      key_grouped_partitioning_(std::move(partitioning)), ordering_(std::move(ordering)) {
    if (!relation_ || !scan_) throw std::invalid_argument("DataSourceV2ScanRelation requires relation and Scan");
    // Empty optional sequences carry no asserted guarantee and remain legal.
    // Non-empty SPJ/order reporting needs its real provider and native proof.
    if ((key_grouped_partitioning_ && !key_grouped_partitioning_->empty()) ||
        (ordering_ && !ordering_->empty()))
        throw UnsupportedScanPath("reported key-grouped partitioning or ordering has no native qualification");
    validate_scan_output(*scan_, output_);
}
void validate_scan_output(const Scan &scan, const LogicalPlan::Attributes &output) {
    const auto schema = scan.read_schema();
    if (schema.fields.size() != output.size())
        throw std::invalid_argument("DataSourceV2ScanRelation scan/output width differs");
    for (size_t i = 0; i < output.size(); ++i) {
        const auto attribute = std::dynamic_pointer_cast<const AttributeReference>(output[i]);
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
    if (const auto *reporter = dynamic_cast<const SupportsReportStatistics *>(scan_.get())) {
        const auto reported = reporter->estimate_statistics();
        std::optional<BigInt> rows;
        if (reported.num_rows) rows = BigInt(*reported.num_rows);
        return Statistics(BigInt(reported.size_in_bytes.value_or(options.default_size_in_bytes)), std::move(rows));
    }
    // Original no-SupportsReportStatistics path: size-only, no fabricated rows.
    return Statistics(BigInt(options.default_size_in_bytes));
}
std::string DataSourceV2ScanRelation::arg_string(size_t max_fields) const {
    std::string result = "[";
    for (size_t i = 0; i < output_.size() && i < max_fields; ++i) {
        if (i) result += ", ";
        result += output_[i]->simple_string(max_fields);
    }
    if (output_.size() > max_fields) result += "...";
    return result + "] " + name();
}
std::string DataSourceV2ScanRelation::code_arguments() const {
    return relation_->as_code() + ", " + quote_json(scan_->description()) + ", " + arg_string(output_.size());
}
DataSourceV2ScanRelation::JsonFields DataSourceV2ScanRelation::json_fields() const {
    return {{"relation", relation_->to_json()}, {"scan", quote_json(scan_->description())},
        {"keyGroupedPartitioning", key_grouped_partitioning_ ? "[]" : "null"},
        {"ordering", ordering_ ? "[]" : "null"}};
}
LogicalPlan::Ptr DataSourceV2ScanRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("DataSourceV2ScanRelation is a leaf");
    return std::make_shared<DataSourceV2ScanRelation>(relation_, scan_, output_, key_grouped_partitioning_, ordering_);
}
LogicalPlan::Ptr DataSourceV2ScanRelation::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != output_.size()) throw std::invalid_argument("DataSourceV2ScanRelation output arity differs");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const AttributeReference>(expression);
        if (!attribute) throw std::invalid_argument("DataSourceV2ScanRelation output requires AttributeReference");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<DataSourceV2ScanRelation>(relation_, scan_, std::move(output), key_grouped_partitioning_, ordering_);
}
bool DataSourceV2ScanRelation::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DataSourceV2ScanRelation &>(plan);
    if (!relation_->fast_equals(*other.relation_) || scan_ != other.scan_ || output_.size() != other.output_.size() ||
        bool(key_grouped_partitioning_) != bool(other.key_grouped_partitioning_) || bool(ordering_) != bool(other.ordering_)) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return true;
}
size_t DataSourceV2ScanRelation::parameter_hash() const {
    size_t result = relation_->hash_code() ^ std::hash<const void *>{}(scan_.get());
    for (const auto &attribute : output_) result = result * 31 + attribute->hash_code();
    return result * 31 + bool(key_grouped_partitioning_) * 2 + bool(ordering_);
}
} // namespace cspark::catalyst
