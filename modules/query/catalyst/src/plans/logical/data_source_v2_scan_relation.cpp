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
    for (const auto &attribute : output)
        if (!access.cast<const AttributeReference>(attribute)) throw std::invalid_argument("DataSourceV2ScanRelation output requires AttributeReference");
    if (partitioning) for (const auto &expression : *partitioning)
        if (!expression) throw std::invalid_argument("null reported partitioning expression");
    if (ordering) for (const auto &expression : *ordering)
        if (!expression) throw std::invalid_argument("null reported ordering expression");
    // Source construction stores metadata only. Execution qualification stays
    // at the existing native read and physical BatchScan boundaries.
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
        return DataSourceV2Relation::transform_v2_stats(reported, {},
            options.default_size_in_bytes, output());
    }
    // Original no-SupportsReportStatistics path: size-only, no fabricated rows.
    return Statistics(BigInt(options.default_size_in_bytes));
}
std::string DataSourceV2ScanRelation::simple_string(int32_t max_fields) const { return "RelationV2" + arg_string(max_fields); }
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
    std::string attributes = "[", keys = "None", orders = "None";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    if (const auto values = key_grouped_partitioning()) { keys = "Some(["; for (size_t i = 0; i < values->size(); ++i) { if (i) keys += ','; keys += (*values)[i]->as_code(); } keys += "])"; }
    if (const auto values = ordering()) { orders = "Some(["; for (size_t i = 0; i < values->size(); ++i) { if (i) orders += ','; orders += (*values)[i]->as_code(); } orders += "])"; }
    return relation()->as_code() + ",Scan(identity=" + std::to_string(CurrentAccess::get().identity_hash(scan())) + ")," + attributes + "]," + keys + ',' + orders;
}
DataSourceV2ScanRelation::JsonFields DataSourceV2ScanRelation::json_fields() const {
    std::string attributes = "[", keys = "null", orders = "null";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    if (const auto values = key_grouped_partitioning()) { keys = "["; for (size_t i = 0; i < values->size(); ++i) { if (i) keys += ','; keys += (*values)[i]->to_json(); } keys += ']'; }
    if (const auto values = ordering()) { orders = "["; for (size_t i = 0; i < values->size(); ++i) { if (i) orders += ','; orders += (*values)[i]->to_json(); } orders += ']'; }
    return {{"relation", relation()->to_json()}, {"scan", "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(scan())) + '}'},
        {"output", attributes + ']'}, {"keyGroupedPartitioning", std::move(keys)}, {"ordering", std::move(orders)}};
}
LogicalPlan::Expressions DataSourceV2ScanRelation::expression_arguments() const {
    const auto attributes = output();
    Expressions result(attributes.begin(), attributes.end());
    if (const auto values = key_grouped_partitioning()) result.insert(result.end(), values->begin(), values->end());
    if (const auto values = ordering()) result.insert(result.end(), values->begin(), values->end());
    return result;
}
LogicalPlan::Ptr DataSourceV2ScanRelation::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("DataSourceV2ScanRelation is a leaf");
    return NodeFactory<DataSourceV2ScanRelation>::make(access, relation(), scan(), this->output(), key_grouped_partitioning(), ordering());
}
LogicalPlan::Ptr DataSourceV2ScanRelation::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    const auto keys = key_grouped_partitioning();
    const auto orders = ordering();
    const auto count = output().size(), key_count = keys ? keys->size() : 0, order_count = orders ? orders->size() : 0;
    if (expressions.size() != count + key_count + order_count) throw std::invalid_argument("DataSourceV2ScanRelation expression arity differs");
    Attributes attributes;
    for (size_t i = 0; i < count; ++i) {
        const auto attribute = access.cast<const AttributeReference>(expressions[i]);
        if (!attribute) throw std::invalid_argument("DataSourceV2ScanRelation output requires AttributeReference");
        attributes.push_back(attribute);
    }
    std::optional<Expressions> new_keys;
    if (keys) new_keys.emplace(expressions.begin() + count, expressions.begin() + count + key_count);
    std::optional<SortOrder::Ordering> new_orders;
    if (orders) {
        new_orders.emplace();
        for (size_t i = count + key_count; i < expressions.size(); ++i) {
            const auto order = access.cast<const SortOrder>(expressions[i]);
            if (!order) throw std::invalid_argument("DataSourceV2ScanRelation ordering requires SortOrder");
            new_orders->push_back(order);
        }
    }
    return NodeFactory<DataSourceV2ScanRelation>::make(access, relation(), scan(), std::move(attributes), std::move(new_keys), std::move(new_orders));
}
bool DataSourceV2ScanRelation::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DataSourceV2ScanRelation &>(plan);
    if (!relation()->fast_equals(*other.relation()) || scan() != other.scan() || this->output().size() != other.output().size() ||
        bool(key_grouped_partitioning()) != bool(other.key_grouped_partitioning()) || bool(ordering()) != bool(other.ordering())) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    if (left.size() != right.size()) return false;
    if (key_grouped_partitioning() && key_grouped_partitioning()->size() != other.key_grouped_partitioning()->size()) return false;
    if (ordering() && ordering()->size() != other.ordering()->size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t DataSourceV2ScanRelation::parameter_hash() const {
    auto access = CurrentAccess::get();
    size_t result = relation()->hash_code() ^ access.identity_hash(scan());
    for (const auto &expression : expression_arguments()) result = result * 31 + expression->hash_code();
    return result * 31 + bool(key_grouped_partitioning()) * 2 + bool(ordering());
}
} // namespace lemo::catalyst
