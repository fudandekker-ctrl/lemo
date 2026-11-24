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
#include "cspark/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "cspark/catalyst/catalog/catalog_v2_util.hpp"
#include "cspark/catalyst/catalog/supports_metadata_columns.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
namespace cspark::catalyst {
namespace {
std::string quote_if_needed(const std::string &part) {
    auto letter = [](unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
    bool valid = !part.empty() && letter(part[0]);
    for (unsigned char c : part) valid = valid && (letter(c) || (c >= '0' && c <= '9'));
    if (valid) return part;
    std::string result = "`";
    for (char c : part) { result += c; if (c == '`') result += c; }
    return result + '`';
}
}
DataSourceV2RelationBase::Prepared DataSourceV2RelationBase::prepare(std::shared_ptr<const Table> table, Attributes output,
        std::shared_ptr<CatalogPlugin> catalog, std::shared_ptr<const Identifier> id, CaseInsensitiveStringMap &&options) {
    Children raw_children;
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(std::move(raw_children));
    // The const original-map member makes CaseInsensitiveStringMap's apparent
    // move potentially allocate. Keep that operation before the original body
    // checks, matching the old member-initialization/error order.
    auto native_options = std::make_unique<const CaseInsensitiveStringMap>(std::move(options));
    if (!table) throw std::invalid_argument("null DataSourceV2Relation Table");
    for (const auto &attribute : output)
        if (!std::dynamic_pointer_cast<const AttributeReference>(attribute))
            throw std::invalid_argument("DataSourceV2Relation output requires AttributeReference");
    return {std::move(origin), std::move(children), std::move(table), std::move(output),
        std::move(catalog), std::move(id), std::move(native_options)};
}
DataSourceV2RelationBase::DataSourceV2RelationBase(std::shared_ptr<const Table> table, Attributes output,
        std::shared_ptr<CatalogPlugin> catalog, std::shared_ptr<const Identifier> id, CaseInsensitiveStringMap options)
    : DataSourceV2RelationBase(prepare(std::move(table), std::move(output), std::move(catalog), std::move(id), std::move(options))) {}
DataSourceV2RelationBase::DataSourceV2RelationBase(Prepared &&prepared) noexcept
    : LeafNode(std::move(prepared.origin), std::move(prepared.children)), table_(std::move(prepared.table)),
      output_(std::move(prepared.output)), catalog_(std::move(prepared.catalog)),
      identifier_(std::move(prepared.identifier)), options_(std::move(prepared.options)) {
    static_assert(std::is_nothrow_move_constructible_v<Prepared>);
    static_assert(std::is_nothrow_move_constructible_v<PreparedOrigin>);
    static_assert(std::is_nothrow_move_constructible_v<LeafLike<LogicalPlan>::PreparedChildren>);
    static_assert(std::is_nothrow_move_constructible_v<Attributes>);
    static_assert(std::is_nothrow_move_constructible_v<std::shared_ptr<const Table>>);
    static_assert(std::is_nothrow_move_constructible_v<std::shared_ptr<CatalogPlugin>>);
    static_assert(std::is_nothrow_move_constructible_v<std::shared_ptr<const Identifier>>);
    static_assert(std::is_nothrow_move_constructible_v<std::unique_ptr<const CaseInsensitiveStringMap>>);
}
std::shared_ptr<FunctionCatalog> DataSourceV2RelationBase::fun_catalog() const {
    return std::dynamic_pointer_cast<FunctionCatalog>(catalog_);
}
std::string DataSourceV2RelationBase::name() const {
    if (!catalog_ || !identifier_) return table_->name();
    std::string name = quote_if_needed(catalog_->name());
    for (const auto &part : identifier_->name_space()) name += '.' + quote_if_needed(part);
    return name + '.' + quote_if_needed(identifier_->name());
}
bool DataSourceV2RelationBase::skip_schema_resolution() const {
    return table_->capabilities().count(TableCapability::ACCEPT_ANY_SCHEMA) != 0;
}
Statistics DataSourceV2RelationBase::compute_stats(const StatisticsOptions &options) const {
    if (options.testing) throw CatalystInternalError("BUG: computeStats called before pushdown on DSv2 relation: " + name(), origin());
    throw UnsupportedAnalysisPath("DataSourceV2Relation SupportsRead/Scan statistics");
}
std::string DataSourceV2RelationBase::arg_string(size_t max_fields) const {
    std::string result = "[";
    for (size_t i = 0; i < output_.size() && i < max_fields; ++i) {
        if (i) result += ", ";
        result += output_[i]->simple_string(max_fields);
    }
    if (output_.size() > max_fields) result += "...";
    result += "] ";
    if (catalog_ && identifier_) result += catalog_->name() + '.' + identifier_->to_string();
    return result + ' ' + name();
}
std::string DataSourceV2RelationBase::code_arguments() const { return arg_string(output_.size()); }
DataSourceV2RelationBase::JsonFields DataSourceV2RelationBase::json_fields() const {
    std::string options = "{";
    for (const auto &entry : this->options().as_case_sensitive_map()) {
        if (options.size() > 1) options += ',';
        options += quote_json(entry.first) + ':' + quote_json(entry.second);
    }
    return {{"table", quote_json(table_->name())}, {"catalog", catalog_ ? quote_json(catalog_->name()) : "null"},
        {"identifier", identifier_ ? quote_json(identifier_->to_string()) : "null"}, {"options", options + '}'}};
}
bool DataSourceV2RelationBase::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const DataSourceV2RelationBase &>(node);
    if (table_ != other.table_ || catalog_ != other.catalog_ || bool(identifier_) != bool(other.identifier_) ||
        (identifier_ && !identifier_->equals(*other.identifier_)) || options().entries() != other.options().entries() ||
        output_.size() != other.output_.size()) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return true;
}
size_t DataSourceV2RelationBase::parameter_hash() const {
    size_t hash = std::hash<const void *>{}(table_.get()) ^ std::hash<const void *>{}(catalog_.get());
    if (identifier_) hash ^= identifier_->hash_code();
    for (const auto &entry : options().entries()) hash ^= std::hash<std::string>{}(entry.first) ^ std::hash<std::string>{}(entry.second);
    for (const auto &attribute : output_) hash ^= attribute->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
std::shared_ptr<const DataSourceV2Relation> DataSourceV2Relation::create(std::shared_ptr<const Table> table,
        std::shared_ptr<CatalogPlugin> catalog, std::shared_ptr<const Identifier> id, CaseInsensitiveStringMap options) {
    if (!table) throw std::invalid_argument("null DataSourceV2Relation Table");
    const auto schema = CatalogV2Util::v2_columns_to_struct_type(table->columns());
    Attributes output;
    for (const auto &field : schema.fields)
        output.push_back(std::make_shared<AttributeReference>(field.name, field.data_type, field.nullable, field.metadata,
            ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
    return std::make_shared<DataSourceV2Relation>(std::move(table), std::move(output), std::move(catalog), std::move(id), std::move(options));
}
LogicalPlan::Ptr DataSourceV2Relation::new_instance() const {
    Attributes output;
    for (const auto &attribute : output_) output.push_back(std::dynamic_pointer_cast<const Attribute>(attribute->new_instance()));
    return std::make_shared<DataSourceV2Relation>(table_, std::move(output), catalog_, identifier_, options());
}
LogicalPlan::Attributes DataSourceV2Relation::metadata_output() const {
    if (std::dynamic_pointer_cast<const SupportsMetadataColumns>(table_))
        throw UnsupportedAnalysisPath("DataSourceV2Relation MetadataColumn.toAttributes");
    return {};
}
LogicalPlan::Ptr DataSourceV2Relation::with_metadata_columns() const {
    const auto metadata = metadata_output();
    Attributes output = output_;
    for (const auto &attribute : metadata) if (!output_set().contains(*attribute)) output.push_back(attribute);
    if (output.size() == output_.size()) return self();
    return std::make_shared<DataSourceV2Relation>(table_, std::move(output), catalog_, identifier_, options());
}
LogicalPlan::Ptr DataSourceV2Relation::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != output_.size()) throw std::invalid_argument("DataSourceV2Relation output arity");
    Attributes output;
    for (const auto &expression : expressions) {
        const auto attribute = std::dynamic_pointer_cast<const AttributeReference>(expression);
        if (!attribute) throw std::invalid_argument("DataSourceV2Relation output requires AttributeReference");
        output.push_back(attribute);
    }
    return std::make_shared<DataSourceV2Relation>(table_, std::move(output), catalog_, identifier_, options());
}
LogicalPlan::Ptr DataSourceV2Relation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("DataSourceV2Relation is a leaf");
    return std::make_shared<DataSourceV2Relation>(table_, output_, catalog_, identifier_, options());
}
} // namespace cspark::catalyst
