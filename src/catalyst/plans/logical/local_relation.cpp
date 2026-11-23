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
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <limits>

namespace cspark::catalyst {
LocalRelation::LocalRelation(Attributes output, std::shared_ptr<const LocalRelationData> data, bool streaming, std::shared_ptr<SparkDataStream> stream)
    : output_(std::move(output)), data_(std::move(data)), streaming_(streaming), stream_(std::move(stream)) {
    for (const auto &attribute : output_) {
        if (!attribute || !attribute->resolved())
            throw std::invalid_argument("Unresolved attributes found when constructing LocalRelation.");
    }
    if (data_) {
        if (data_->types().size() != output_.size()) throw std::invalid_argument("LocalRelation output/data width mismatch");
        for (size_t i = 0; i < output_.size(); ++i) {
            if (!output_[i]->data_type().EqualsIncludingCollation(data_->types()[i]))
                throw std::invalid_argument("LocalRelation output/data type mismatch");
        }
        if (data_->row_count() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            throw std::overflow_error("LocalRelation row count exceeds maxRows domain");
    }
}
std::shared_ptr<const LocalRelation> LocalRelation::from_schema(const PlanSchema &schema) {
    Attributes output;
    for (const auto &field : schema.fields)
        output.push_back(std::make_shared<AttributeReference>(field.name, field.data_type, field.nullable, field.metadata, ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
    return std::make_shared<LocalRelation>(std::move(output));
}
LogicalPlan::Ptr LocalRelation::with_stream(std::shared_ptr<SparkDataStream> stream) const {
    auto result = std::make_shared<LocalRelation>(output_, data_, streaming_, std::move(stream));
    result->copy_tags_from(*this);
    return result;
}
LogicalPlan::Ptr LocalRelation::new_instance() const {
    Attributes output;
    for (const auto &attribute : output_) {
        auto fresh = std::dynamic_pointer_cast<const Attribute>(attribute->new_instance());
        if (!fresh) throw std::logic_error("LocalRelation newInstance lost Attribute");
        output.push_back(std::move(fresh));
    }
    return std::make_shared<LocalRelation>(std::move(output), data_, streaming_, stream_);
}
std::optional<int64_t> LocalRelation::max_rows() const {
    return data_ ? static_cast<int64_t>(data_->row_count()) : 0;
}
Statistics LocalRelation::compute_stats(const StatisticsOptions &options) const {
    const BigInt rows = *max_rows();
    auto count = options.testing && !options.local_relation_row_count_in_tests ?
        std::optional<BigInt>{} : std::optional<BigInt>{rows};
    return Statistics(EstimationUtils::get_size_per_row(output_) * rows, std::move(count));
}
std::string LocalRelation::arg_string(size_t max_fields) const {
    std::string result = *max_rows() == 0 ? "<empty>, [" : "[";
    for (size_t i = 0; i < output_.size() && i < max_fields; ++i) {
        if (i) result += ", ";
        result += output_[i]->simple_string(max_fields);
    }
    if (output_.size() > max_fields) result += "...";
    return result + ']';
}
std::string LocalRelation::code_arguments() const {
    return arg_string(output_.size()) + ", nativeRows=" + std::to_string(*max_rows()) +
        ", isStreaming=" + (streaming_ ? "true" : "false");
}
LocalRelation::JsonFields LocalRelation::json_fields() const {
    return {{"rowCount", std::to_string(*max_rows())}, {"isStreaming", streaming_ ? "true" : "false"}};
}
LogicalPlan::Ptr LocalRelation::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != output_.size()) throw std::invalid_argument("LocalRelation output expression arity");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("LocalRelation output requires Attributes");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<LocalRelation>(std::move(output), data_, streaming_, stream_);
}
LogicalPlan::Ptr LocalRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("LocalRelation has no children");
    return std::make_shared<LocalRelation>(output_, data_, streaming_, stream_);
}
bool LocalRelation::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const LocalRelation &>(node);
    if (stream_ != other.stream_ || streaming_ != other.streaming_ || output_.size() != other.output_.size() || max_rows() != other.max_rows()) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    if (*max_rows() == 0 || data_ == other.data_) return true;
    return data_->equals(*other.data_);
}
size_t LocalRelation::parameter_hash() const {
    // Shape-based buckets are deliberate: data equality is still checked by
    // the native ordered comparator, never by a hash-only fingerprint.
    size_t hash = static_cast<size_t>(*max_rows()) ^ static_cast<size_t>(streaming_) ^ std::hash<const SparkDataStream *>{}(stream_.get());
    for (const auto &attribute : output_) hash ^= attribute->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
} // namespace cspark::catalyst
