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
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <limits>

namespace lemo::catalyst {
void LocalRelation::validate_data_output(const Attributes &output, const Data &data) {
    for (const auto &attribute : output) {
        if (!attribute || !attribute->resolved())
            throw std::invalid_argument("Unresolved attributes found when constructing LocalRelation.");
    }
    if (data) {
        if (data->types().size() != output.size()) throw std::invalid_argument("LocalRelation output/data width mismatch");
        for (size_t i = 0; i < output.size(); ++i) {
            if (!output[i]->data_type().EqualsIncludingCollation(data->types()[i]))
                throw std::invalid_argument("LocalRelation output/data type mismatch");
        }
        if (data->row_count() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            throw std::overflow_error("LocalRelation row count exceeds maxRows domain");
    }
}
LocalRelation::GCArgs LocalRelation::prepare(PlanningOwnerAccess &access, Attributes output, Data data, bool streaming, Stream stream) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    validate_data_output(output, data);
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {std::move(stored), access.member(data), streaming, access.member(stream)}};
}
LocalRelation::LocalRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
PlanningBorrow<const LocalRelation> LocalRelation::from_schema(PlanningOwnerAccess &access, const PlanSchema &schema) {
    Attributes output;
    for (const auto &field : schema.fields)
        output.push_back(NodeFactory<AttributeReference>::make(access, field.name, field.data_type, field.nullable, field.metadata, ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
    return NodeFactory<LocalRelation>::make(access, std::move(output));
}
LogicalPlan::Ptr LocalRelation::with_stream(Stream stream) const {
    auto access = CurrentAccess::get();
    auto result = NodeFactory<LocalRelation>::make(access, this->output(), data(), is_streaming(), std::move(stream));
    result->copy_tags_from(*this);
    return result;
}
LogicalPlan::Ptr LocalRelation::new_instance() const {
    auto access = CurrentAccess::get();
    Attributes output;
    for (const auto &attribute : this->output()) {
        auto fresh = access.cast<const Attribute>(attribute->new_instance());
        if (!fresh) throw std::logic_error("LocalRelation newInstance lost Attribute");
        output.push_back(std::move(fresh));
    }
    return NodeFactory<LocalRelation>::make(access, std::move(output), data(), is_streaming(), get_stream());
}
std::optional<int64_t> LocalRelation::max_rows() const {
    return data() ? static_cast<int64_t>(data()->row_count()) : 0;
}
Statistics LocalRelation::compute_stats(const StatisticsOptions &options) const {
    const BigInt rows = *max_rows();
    auto count = options.testing && !options.local_relation_row_count_in_tests ?
        std::optional<BigInt>{} : std::optional<BigInt>{rows};
    return Statistics(EstimationUtils::get_size_per_row(this->output()) * rows, std::move(count));
}
std::string LocalRelation::arg_string(int32_t max_fields) const {
    std::string result = *max_rows() == 0 ? "<empty>, [" : "[";
    for (size_t i = 0; i < this->output().size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += this->output()[i]->simple_string(max_fields);
    }
    if (this->output().size() > lemo::catalyst::diagnostic_field_count(max_fields)) result += "...";
    return result + ']';
}
std::string LocalRelation::code_arguments() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    const auto stream = get_stream();
    return attributes + "],CompletedNativeRows(count=" + std::to_string(*max_rows()) + ")," +
        (is_streaming() ? "true" : "false") + ',' + (stream ? "Stream(identity=" + std::to_string(CurrentAccess::get().identity_hash(stream)) + ')' : "None");
}
LocalRelation::JsonFields LocalRelation::json_fields() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    const auto stream = get_stream();
    return {{"output", attributes + ']'}, {"data", "{\"nativeRowCount\":" + std::to_string(*max_rows()) + '}'},
        {"isStreaming", is_streaming() ? "true" : "false"},
        {"stream", stream ? "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(stream)) + '}' : "null"}};
}
LogicalPlan::Ptr LocalRelation::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != this->output().size()) throw std::invalid_argument("LocalRelation output expression arity");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = access.cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("LocalRelation output requires Attributes");
        output.push_back(std::move(attribute));
    }
    return NodeFactory<LocalRelation>::make(access, std::move(output), data(), is_streaming(), get_stream());
}
LogicalPlan::Ptr LocalRelation::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("LocalRelation has no children");
    return NodeFactory<LocalRelation>::make(access, this->output(), data(), is_streaming(), get_stream());
}
bool LocalRelation::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const LocalRelation &>(node);
    if (get_stream() != other.get_stream() || is_streaming() != other.is_streaming() || this->output().size() != other.output().size() || max_rows() != other.max_rows()) return false;
    for (size_t i = 0; i < this->output().size(); ++i) if (!this->output()[i]->fast_equals(*other.output()[i])) return false;
    if (*max_rows() == 0 || data() == other.data()) return true;
    return data()->equals(*other.data());
}
size_t LocalRelation::parameter_hash() const {
    auto access = CurrentAccess::get();
    // Shape-based buckets are deliberate: data equality is still checked by
    // the native ordered comparator, never by a hash-only fingerprint.
    size_t hash = static_cast<size_t>(*max_rows()) ^ static_cast<size_t>(is_streaming()) ^ access.identity_hash(get_stream());
    for (const auto &attribute : this->output()) hash ^= attribute->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
} // namespace lemo::catalyst
