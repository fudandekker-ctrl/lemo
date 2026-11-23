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
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"

namespace cspark::catalyst {
namespace {
using Children = Expression::Children;
bool same_types(const Children &children) {
    if (children.empty()) return true;
    const auto first = children.front()->data_type();
    return std::all_of(children.begin(), children.end(), [&](const auto &child) {
        return first.EqualsIncludingCollation(child->data_type());
    });
}
duckdb::LogicalType element_type(const Children &children, bool string_when_empty) {
    if (!children.empty() && same_types(children)) return children.front()->data_type();
    return string_when_empty ? duckdb::LogicalType::VARCHAR : duckdb::LogicalType::SQLNULL;
}
TypeCheckResult mismatch(const Children &children, const std::string &function, const std::string &error) {
    std::string names = "[";
    for (size_t i = 0; i < children.size(); ++i) {
        if (i) names += ", ";
        names += children[i]->data_type().ToString();
    }
    return {TypeCheckResult::Kind::DataTypeMismatch, error, {{"functionName", function}, {"dataType", names + ']'}}};
}
TypeAnnotationsPtr element_annotations(const duckdb::LogicalType &type, const Children &children) {
    std::vector<AnnotatedType> inputs;
    for (const auto &child : children) inputs.emplace_back(child->data_type(), child->type_annotations());
    return merge_common_type_annotations(type, inputs);
}
bool contains_null(const Children &children) {
    return std::any_of(children.begin(), children.end(), [](const auto &child) { return child->nullable(); });
}
bool foldable_children(const Children &children) {
    return std::all_of(children.begin(), children.end(), [](const auto &child) { return child->foldable(); });
}
void require_children(const Children &children) {
    for (const auto &child : children) if (!child) throw std::invalid_argument("null collection constructor child");
}
std::string arguments(const Children &children, size_t max_fields) {
    std::string result;
    for (size_t i = 0; i < std::min(children.size(), max_fields); ++i) {
        if (i) result += ", ";
        result += children[i]->simple_string(max_fields);
    }
    if (children.size() > max_fields) result += ", ...";
    return result;
}
}
CreateArray::CreateArray(Children children, bool use_string_type_when_empty)
    : children_(std::move(children)), use_string_type_when_empty_(use_string_type_when_empty) { require_children(children_); }
bool CreateArray::foldable() const { return foldable_children(children_); }
duckdb::LogicalType CreateArray::data_type() const {
    return duckdb::LogicalType::LIST(element_type(children_, use_string_type_when_empty_));
}
TypeAnnotationsPtr CreateArray::type_annotations() const {
    const auto type = data_type();
    return TypeAnnotations::collection(type, contains_null(children_),
        element_annotations(duckdb::ListType::GetChildType(type), children_));
}
TypeCheckResult CreateArray::check_input_data_types() const {
    return same_types(children_) ? TypeCheckResult{} : mismatch(children_, pretty_name(), "DATA_DIFF_TYPES");
}
bool CreateArray::same_parameters(const Expression &other) const {
    return use_string_type_when_empty_ == static_cast<const CreateArray &>(other).use_string_type_when_empty_;
}
Expression::Ptr CreateArray::copy_with_children(Children children) const {
    return std::make_shared<CreateArray>(std::move(children), use_string_type_when_empty_);
}
std::string CreateArray::arg_string(size_t max_fields) const { return arguments(children_, max_fields); }
CreateMap::CreateMap(Children children, bool use_string_type_when_empty)
    : children_(std::move(children)), use_string_type_when_empty_(use_string_type_when_empty) { require_children(children_); }
Expression::Children CreateMap::keys() const {
    Children result;
    for (size_t i = 0; i < children_.size(); i += 2) result.push_back(children_[i]);
    return result;
}
Expression::Children CreateMap::values() const {
    Children result;
    for (size_t i = 1; i < children_.size(); i += 2) result.push_back(children_[i]);
    return result;
}
bool CreateMap::foldable() const { return foldable_children(children_); }
duckdb::LogicalType CreateMap::data_type() const {
    std::call_once(type_once_, [&] {
        type_ = std::make_unique<duckdb::LogicalType>(duckdb::LogicalType::MAP(
            element_type(keys(), use_string_type_when_empty_), element_type(values(), use_string_type_when_empty_)));
    });
    return *type_;
}
TypeAnnotationsPtr CreateMap::type_annotations() const {
    const auto type = data_type();
    return TypeAnnotations::map(type, contains_null(values()),
        element_annotations(duckdb::MapType::KeyType(type), keys()),
        element_annotations(duckdb::MapType::ValueType(type), values()));
}
TypeCheckResult CreateMap::check_input_data_types() const {
    if (children_.size() % 2) throw AnalysisException("WRONG_NUM_ARGS.WITHOUT_SUGGESTION", "42605",
        {{"functionName", "map"}, {"expectedNum", "2n (n > 0)"}, {"actualNum", std::to_string(children_.size())}}, origin(), "map requires key/value pairs");
    const auto key_exprs = keys(), value_exprs = values();
    if (!same_types(key_exprs)) return mismatch(key_exprs, pretty_name(), "CREATE_MAP_KEY_DIFF_TYPES");
    if (!same_types(value_exprs)) return mismatch(value_exprs, pretty_name(), "CREATE_MAP_VALUE_DIFF_TYPES");
    // Key representation and supported domains belong to native map binding.
    return {};
}
bool CreateMap::same_parameters(const Expression &other) const {
    return use_string_type_when_empty_ == static_cast<const CreateMap &>(other).use_string_type_when_empty_;
}
Expression::Ptr CreateMap::copy_with_children(Children children) const {
    return std::make_shared<CreateMap>(std::move(children), use_string_type_when_empty_);
}
std::string CreateMap::arg_string(size_t max_fields) const { return arguments(children_, max_fields); }
} // namespace cspark::catalyst
