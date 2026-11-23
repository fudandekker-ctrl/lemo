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
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <limits>
namespace cspark::catalyst {
namespace {
namespace d = duckdb;
bool array_type(const d::LogicalType &type) { return type.id() == d::LogicalTypeId::LIST || type.id() == d::LogicalTypeId::ARRAY; }
d::LogicalType array_element(const d::LogicalType &type) {
    if (type.id() == d::LogicalTypeId::LIST) return d::ListType::GetChildType(type);
    if (type.id() == d::LogicalTypeId::ARRAY) return d::ArrayType::GetChildType(type);
    throw std::invalid_argument("generator requires LIST/ARRAY input");
}
TypeCheckResult mismatch(const Expression::Ptr &child, const std::string &expected) {
    return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE", {{"paramIndex", "first"}, {"requiredType", expected}, {"inputSql", child->sql()}, {"inputType", child->data_type().ToString()}}};
}
TypeAnnotationsPtr complete(const Expression::Ptr &child) { auto a = child->type_annotations(); return a ? a : TypeAnnotations::native_empty(child->data_type()); }
TypeAnnotationsPtr fields_schema(std::vector<StructField> fields) {
    d::child_list_t<d::LogicalType> types; for (const auto &field : fields) types.emplace_back(field.name, field.data_type);
    return TypeAnnotations::struct_type(d::LogicalType::STRUCT(std::move(types)), std::move(fields));
}
}
TypeAnnotationsPtr Generator::element_schema_annotations() const { return TypeAnnotations::native_empty(element_schema()); }
TypeAnnotationsPtr Generator::type_annotations() const { return TypeAnnotations::collection(data_type(), true, element_schema_annotations()); }
TypeCheckResult ExplodeBase::check_input_data_types() const {
    const auto type = child()->data_type(); return array_type(type) || type.id() == d::LogicalTypeId::MAP ? TypeCheckResult{} : mismatch(child(), "LIST OR ARRAY OR MAP");
}
TypeAnnotationsPtr ExplodeBase::element_schema_annotations() const {
    if (check_input_data_types().is_failure()) throw std::invalid_argument("Explode requires LIST/ARRAY/MAP input");
    const auto type = child()->data_type(); const auto annotations = complete(child()); std::vector<StructField> fields;
    if (position()) fields.push_back({"pos", d::LogicalType::INTEGER, false, {}, {}});
    if (array_type(type)) fields.push_back({"col", array_element(type), annotations->contains_null().value_or(true), {}, annotations->children().at(0)});
    else {
        fields.push_back({"key", d::MapType::KeyType(type), false, {}, annotations->children().at(0)});
        fields.push_back({"value", d::MapType::ValueType(type), annotations->contains_null().value_or(true), {}, annotations->children().at(1)});
    }
    return fields_schema(std::move(fields));
}
d::LogicalType ExplodeBase::element_schema() const { return element_schema_annotations()->data_type(); }
TypeCheckResult Inline::check_input_data_types() const {
    const auto type = child()->data_type(); return array_type(type) && d::StructType::IsStruct(array_element(type)) ? TypeCheckResult{} : mismatch(child(), "LIST/ARRAY<STRUCT>");
}
d::LogicalType Inline::element_schema() const {
    if (check_input_data_types().is_failure()) throw std::invalid_argument("Inline requires LIST/ARRAY<STRUCT> input");
    return array_element(child()->data_type());
}
TypeAnnotationsPtr Inline::element_schema_annotations() const {
    const auto type = element_schema(); const auto annotations = complete(child());
    auto element = annotations->children().at(0); if (!element) element = TypeAnnotations::native_empty(type);
    return annotations->contains_null().value_or(true) ? element->as_nullable() : element;
}
Stack::Stack(Children children, std::optional<NativeStackBinding> binding) : children_(std::move(children)), binding_(std::move(binding)) {
    if (children_.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) throw std::overflow_error("Stack expression count exceeds source Seq Int domain");
    for (const auto &child : children_) if (!child) throw std::invalid_argument("null Stack child");
}
bool Stack::has_foldable_num_rows() const { return !children_.empty() && children_[0]->data_type() == d::LogicalType::INTEGER && children_[0]->foldable(); }
bool Stack::binding_matches_input() const { return binding_ && binding_->row_expression && has_foldable_num_rows() && children_[0]->fast_equals(*binding_->row_expression); }
int32_t Stack::num_rows() const { if (!binding_matches_input()) throw std::logic_error("native Stack numRows is not bound"); return binding_->num_rows; }
int32_t Stack::num_fields() const {
    const auto rows = num_rows(); if (rows < 1) throw std::logic_error("Stack numRows must be positive before schema access");
    return static_cast<int32_t>((static_cast<int64_t>(children_.size()) - 1 + rows - 1) / rows);
}
AnnotatedType Stack::find_data_type(size_t index) const {
    const auto fields = num_fields(); if (index < 1 || index >= children_.size() || fields < 1) throw std::invalid_argument("Stack findDataType index outside value arguments");
    const size_t first = ((index - 1) % fields) + 1;
    for (size_t i = first; i < children_.size(); i += fields) if (children_[i]->data_type().id() != d::LogicalTypeId::SQLNULL) return AnnotatedType(children_[i]->data_type(), children_[i]->type_annotations());
    return AnnotatedType(d::LogicalType::SQLNULL);
}
TypeCheckResult Stack::check_input_data_types() const {
    if (children_.size() <= 1) throw AnalysisException("WRONG_NUM_ARGS.WITHOUT_SUGGESTION", "42605", {{"functionName", "`stack`"}, {"expectedNum", "> 1"}, {"actualNum", std::to_string(children_.size())}}, origin(), "stack requires more than one argument");
    if (children_[0]->data_type() != d::LogicalType::INTEGER) return mismatch(children_[0], "INTEGER");
    if (!children_[0]->foldable()) return {TypeCheckResult::Kind::DataTypeMismatch, "NON_FOLDABLE_INPUT", {{"inputName", "`n`"}, {"inputType", "INTEGER"}, {"inputExpr", children_[0]->sql()}}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_STACK_NUM_ROWS_NOT_BOUND", {}};
    if (num_rows() < 1) return {TypeCheckResult::Kind::DataTypeMismatch, "VALUE_OUT_OF_RANGE", {{"exprName", "`n`"}, {"valueRange", "(0, 2147483647]"}, {"currentValue", std::to_string(num_rows())}}};
    const auto fields = element_schema_annotations()->fields();
    for (size_t i = 1; i < children_.size(); ++i) {
        const auto column = (i - 1) % fields.size(); const auto &field = fields[column];
        if (!(AnnotatedType(children_[i]->data_type(), children_[i]->type_annotations()) == AnnotatedType(field.data_type, field.type_annotations)))
            return {TypeCheckResult::Kind::DataTypeMismatch, "STACK_COLUMN_DIFF_TYPES", {{"columnIndex", std::to_string(column)}, {"leftParamIndex", std::to_string(column + 1)}, {"leftType", field.data_type.ToString()}, {"rightParamIndex", std::to_string(i)}, {"rightType", children_[i]->data_type().ToString()}}};
    }
    return {};
}
TypeAnnotationsPtr Stack::element_schema_annotations() const {
    const auto fields = num_fields(); std::vector<StructField> schema;
    for (int32_t i = 0; i < fields && static_cast<size_t>(i + 1) < children_.size(); ++i) { const auto &e = children_[i + 1]; schema.push_back({"col" + std::to_string(i), e->data_type(), true, {}, e->type_annotations()}); }
    return fields_schema(std::move(schema));
}
d::LogicalType Stack::element_schema() const { return element_schema_annotations()->data_type(); }
std::shared_ptr<const Stack> Stack::with_native_binding(NativeStackBinding binding) const { auto result = std::make_shared<Stack>(children_, std::move(binding)); result->copy_tags_from(*this); return result; }
Expression::Ptr Stack::copy_with_children(Children children) const { return std::make_shared<Stack>(std::move(children), binding_); }
bool Stack::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const Stack &>(expression); if (bool(binding_) != bool(other.binding_)) return false;
    return !binding_ || (binding_->num_rows == other.binding_->num_rows && bool(binding_->row_expression) == bool(other.binding_->row_expression) && (!binding_->row_expression || binding_->row_expression->fast_equals(*other.binding_->row_expression)));
}
size_t Stack::parameter_hash() const { return binding_ ? std::hash<int32_t>{}(binding_->num_rows) ^ (binding_->row_expression ? binding_->row_expression->hash_code() : 0) ^ 1 : 0; }
std::string Stack::arg_string(size_t max_fields) const { std::string result; for (size_t i = 0; i < children_.size() && i < max_fields; ++i) { if (i) result += ", "; result += children_[i]->simple_string(max_fields); } return result; }
Stack::JsonFields Stack::json_fields() const { return {{"nativeNumRows", binding_ ? std::to_string(binding_->num_rows) : "null"}}; }
} // namespace cspark::catalyst
