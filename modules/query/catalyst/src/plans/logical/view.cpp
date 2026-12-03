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
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/plans/logical/catalog_metadata_description.hpp"
namespace lemo::catalyst {
namespace {
// Source compares DataType equality, not the presence of a native annotation
// container. Missing annotations supply the existing conservative defaults;
// actual nested nullability, field names and metadata must still agree.
bool same_view_data_type(const duckdb::LogicalType &left, const TypeAnnotationsPtr &a,
        const duckdb::LogicalType &right, const TypeAnnotationsPtr &b) {
    if (!left.EqualsIncludingCollation(right)) return false;
    if (duckdb::StructType::IsStruct(left)) {
        const auto l = a ? a : TypeAnnotations::native_empty(left);
        const auto r = b ? b : TypeAnnotations::native_empty(right);
        if (l->fields().size() != r->fields().size()) return false;
        for (size_t i = 0; i < l->fields().size(); ++i) {
            const auto &x = l->fields()[i], &y = r->fields()[i];
            if (x.name != y.name || x.nullable != y.nullable || x.metadata != y.metadata ||
                    !same_view_data_type(x.data_type, x.type_annotations, y.data_type, y.type_annotations)) return false;
        }
    } else if (left.id() == duckdb::LogicalTypeId::LIST || left.id() == duckdb::LogicalTypeId::ARRAY || left.id() == duckdb::LogicalTypeId::MAP) {
        const auto l = a ? a : TypeAnnotations::native_empty(left);
        const auto r = b ? b : TypeAnnotations::native_empty(right);
        if (l->contains_null() != r->contains_null()) return false;
        const auto child_type = [](const duckdb::LogicalType &type, size_t index) -> const duckdb::LogicalType & {
            if (type.id() == duckdb::LogicalTypeId::MAP)
                return index == 0 ? duckdb::MapType::KeyType(type) : duckdb::MapType::ValueType(type);
            return type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
        };
        for (size_t i = 0; i < l->children().size(); ++i)
            if (!same_view_data_type(child_type(left, i), l->children()[i], child_type(right, i), r->children()[i])) return false;
    }
    return true;
}
}
View::GCArgs View::prepare(PlanningOwnerAccess &access, CatalogTable desc, bool temporary, Ptr body) {
    Children raw_children{body};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (temporary && desc.properties.count(CatalogTable::view_storing_analyzed_plan) && !body->resolved())
        throw std::invalid_argument("temporary view storing analyzed plan requires resolved child");
    return {std::move(origin), std::move(children), {qualify_native(std::move(desc)), temporary}};
}
View::View(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr View::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<View>::make(access, desc(), is_temp_view(), children.at(0));
}
LogicalPlan::Ptr View::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("View has no expression fields");
    auto access = CurrentAccess::get();
    return NodeFactory<View>::make(access, desc(), is_temp_view(), child());
}
LogicalPlan::Ptr View::do_canonicalize() const {
    auto access = CurrentAccess::get();
    if (const auto p = access.cast<const Project>(child()); p && p->resolved()) {
        const auto output = p->child()->output();
        bool removable = p->output().size() == output.size();
        for (size_t i = 0; removable && i < p->project_list().size(); ++i) {
            const auto alias = access.cast<const Alias>(p->project_list()[i]);
            const auto cast = alias ? access.cast<const Cast>(alias->child()) : PlanningBorrow<const Cast>{};
            const auto attr = cast ? access.cast<const AttributeReference>(cast->child()) : PlanningBorrow<const AttributeReference>{};
            removable = attr && same_view_data_type(attr->data_type(),attr->type_annotations(),cast->data_type(),cast->type_annotations()) &&
                attr->name() == alias->name() && output[i]->semantic_equals(*attr);
        }
        if (removable) return p->child()->canonicalized();
    }
    return child()->canonicalized();
}
std::string View::simple_string(int32_t max_fields) const {
    const auto attributes = output();
    const auto count = std::min(attributes.size(), diagnostic_field_count(max_fields));
    std::string text = "View (" + desc().identifier.to_string() + ", [";
    for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += attributes[i]->simple_string(max_fields); }
    if (count < attributes.size()) {
        if (count) text += ", ";
        text += "... " + std::to_string(attributes.size() - count) + " more fields";
    }
    return text + "])";
}
std::string View::code_arguments() const {
    return "CatalogTable(" + catalog_metadata_description::table(desc()) + ")," +
        (is_temp_view() ? "true" : "false") + ',' + child()->as_code();
}
View::JsonFields View::json_fields() const {
    return {{"desc", catalog_metadata_description::table(desc())}, {"isTempView", is_temp_view() ? "true" : "false"},
        {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
