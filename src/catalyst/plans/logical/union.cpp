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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>

namespace cspark::catalyst {
namespace {
// StructType.unionLikeMerge's annotation half. Native computational types
// must already be aligned. Field names/metadata come from the left by position;
// nested nullable/containsNull flags are ORed, never copied from one side.
TypeAnnotationsPtr union_annotations(const std::vector<AnnotatedType> &inputs) {
    const auto &first = inputs.at(0);
    if (!first.annotations) return {};
    const auto &type = first.native_type;
    if (duckdb::StructType::IsStruct(type)) {
        auto fields = first.annotations->fields();
        for (size_t i = 0; i < fields.size(); ++i) {
            std::vector<AnnotatedType> nested;
            for (const auto &input : inputs) {
                fields[i].nullable = fields[i].nullable || !input.annotations || input.annotations->fields().at(i).nullable;
                nested.emplace_back(duckdb::StructType::GetChildType(input.native_type, i), input.annotations ? input.annotations->fields().at(i).type_annotations : TypeAnnotationsPtr{});
            }
            fields[i].type_annotations = union_annotations(nested);
        }
        return TypeAnnotations::struct_type(type, std::move(fields));
    }
    const bool array = type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY;
    if (array || type.id() == duckdb::LogicalTypeId::MAP) {
        bool nullable = false;
        const size_t width = array ? 1 : 2;
        std::vector<TypeAnnotationsPtr> children;
        for (size_t i = 0; i < width; ++i) {
            std::vector<AnnotatedType> nested;
            for (const auto &input : inputs) {
                nullable = nullable || !input.annotations || *input.annotations->contains_null();
                const auto &native = input.native_type;
                const auto child = array ? (native.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(native) : duckdb::ArrayType::GetChildType(native)) :
                    (i == 0 ? duckdb::MapType::KeyType(native) : duckdb::MapType::ValueType(native));
                nested.emplace_back(child, input.annotations ? input.annotations->children().at(i) : TypeAnnotationsPtr{});
            }
            children.push_back(union_annotations(nested));
        }
        return array ? TypeAnnotations::collection(type, nullable, children[0]) : TypeAnnotations::map(type, nullable, children[0], children[1]);
    }
    return first.annotations;
}
ExpressionSet rewrite_constraints(const LogicalPlan::Attributes &reference,const LogicalPlan::Attributes &original,
    const ExpressionSet &constraints) {
    if (reference.size()!=original.size()) throw std::invalid_argument("Union constraint output arity");
    AttributeMap<AttributePtr>::Entries entries;
    for (size_t i=0;i<original.size();++i) entries.emplace_back(original[i],reference[i]);
    const AttributeMap<AttributePtr> mapping(std::move(entries));
    return constraints.map([&](const Expression::Ptr &expression) {
        return expression->transform([&](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
            if (const auto *attribute=dynamic_cast<const Attribute *>(node.get())) {
                auto replacement=mapping.get(*attribute);
                if (!replacement) throw std::out_of_range("Union constraint attribute missing from child output");
                return *replacement;
            }
            return {};
        });
    });
}
AttributeMap<Expression::Children> group_single_reference(const ExpressionSet &constraints) {
    AttributeMap<Expression::Children> result;
    for (const auto &expression:constraints.iterator()) {
        const auto references=expression->references();
        if (references.size()!=1) continue;
        const auto attribute=references.iterator().front();
        auto group=result.get(*attribute).value_or(Expression::Children{});
        group.push_back(expression);
        result=result.added(attribute,std::move(group));
    }
    return result;
}
Expression::Ptr conjunction(const Expression::Children &expressions) {
    auto result=expressions.at(0);
    for (size_t i=1;i<expressions.size();++i) result=std::make_shared<And>(result,expressions[i]);
    return result;
}
ExpressionSet merge_constraints(const ExpressionSet &a,const ExpressionSet &b) {
    auto common=a.filter([&](const Expression::Ptr &expression){return b.contains(expression);});
    const auto other_a=group_single_reference(a.difference(common.iterator()));
    const auto other_b=group_single_reference(b.difference(common.iterator()));
    for (const auto &entry:other_a.iterator()) {
        if (const auto right=other_b.get(*entry.first))
            common=common.added(std::make_shared<Or>(conjunction(entry.second),conjunction(*right)));
    }
    return common;
}
template<class Bound> std::optional<int64_t> sum_bounds(const LogicalPlan::Children &children,Bound bound) {
    BigInt sum=0;
    for (const auto &child:children) {
        const auto value=bound(*child);
        if (!value) return {};
        sum+=*value;
        if (sum<std::numeric_limits<int64_t>::min() || sum>std::numeric_limits<int64_t>::max()) return {};
    }
    return sum.convert_to<int64_t>();
}
}
UnionBase::UnionBase(Children children,SetOperationOptions options)
    : children_(std::move(children)),options_(options) {
    for (const auto &child:children_) if (!child) throw std::invalid_argument("Union child is missing");
}
LogicalPlan::Attributes Union::merge_child_outputs(const std::vector<Attributes> &outputs) {
    if (outputs.empty()) return {};
    const auto &first=outputs.front();
    for (const auto &output:outputs) if (output.size()!=first.size()) throw std::invalid_argument("Union output arity mismatch");
    Attributes result;result.reserve(first.size());
    for (size_t i=0;i<first.size();++i) {
        bool nullable=false;
        for (const auto &output:outputs) {
            // Spark unionLikeMerge merges nested nullability. Native LogicalType
            // carries no such annotation; all actual type changes require the
            // native Analyzer coercion boundary, never a second C++ type table.
            if (!first[i]->data_type().EqualsIncludingCollation(output[i]->data_type()))
                throw std::invalid_argument("Union output requires explicitly aligned native types");
            nullable|=output[i]->nullable();
        }
        std::vector<AnnotatedType> annotations;
        for (const auto &output : outputs) annotations.emplace_back(output[i]->data_type(), output[i]->type_annotations());
        auto merged = union_annotations(annotations);
        if (same_type_annotations(merged, first[i]->type_annotations())) result.push_back(first[i]->with_nullability(nullable));
        else result.push_back(std::make_shared<AttributeReference>(first[i]->name(), first[i]->data_type(), nullable,
            first[i]->metadata(), first[i]->expr_id(), first[i]->qualifier(), std::move(merged)));
    }
    return result;
}
LogicalPlan::Attributes UnionBase::output() const {
    auto compute=[&] {
        std::vector<Attributes> outputs;
        for (const auto &child:children()) outputs.push_back(child->output());
        return Union::merge_child_outputs(outputs);
    };
    if (!options_.lazy_output) return compute();
    std::call_once(output_once_,[&]{output_=compute();});return output_;
}
ExpressionSet UnionBase::compute_valid_constraints(const ConstraintOptions &options) const {
    if (children().empty()) throw std::logic_error("Union constraints require a nonempty child sequence");
    const auto reference=children().front()->output();
    auto result=rewrite_constraints(reference,reference,children().front()->constraints(options));
    for (size_t i=1;i<children().size();++i)
        result=merge_constraints(result,rewrite_constraints(reference,children()[i]->output(),children()[i]->constraints(options)));
    return result;
}
Union::Union(Children children,bool by_name,bool allow_missing_col,SetOperationOptions options)
    : UnionBase(std::move(children),options),by_name_(by_name),allow_missing_col_(allow_missing_col) {
    if (allow_missing_col_ && !by_name_) throw std::invalid_argument("allowMissingCol can be true only if byName is true");
}
bool Union::resolved() const {
    std::call_once(resolved_once_,[&] {
        if (children().size()<=1 || by_name_ || allow_missing_col_ || !children_resolved()) return;
        const auto first=children().front()->output();
        for (size_t i=1;i<children().size();++i) {
            const auto output=children()[i]->output();
            if (output.size()!=first.size()) return;
            for (size_t j=0;j<first.size();++j)
                if (!first[j]->data_type().EqualsIncludingCollation(output[j]->data_type())) return;
        }
        resolved_=true;
    });return resolved_;
}
bool Union::duplicate_resolved() const {
    size_t total=0;std::vector<AttributeSet> sets;
    for (const auto &child:children()) {auto set=child->output_set();total+=set.size();sets.push_back(std::move(set));}
    return total==AttributeSet::from_attribute_sets(sets).size();
}
std::optional<int64_t> Union::max_rows() const {return sum_bounds(children(),[](const LogicalPlan &child){return child.max_rows();});}
std::optional<int64_t> Union::max_rows_per_partition() const {return sum_bounds(children(),[](const LogicalPlan &child){return child.max_rows_per_partition();});}
LogicalPlan::Ptr Union::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Union has no expression arguments");
    return copy_with_children(children());
}
bool Union::same_parameters(const LogicalPlan &other) const {
    const auto &u=static_cast<const Union &>(other);
    return by_name_==u.by_name_ && allow_missing_col_==u.allow_missing_col_;
}
std::string Union::arg_string(size_t) const {return std::string(by_name_?"true":"false")+", "+(allow_missing_col_?"true":"false");}
std::string Union::code_arguments() const {
    std::string result="{";
    for (const auto &child:children()) {if (result.size()>1) result+=',';result+=child->as_code();}
    return result+"},"+(by_name_?"true":"false")+','+(allow_missing_col_?"true":"false");
}
AnyTreeNode::JsonFields Union::json_fields() const {return {{"byName",by_name_?"true":"false"},{"allowMissingCol",allow_missing_col_?"true":"false"}};}
} // namespace cspark::catalyst
