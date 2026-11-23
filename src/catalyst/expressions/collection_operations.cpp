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
#include "cspark/catalyst/expressions/collection_operations.hpp"
namespace cspark::catalyst {
namespace {
duckdb::LogicalType map_part_type(const Expression::Ptr &child, bool keys) {
    const auto type = child->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP) throw std::invalid_argument("MapKeys/MapValues requires MAP input");
    return duckdb::LogicalType::LIST(keys ? duckdb::MapType::KeyType(type) : duckdb::MapType::ValueType(type));
}
TypeAnnotationsPtr map_part_annotations(const Expression::Ptr &child, const duckdb::LogicalType &result, size_t ordinal) {
    const auto annotations = child->type_annotations();
    // Source ArrayType(keyType/valueType) uses its default containsNull=true,
    // independently of MAP key validity or valueContainsNull proofs.
    return TypeAnnotations::collection(result, true, annotations ? annotations->children().at(ordinal) : TypeAnnotationsPtr{});
}
}
duckdb::LogicalType MapKeys::data_type() const { return map_part_type(child(), true); }
duckdb::LogicalType MapValues::data_type() const { return map_part_type(child(), false); }
TypeAnnotationsPtr MapKeys::type_annotations() const { return map_part_annotations(child(), data_type(), 0); }
TypeAnnotationsPtr MapValues::type_annotations() const { return map_part_annotations(child(), data_type(), 1); }
Concat::Concat(Children children,Definition function):children_(std::move(children)),function_(std::move(function)) {
    for(const auto &child:children_)if(!child)throw std::invalid_argument("null Concat child");
}
bool Concat::binding_matches_input() const {
    if(!function_ || !children_resolved())return false;
    const auto arguments=function_->input_types();
    if(arguments.size()!=children_.size())return false;
    for(size_t i=0;i<children_.size();++i)if(!(arguments[i]==AnnotatedType{children_[i]->data_type(),children_[i]->type_annotations()}))return false;
    return true;
}
duckdb::LogicalType Concat::data_type() const {
    if(function_)return function_->result_type().native_type;
    return children_.empty()?duckdb::LogicalType::VARCHAR:ComplexTypeMergingExpression<>::data_type();
}
TypeAnnotationsPtr Concat::type_annotations() const {
    if(function_)return function_->result_type().annotations;
    return children_.empty()?TypeAnnotationsPtr{}:ComplexTypeMergingExpression<>::type_annotations();
}
TypeCheckResult Concat::check_input_data_types() const {
    for(size_t i=0;i<children_.size();++i){
        const auto type=children_[i]->data_type();const auto id=type.id();
        if(id!=duckdb::LogicalTypeId::VARCHAR&&id!=duckdb::LogicalTypeId::BLOB&&id!=duckdb::LogicalTypeId::LIST&&id!=duckdb::LogicalTypeId::ARRAY)
            return {TypeCheckResult::Kind::Failure,"Concat requires string, binary or array input at position "+std::to_string(i+1),{}};
        if(i&&!type.EqualsIncludingCollation(children_[0]->data_type()))return {TypeCheckResult::Kind::Failure,"Concat requires identically typed prepared inputs",{}};
    }
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"Concat requires native binding for current inputs",{}};
    return {};
}
bool Concat::nullable() const {
    if(!binding_matches_input())return true;
    if(function_->propagates_any_null())return std::any_of(children_.begin(),children_.end(),[](const auto &child){return child->nullable();});
    return function_->result_nullable();
}
bool Concat::deterministic() const { return binding_matches_input()&&function_->deterministic()&&Expression::deterministic(); }
bool Concat::foldable() const { return deterministic()&&std::all_of(children_.begin(),children_.end(),[](const auto &child){return child->foldable();}); }
bool Concat::throwable() const { return !binding_matches_input()||function_->throwable()||Expression::throwable(); }
bool Concat::same_parameters(const Expression &other) const {
    const auto &concat=static_cast<const Concat &>(other);
    return bool(function_)==bool(concat.function_)&&(!function_||function_->equals(*concat.function_));
}
std::string Concat::arg_string(size_t fields) const {std::string text;for(const auto &child:children_){if(!text.empty())text+=", ";text+=child->simple_string(fields);}return text;}
std::string Concat::code_arguments() const {std::string text="Seq(";for(size_t i=0;i<children_.size();++i){if(i)text+=',';text+=children_[i]->as_code();}return text+')';}
AnyTreeNode::JsonFields Concat::json_fields() const {std::string json="[";for(size_t i=0;i<children_.size();++i){if(i)json+=',';json+=children_[i]->to_json();}return {{"children",json+']'},{"nativeBound",binding_matches_input()?"true":"false"}};}
} // namespace cspark::catalyst
