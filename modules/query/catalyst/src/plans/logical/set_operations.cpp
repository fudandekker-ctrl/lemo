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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/set_operation_type_comparison.hpp"
#include "lemo/sql/internal/sql_api_conf.hpp"
#include <duckdb/common/identifier.hpp>
namespace lemo::catalyst {
bool SetOperation::resolved()const{
    auto &cached=set_fields_.get<0>();
    if(!cached){const auto compute=[&](){if(!children_resolved())return false;const auto l=left()->output(),r=right()->output();if(l.size()!=r.size())return false;for(size_t i=0;i<l.size();++i)if(!set_operation_description::same_type(l[i]->data_type(), l[i]->type_annotations(), r[i]->data_type(), r[i]->type_annotations(), [sensitive = sql::internal::SqlApiConf::get()->case_sensitive_analysis()](const std::string &a, const std::string &b) { return sensitive ? a == b : duckdb::Identifier(a) == duckdb::Identifier(b); }))return false;return duplicate_resolved();};cached.emplace(compute());}
    return *cached;
}
ExpressionSet SetOperation::right_constraints(const ConstraintOptions&o)const{
    auto access=CurrentAccess::get();const auto l=left()->output(),r=right()->output();if(l.size()!=r.size())throw std::invalid_argument("SetOperation constraint output arity");
    AttributeMap<AttributePtr>::Entries entries;for(size_t i=0;i<r.size();++i)entries.emplace_back(r[i],l[i]);const AttributeMap<AttributePtr>mapping(std::move(entries));
    return right()->constraints(o).map([&](const Expression::Ptr&e){return e->transform([&](const Expression::Ptr&node)->std::optional<Expression::Ptr>{
        if(const auto a=access.cast<const Attribute>(node)){auto value=mapping.get(*a);if(!value)throw std::out_of_range("SetOperation right constraint attribute missing from output");return *value;}return {};
    });});
}
LogicalPlan::Attributes Intersect::compute_output()const{
    const auto l=left()->output(),r=right()->output();Attributes result;
    for(size_t i=0;i<std::min(l.size(),r.size());++i)result.push_back(l[i]->with_nullability(l[i]->nullable()&&r[i]->nullable()));return result;
}
LogicalPlan::Attributes Intersect::output()const{
    if(!options().use_lazy_output())return compute_output();auto access=CurrentAccess::get();auto &cached=fields_.get<2>();
    if(!cached){const auto attrs=compute_output();StoredOutput stored;stored.reserve(attrs.size());for(const auto &a:attrs)stored.push_back(access.member(a));cached.emplace(std::move(stored));}
    return FieldRead<StoredOutput>::read(access,*cached);
}
std::optional<int64_t> Intersect::max_rows()const{auto l=left()->max_rows();if(!l)return {};auto r=right()->max_rows();return r?std::optional<int64_t>(std::min(*l,*r)):std::nullopt;}
LogicalPlan::Ptr Intersect::copy_with_expressions(Expressions e)const{if(!e.empty())throw std::invalid_argument("Intersect has no expressions");auto access=CurrentAccess::get();return NodeFactory<Intersect>::make(access,left(),right(),is_all(),options());}
LogicalPlan::Attributes Except::output()const{
    if(!options().use_lazy_output())return left()->output();auto access=CurrentAccess::get();auto &cached=fields_.get<2>();
    if(!cached){const auto attrs=left()->output();StoredOutput stored;stored.reserve(attrs.size());for(const auto &a:attrs)stored.push_back(access.member(a));cached.emplace(std::move(stored));}
    return FieldRead<StoredOutput>::read(access,*cached);
}
LogicalPlan::Ptr Except::copy_with_expressions(Expressions e)const{if(!e.empty())throw std::invalid_argument("Except has no expressions");auto access=CurrentAccess::get();return NodeFactory<Except>::make(access,left(),right(),is_all(),options());}
} // namespace lemo::catalyst
