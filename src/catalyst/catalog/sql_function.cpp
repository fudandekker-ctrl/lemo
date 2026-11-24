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
#include "cspark/catalyst/catalog/sql_function.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
SQLFunction::SQLFunction(FunctionIdentifier name,std::optional<PlanSchema> input_param,ReturnType return_type,
    std::optional<std::string> expr_text,std::optional<std::string> query_text,std::optional<std::string> comment,
    std::optional<bool> deterministic,std::optional<bool> contains_sql,bool is_table_func,
    std::map<std::string,std::string> properties,std::optional<std::string> owner,int64_t create_time_ms)
    : name_(std::move(name)),input_param_(std::move(input_param)),return_type_(std::move(return_type)),
      expr_text_(std::move(expr_text)),query_text_(std::move(query_text)),comment_(std::move(comment)),
      deterministic_(deterministic),contains_sql_(contains_sql),is_table_func_(is_table_func),
      properties_(std::move(properties)),owner_(std::move(owner)),create_time_ms_(create_time_ms) {
    if (!expr_text_ && !query_text_) throw std::invalid_argument("SQLFunction requires expression or query text");
    if (is_table_func_ != std::holds_alternative<PlanSchema>(return_type_)) throw std::invalid_argument("SQLFunction return type kind does not match table/scalar flag");
}
const AnnotatedType &SQLFunction::get_scalar_func_return_type() const {
    if (const auto type=std::get_if<AnnotatedType>(&return_type_)) return *type;
    throw CatalystInternalError("This function is a table function, not a scalar function.",CurrentOrigin::get());
}
const PlanSchema &SQLFunction::get_table_func_return_cols() const {
    if (const auto type=std::get_if<PlanSchema>(&return_type_)) return *type;
    throw CatalystInternalError("This function is a scalar function, not a table function.",CurrentOrigin::get());
}
std::pair<std::optional<Expression::Ptr>,std::optional<execution::PlanningBorrow<const LogicalPlan>>>
SQLFunction::get_expression_and_query(ParserInterface &,bool) const { throw std::logic_error("SQLFunction parsing requires the PG adapter"); }
std::shared_ptr<const CatalogFunction> SQLFunction::to_catalog_function() const { throw std::logic_error("SQLFunction catalog persistence is not supported"); }
execution::PlanningBorrow<const ExpressionInfo> SQLFunction::to_expression_info() const { throw std::logic_error("SQLFunction catalog property encoding is not supported"); }
bool SQLFunction::operator==(const SQLFunction &o) const {
    if (!(name_==o.name_) || input_param_.has_value()!=o.input_param_.has_value() || return_type_.index()!=o.return_type_.index()) return false;
    if (input_param_ && input_param_->fields!=o.input_param_->fields) return false;
    if (const auto type=std::get_if<AnnotatedType>(&return_type_)) { if (!(*type==std::get<AnnotatedType>(o.return_type_))) return false; }
    else if (std::get<PlanSchema>(return_type_).fields!=std::get<PlanSchema>(o.return_type_).fields) return false;
    return expr_text_==o.expr_text_ && query_text_==o.query_text_ && comment_==o.comment_ && deterministic_==o.deterministic_ &&
        contains_sql_==o.contains_sql_ && is_table_func_==o.is_table_func_ && properties_==o.properties_ && owner_==o.owner_ && create_time_ms_==o.create_time_ms_;
}
size_t SQLFunction::hash_code() const {
    size_t h=0;
    auto mix=[&](size_t value){h^=value+size_t{0x9e3779b9}+(h<<6)+(h>>2);};
    auto string=[&](const std::string &s){mix(std::hash<std::string>{}(s));};
    auto optional_string=[&](const std::optional<std::string> &s){mix(s.has_value());if(s)string(*s);};
    string(name_.func_name);optional_string(name_.database);optional_string(name_.catalog);
    mix(input_param_.has_value());if(input_param_)for(const auto &f:input_param_->fields)mix(f.hash_code());
    mix(return_type_.index());
    if (const auto type=std::get_if<AnnotatedType>(&return_type_)) {mix(type->native_type.Hash());mix(type_annotations_hash(type->annotations));}
    else for(const auto &f:std::get<PlanSchema>(return_type_).fields)mix(f.hash_code());
    optional_string(expr_text_);optional_string(query_text_);optional_string(comment_);optional_string(owner_);
    mix(deterministic_?(*deterministic_?2:1):0);mix(contains_sql_?(*contains_sql_?2:1):0);mix(is_table_func_);mix(static_cast<size_t>(create_time_ms_));
    for(const auto &p:properties_){string(p.first);string(p.second);}return h;
}
} // namespace cspark::catalyst
