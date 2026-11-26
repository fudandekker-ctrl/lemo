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
#pragma once
#include "lemo/catalyst/catalog/user_defined_function.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include <variant>
namespace lemo::catalyst {
class ParserInterface;
class LogicalPlan;
class SQLFunction final : public UserDefinedFunction {
public:
    using ReturnType = std::variant<AnnotatedType,PlanSchema>;
    SQLFunction(FunctionIdentifier name,std::optional<PlanSchema> input_param,ReturnType return_type,
        std::optional<std::string> expr_text,std::optional<std::string> query_text,std::optional<std::string> comment,
        std::optional<bool> deterministic,std::optional<bool> contains_sql,bool is_table_func,
        std::map<std::string,std::string> properties,std::optional<std::string> owner,int64_t create_time_ms);
    const FunctionIdentifier &name() const override { return name_; }
    const auto &input_param() const { return input_param_; }
    const ReturnType &return_type() const { return return_type_; }
    const auto &expr_text() const { return expr_text_; }
    const auto &query_text() const { return query_text_; }
    const auto &comment() const { return comment_; }
    const auto &deterministic() const { return deterministic_; }
    const auto &contains_sql() const { return contains_sql_; }
    bool is_table_func() const { return is_table_func_; }
    const std::map<std::string,std::string> &properties() const override { return properties_; }
    const std::optional<std::string> &owner() const override { return owner_; }
    int64_t create_time_ms() const override { return create_time_ms_; }
    RoutineLanguage language() const override { return RoutineLanguage::SQL; }
    const AnnotatedType &get_scalar_func_return_type() const;
    const PlanSchema &get_table_func_return_cols() const;
    std::pair<std::optional<Expression::Ptr>,std::optional<execution::PlanningBorrow<const LogicalPlan>>>
        get_expression_and_query(ParserInterface &,bool is_table_func) const;
    std::shared_ptr<const CatalogFunction> to_catalog_function() const override;
    execution::PlanningBorrow<const ExpressionInfo> to_expression_info() const override;
    std::shared_ptr<const CatalogFunction> to_catalog_function(const RoutineTypeRenderer &) const override;
    execution::PlanningBorrow<const ExpressionInfo> to_expression_info(const RoutineTypeRenderer &) const override;
    static SQLFunction from_catalog_function(const CatalogFunction &, ParserInterface &);
    static Expression::Ptr parse_default(const std::string &, ParserInterface &);
    static std::optional<ReturnType> parse_return_type_text(const std::string &, bool, ParserInterface &);
    static bool is_sql_function(const std::string &);
    static std::map<std::string,std::string> catalog_and_namespace_to_props(const std::string &, const std::vector<std::string> &);
    static std::map<std::string,std::string> referred_temp_names_to_props(const std::vector<std::vector<std::string>> &,
        const std::vector<std::string> &, const std::vector<std::vector<std::string>> &);
    bool operator==(const SQLFunction &) const;
    size_t hash_code() const;
private:
    std::map<std::string,std::string> sql_function_to_props(const RoutineTypeRenderer &) const;
    std::map<std::string,std::string> function_metadata_to_props() const;
    const FunctionIdentifier name_;
    const std::optional<PlanSchema> input_param_;
    const ReturnType return_type_;
    const std::optional<std::string> expr_text_,query_text_,comment_;
    const std::optional<bool> deterministic_,contains_sql_;
    const bool is_table_func_;
    const std::map<std::string,std::string> properties_;
    const std::optional<std::string> owner_;
    const int64_t create_time_ms_;
};
} // namespace lemo::catalyst
