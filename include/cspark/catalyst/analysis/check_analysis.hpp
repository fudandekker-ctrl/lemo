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
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/analysis/validate_subquery_expression.hpp"
#include "cspark/catalyst/expressions/expr_utils.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"
#include <exception>
#include <functional>
#include <optional>
#include <type_traits>
namespace cspark::catalyst {
class CatalogManager;
class PreemptedError {
public:
    template<class Error> void set(Error error, std::optional<int> priority = {}) {
        static_assert(std::is_base_of_v<AnalysisException, Error> || std::is_base_of_v<CatalystInternalError, Error>,
                      "preempted errors must retain a structured Spark error identity");
        const auto calculated = priority.value_or(error.condition.compare(0, 14, "INTERNAL_ERROR") == 0 ? 1 : 2);
        if (!error_ || calculated > priority_) {
            error_ = std::make_exception_ptr(std::move(error));
            priority_ = calculated;
        }
    }
    std::exception_ptr get_error_opt() const { return error_; }
    void clear() { error_ = {}; }
private:
    std::exception_ptr error_;
    int priority_ = 0;
};
class UnsupportedAnalysisPath : public std::runtime_error {
public:
    explicit UnsupportedAnalysisPath(std::string feature)
        : std::runtime_error("Unsupported analysis path: " + feature), feature_(std::move(feature)) {}
    const std::string &feature() const { return feature_; }
private:
    const std::string feature_;
};
struct CheckAnalysisSettings {
    // Query-scoped native capabilities. An absent dependency rejects its path;
    // there is no second Catalyst type system or constant evaluator.
    ExprUtils::GroupingTypeCheck grouping_type_check;
    ExprUtils::GroupingTypeCheck ordering_type_check;
    std::function<bool(const duckdb::LogicalType &, const duckdb::LogicalType &, bool is_union)> set_operation_types_compatible;
    ConstantEvaluator constant_evaluator;
    AttributeSeq::Resolver name_comparator;
};
// CheckAnalysis.scala's ordered validation and successful-analysis lifecycle.
class CheckAnalysis {
public:
    explicit CheckAnalysis(SubqueryValidationSettings settings = {}, CheckAnalysisSettings checks = {})
        : subquery_settings_(std::move(settings)), checks_(std::move(checks)) {}
    CheckAnalysis(const CheckAnalysis &) = delete;
    CheckAnalysis &operator=(const CheckAnalysis &) = delete;
    virtual ~CheckAnalysis() = default;
    using ExtendedCheck = std::function<void(const LogicalPlan::Ptr &)>;
    virtual std::vector<ExtendedCheck> extended_check_rules() const { return {}; }
    virtual void check_analysis(const LogicalPlan::Ptr &) const;
    virtual void check_analysis0(const LogicalPlan::Ptr &) const;
    void check_subquery_expression(const LogicalPlan::Ptr &, const std::shared_ptr<const SubqueryExpression<LogicalPlan>> &) const;
    mutable PreemptedError preempted_error;
    inline static const TreeNodeTag<bool> data_type_mismatch_error{"dataTypeMismatchError"};
    inline static const TreeNodeTag<bool> invalid_format_error{"invalidFormatError"};
protected:
    virtual const std::shared_ptr<CatalogManager> &catalog_manager() const {
        throw UnsupportedAnalysisPath("CheckAnalysis CatalogManager unavailable");
    }
    virtual bool is_view(const std::vector<std::string> &) const = 0;
    void check_trailing_comma_in_select(const LogicalPlan::Ptr &, bool star_removed = false) const;
private:
    void check_limit_like_clause(const std::string &, const Expression::Ptr &) const;
    duckdb::Value evaluate_constant(const Expression::Ptr &) const;
    void fail_type_check(const Expression::Ptr &, const TypeCheckResult &) const;
    static Expression::Children get_all_expressions(const LogicalPlan::Ptr &);
    static void check_collected_metrics(const LogicalPlan::Ptr &);
    const SubqueryValidationSettings subquery_settings_;
    const CheckAnalysisSettings checks_;
};
} // namespace cspark::catalyst
