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
#include "lemo/catalyst/function_identifier.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
namespace lemo::catalyst {
// Only the explicitly ported fixed source factories are defined here.
class GroupingID;
struct TableIdentifier;
class QueryCompilationErrors {
public:
    static AnalysisException view_depth_exceeds_max_resolution_depth_error(const TableIdentifier &, int32_t, const LogicalPlan &);
    static AnalysisException num_columns_mismatch(const std::string &, size_t expected, size_t invalid_ordinal,
        size_t actual, const Origin &);
    static AnalysisException incompatible_column_type_error(const std::string &, size_t column_ordinal, size_t table_ordinal,
        const duckdb::LogicalType &, const duckdb::LogicalType &, const std::string &hint, const Origin &);
    static AnalysisException ordinal_out_of_bounds_error(int32_t, const LogicalPlan::Attributes &);
    static AnalysisException incompatible_view_schema_change_error(const std::string &, const std::string &, int32_t,
        const LogicalPlan::Attributes &, const std::optional<std::string> &);
    static AnalysisException cannot_resolve_data_frame_column(const Expression &);
    static AnalysisException ambiguous_column_references(const Expression &);
    static AnalysisException cannot_assign_event_time_column();
    static AnalysisException up_cast_failure_error(const std::string &, const Expression &, const duckdb::LogicalType &, const std::vector<std::string> &);
    static AnalysisException table_valued_arguments_not_yet_implemented_for_sql_functions(const std::string &action,const std::string &name) {
        return {"TABLE_VALUED_ARGUMENTS_NOT_YET_IMPLEMENTED_FOR_SQL_FUNCTIONS","0A000",{{"action",action},{"functionName",name}},
            CurrentOrigin::get(),"TABLE arguments are not implemented for SQL functions"};
    }

    static AnalysisException alias_number_not_match_column_number_error(size_t, size_t, const Origin &);
    static AnalysisException grouping_id_mismatch_error(const GroupingID &, const Expression::Children &);
    static AnalysisException grouping_col_invalid_error(const Expression &, const Expression::Children &);
    static AnalysisException grouping_size_too_large_error(size_t);
    static AnalysisException select_expr_not_in_group_by_error(const Expression &, const std::vector<PlanningBorrow<const Alias>> &);
    static AnalysisException grouping_must_with_grouping_sets_or_cube_or_rollup_error();
    static AnalysisException order_by_position_range_error(int32_t index, size_t size, const Origin &);
    static AnalysisException group_by_position_range_error(int32_t index, size_t size);
    static AnalysisException group_by_position_refers_to_aggregate_function_error(int32_t index, const Expression &);
    static AnalysisException unresolved_using_col_for_join_error(const std::string &, const std::vector<std::string> &, const std::string &);
    static AnalysisException window_aggregate_function_with_filter_not_supported_error();
    static AnalysisException window_function_inside_aggregate_function_not_allowed_error();
    static AnalysisException expression_without_window_expression_error(const Expression &);
    static AnalysisException expression_with_multi_window_expressions_error(const Expression &, const Expression::Children &);
    static AnalysisException window_function_not_allowed_error(const std::string &);
    static AnalysisException lateral_column_alias_in_agg_with_window_and_having_unsupported_error(const std::vector<std::string> &);
    static AnalysisException cannot_specify_window_frame_error(const std::string &);
    static AnalysisException window_frame_not_match_required_frame_error(const Expression &, const Expression &);
    static AnalysisException window_function_with_window_frame_not_ordered_error(const Expression &);
    static AnalysisException nested_generator_error(const Expression &);
    static AnalysisException more_than_one_generator_error(const Expression::Children &);
    static AnalysisException generator_outside_select_error(const LogicalPlan &, size_t max_to_string_fields);
    static AnalysisException aliases_number_not_match_udtf_output_error(size_t expected_size, const std::string &names);
    static AnalysisException missing_catalog_ability_error(const std::string &, const std::string &);
    static AnalysisException unresolved_routine_error(const std::vector<std::string> &, const std::vector<std::string> &, const Origin &);
    static AnalysisException unresolved_routine_error(const FunctionIdentifier &, const std::vector<std::string> &);
    static AnalysisException join_strategy_hint_parameter_not_supported_error(const Expression &);
    static AnalysisException invalid_hint_parameter_error(const std::string &, const Expression::Children &);
    static AnalysisException invalid_coalesce_hint_parameter_error(const std::string &);
    static AnalysisException invalid_repartition_expressions_error(const Expression::Children &);
    static AnalysisException window_specification_not_defined_error(const std::string &);
    static AnalysisException ambiguous_relation_alias_name_in_nested_cte_error(const std::string &);
    static PlanningFailure::Ptr fixed_point_failed_single_pass_succeeded(PlanningOwnerAccess &, const LogicalPlan::Ptr &, PlanningFailure::Ptr);
    static AnalysisException hybrid_analyzer_output_schema_comparison_mismatch(const PlanSchema &, const PlanSchema &);
    static AnalysisException hybrid_analyzer_logical_plan_comparison_mismatch(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &);
};
} // namespace lemo::catalyst
