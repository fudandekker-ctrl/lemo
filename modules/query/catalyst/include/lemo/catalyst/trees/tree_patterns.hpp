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
#include <bitset>
#include <initializer_list>
#include <cstddef>

namespace lemo::catalyst {
enum class TreePattern : size_t {
    AGGREGATE_EXPRESSION,
    ALIAS,
    AND,
    ARRAYS_ZIP,
    ATTRIBUTE_REFERENCE,
    APPEND_COLUMNS, // Reserved source pattern identity; the Dataset node is removed.
    AVERAGE,
    GROUPING_ANALYTICS,
    BINARY_ARITHMETIC,
    BINARY_COMPARISON,
    CASE_WHEN,
    CAST,
    COALESCE,
    COMMON_EXPR_REF,
    CONCAT,
    COUNT,
    CREATE_NAMED_STRUCT,
    CURRENT_LIKE,
    DESERIALIZE_TO_OBJECT,
    DYNAMIC_PRUNING_EXPRESSION,
    DYNAMIC_PRUNING_SUBQUERY,
    EXISTS_SUBQUERY,
    EXPRESSION_WITH_RANDOM_SEED,
    EXTRACT_VALUE,
    FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION,
    GENERATE,
    GENERATOR,
    HIGH_ORDER_FUNCTION,
    IF,
    IN,
    IN_SUBQUERY,
    INLINE_TABLE_EVAL,
    INSET,
    INTERSECT,
    INVOKE,
    JSON_TO_STRUCT,
    LAMBDA_FUNCTION,
    LAMBDA_VARIABLE,
    LATERAL_COLUMN_ALIAS_REFERENCE,
    LATERAL_SUBQUERY,
    LAZY_EXPRESSION,
    LIKE_FAMLIY,
    LIST_SUBQUERY,
    LITERAL,
    MAP_OBJECTS,
    MULTI_ALIAS,
    NEW_INSTANCE,
    NOT,
    NULL_CHECK,
    NULL_LITERAL,
    PIPE_OPERATOR_SELECT,
    SERIALIZE_FROM_OBJECT,
    OR,
    OUTER_REFERENCE,
    PARAMETER,
    PARAMETERIZED_QUERY,
    PIPE_EXPRESSION,
    PIPE_OPERATOR,
    PIVOT,
    PLAN_EXPRESSION,
    PYTHON_UDF,
    REGEXP_EXTRACT_FAMILY,
    REGEXP_REPLACE,
    RUNTIME_REPLACEABLE,
    SCALAR_SUBQUERY,
    SCALAR_SUBQUERY_REFERENCE,
    SCALA_UDF,
    SESSION_WINDOW,
    SORT,
    SQL_FUNCTION_EXPRESSION,
    SQL_SCALAR_FUNCTION,
    SQL_TABLE_FUNCTION,
    SUBQUERY_ALIAS,
    SUM,
    TIME_WINDOW,
    TIME_ZONE_AWARE_EXPRESSION,
    TRANSPOSE,
    TRUE_OR_FALSE_LITERAL,
    VARIANT_GET,
    WINDOW_EXPRESSION,
    WINDOW_TIME,
    UNPIVOT,
    UPDATE_FIELDS,
    UPPER_OR_LOWER,
    UP_CAST,
    DISTRIBUTED_SEQUENCE_ID,
    AGGREGATE,
    AS_OF_JOIN,
    COMMAND,
    CTE,
    DF_DROP_COLUMNS,
    DISTINCT_LIKE,
    EVAL_PYTHON_UDF,
    EVAL_PYTHON_UDTF,
    EVENT_TIME_WATERMARK,
    EXCEPT,
    EXECUTE_IMMEDIATE,
    FILTER,
    INNER_LIKE_JOIN,
    JOIN,
    LATERAL_JOIN,
    LEFT_SEMI_OR_ANTI_JOIN,
    LIMIT,
    LOCAL_RELATION,
    LOGICAL_QUERY_STAGE,
    NATURAL_LIKE_JOIN,
    OUTER_JOIN,
    PROJECT,
    PYTHON_DATA_SOURCE,
    RELATION_TIME_TRAVEL,
    REPARTITION_OPERATION,
    REBALANCE_PARTITIONS,
    UNION,
    UNRESOLVED_RELATION,
    UNRESOLVED_WITH,
    UPDATE_EVENT_TIME_WATERMARK_COLUMN,
    TEMP_RESOLVED_COLUMN,
    TYPED_FILTER,
    WINDOW,
    WINDOW_GROUP_LIMIT,
    WITH_EXPRESSION,
    WITH_WINDOW_DEFINITION,
    UNRESOLVED_ALIAS,
    UNRESOLVED_ATTRIBUTE,
    UNRESOLVED_COLLATION,
    UNRESOLVED_DESERIALIZER,
    UNRESOLVED_DF_STAR,
    UNRESOLVED_HAVING,
    UNRESOLVED_IDENTIFIER,
    UNRESOLVED_ORDINAL,
    UNRESOLVED_FUNCTION,
    UNRESOLVED_HINT,
    UNRESOLVED_WINDOW_EXPRESSION,
    UNRESOLVED_PLAN_ID,
    UNRESOLVED_FUNC,
    UNRESOLVED_PROCEDURE,
    UNRESOLVED_SUBQUERY_COLUMN_ALIAS,
    UNRESOLVED_TABLE_VALUED_FUNCTION,
    UNRESOLVED_TRANSPOSE,
    UNRESOLVED_TVF_ALIASES,
    IN_SUBQUERY_EXEC,
    EXCHANGE,
    // Local preparation rules. Keep the Spark pattern ordinals above unchanged.
    SPECIFIED_WINDOW_FRAME,
    ROUND_BASE,
    Count
};
class TreePatternBits {
public:
    bool contains_pattern(TreePattern pattern) const { return bits_.test(static_cast<size_t>(pattern)); }
    bool contains_all_patterns(std::initializer_list<TreePattern> patterns) const {
        for (auto pattern : patterns) if (!contains_pattern(pattern)) return false;
        return true;
    }
    bool contains_any_pattern(std::initializer_list<TreePattern> patterns) const {
        for (auto pattern : patterns) if (contains_pattern(pattern)) return true;
        return false;
    }
    void add(TreePattern pattern) { bits_.set(static_cast<size_t>(pattern)); }
    void merge(const TreePatternBits &other) { bits_ |= other.bits_; }
private:
    std::bitset<static_cast<size_t>(TreePattern::Count)> bits_;
};
} // namespace lemo::catalyst
