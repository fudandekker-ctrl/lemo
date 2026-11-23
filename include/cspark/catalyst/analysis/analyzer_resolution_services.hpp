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
#include "cspark/catalyst/analysis/column_resolution_helper.hpp"
#include "cspark/catalyst/analysis/collation_rules_runner.hpp"
#include "cspark/catalyst/analysis/collation_type_casts.hpp"
#include "cspark/catalyst/analysis/apply_default_collation_to_string_type.hpp"
#include "cspark/catalyst/analysis/up_cast_resolution.hpp"
#include "cspark/catalyst/analysis/implicit_type_coercion.hpp"
#include "cspark/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/in_type_coercion.hpp"
#include "cspark/catalyst/analysis/function_argument_type_coercion.hpp"
#include "cspark/catalyst/analysis/concat_type_coercion.hpp"
#include "cspark/catalyst/analysis/conditional_type_coercion.hpp"
#include "cspark/catalyst/analysis/stack_type_coercion.hpp"
#include "cspark/catalyst/analysis/division_type_coercion.hpp"
#include "cspark/catalyst/analysis/integral_division_type_coercion.hpp"
#include "cspark/catalyst/analysis/window_frame_type_coercion.hpp"
#include "cspark/catalyst/analysis/string_literal_type_coercion.hpp"
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/catalyst/analysis/resolve_union.hpp"
#include "cspark/catalyst/analysis/unpivot_coercion.hpp"
#include "cspark/catalyst/analysis/widen_set_operation_types.hpp"
namespace cspark::catalyst {
class RelationResolution;
class FunctionResolution;
// Query-owned native capabilities for the original Analyzer. This is neither a
// replacement Analyzer nor a caller-supplied list of stages/rules. The adapter
// verifier proves the supported input domain before and after every original
// fixed-point execution, independently of optional rule/test validation flags.
struct AnalyzerResolutionServices {
    ColumnResolutionSettings columns;
    std::shared_ptr<RelationResolution> relations;
    std::shared_ptr<FunctionResolution> functions;
    std::shared_ptr<const CollationRulesRunner> collation;
    std::shared_ptr<const ApplyDefaultCollationToStringType> default_collation;
    std::shared_ptr<const CollationTypeCasts> collation_type_casts;
    CastSupport::CastFactory cast;
    std::shared_ptr<const ImplicitTypeCoercion> implicit_casts;
    std::shared_ptr<const StringPromotionTypeCoercion> string_promotion;
    std::shared_ptr<const AnsiStringPromotionTypeCoercion> ansi_string_promotion;
    std::function<void(const LogicalPlan::Ptr &)> validate_read_plan;
    // Existing source helpers outside the initial read domain are optional.
    // Supplying one installs its real rule at the original relative position;
    // absence is legal only while the mandatory verifier excludes that domain.
    std::shared_ptr<const UpCastResolution> up_cast;
    std::shared_ptr<const InlineTableTypeCoercion> inline_table_types;
    std::shared_ptr<const InlineTableEvaluator> inline_table_evaluator;
    ResolveUnion::BindNamedStruct named_struct;
    UnpivotCoercion::FindWiderType unpivot_type;
    WidenSetOperationTypes::FindWiderType set_operation_type;
    std::shared_ptr<const InTypeCoercion> in;
    std::shared_ptr<const FunctionArgumentTypeCoercion> function_arguments;
    std::shared_ptr<const ConcatTypeCoercion> concat;
    std::shared_ptr<const CaseWhenTypeCoercion> case_when;
    std::shared_ptr<const IfTypeCoercion> if_expression;
    std::shared_ptr<const StackTypeCoercion> stack;
    std::shared_ptr<const DivisionTypeCoercion> division;
    std::shared_ptr<const IntegralDivisionTypeCoercion> integral_division;
    std::shared_ptr<const WindowFrameTypeCoercion> window_frame;
    std::shared_ptr<const StringLiteralTypeCoercion> string_literal;
};
} // namespace cspark::catalyst
