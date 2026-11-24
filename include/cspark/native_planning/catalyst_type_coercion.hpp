#pragma once
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/analysis/implicit_type_coercion.hpp"
#include "cspark/catalyst/analysis/string_literal_type_coercion.hpp"
#include "cspark/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/in_type_coercion.hpp"
#include "cspark/catalyst/analysis/concat_type_coercion.hpp"
#include "cspark/catalyst/analysis/function_argument_type_coercion.hpp"
#include "cspark/catalyst/analysis/window_frame_type_coercion.hpp"
#include "cspark/catalyst/analysis/conditional_type_coercion.hpp"
#include <duckdb/main/connection.hpp>
namespace cspark {
// Durable callbacks retain the exact owned idle query connection through closed
// typed capture fields. Type-only Cast descriptors retain their native contract.
catalyst::ImplicitTypeCoercion::NativeBindings native_implicit_type_coercion_bindings(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
catalyst::ConditionalTypeCoercionBindings native_conditional_type_coercion_bindings(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection, catalyst::PlanningFieldNameEquality names_equal = {});
catalyst::StringPromotionTypeCoercionBindings native_string_promotion_type_coercion_bindings(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection, bool cast_datetime_to_string = false);
catalyst::AnsiStringPromotionTypeCoercionBindings native_ansi_string_promotion_type_coercion_bindings(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
catalyst::InTypeCoercionBindings native_in_type_coercion_bindings(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
catalyst::WindowFrameTypeCoercionBindings native_window_frame_type_coercion_bindings(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
catalyst::FunctionArgumentTypeCoercionBindings native_function_argument_type_coercion_bindings(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection, catalyst::PlanningFieldNameEquality names_equal = {});
catalyst::ConcatTypeCoercion::ImplicitCast native_concat_type_coercion_cast(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
catalyst::StringLiteralTypeCoercion::NativeBindings native_string_literal_type_coercion_bindings(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
} // namespace cspark
