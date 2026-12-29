#pragma once
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/implicit_type_coercion.hpp"
#include "lemo/catalyst/analysis/string_literal_type_coercion.hpp"
#include "lemo/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "lemo/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "lemo/catalyst/analysis/in_type_coercion.hpp"
#include "lemo/catalyst/analysis/concat_type_coercion.hpp"
#include "lemo/catalyst/analysis/function_argument_type_coercion.hpp"
#include "lemo/catalyst/analysis/window_frame_type_coercion.hpp"
#include "lemo/catalyst/analysis/conditional_type_coercion.hpp"
#include <duckdb/main/connection.hpp>
namespace lemo {
struct BoundExpression;
catalyst::AnnotatedType bind_pg_common_operand_type(duckdb::Connection &, const BoundExpression &,
    const catalyst::Expression::Children &);
// Shared type-only queries used by bound ingress and the existing coercion callbacks.
std::optional<catalyst::AnnotatedType> find_native_conditional_common_type(duckdb::Connection &,
    const catalyst::Expression::Children &, bool has_else);
std::optional<catalyst::AnnotatedType> find_native_function_argument_common_type(duckdb::Connection &,
    const catalyst::Expression &owner, const catalyst::Expression::Children &);
std::optional<catalyst::AnnotatedType> find_native_in_common_type(duckdb::Connection &,
    const catalyst::Expression::Children &);
// Use the native binding class, preserving literal privileges and computed slots.
duckdb::LogicalType native_operand_binding_type(duckdb::Connection &, const catalyst::Expression::Ptr &);
bool can_implicitly_cast_native_operand(duckdb::Connection &,const catalyst::Expression::Ptr &,
    const duckdb::LogicalType &);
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
} // namespace lemo
