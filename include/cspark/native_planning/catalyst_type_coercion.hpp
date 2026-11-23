#pragma once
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
// Borrows an idle query connection. No Rule/factory may outlive it; descriptors
// produced by its type-only native Cast binder do not retain the connection.
catalyst::ImplicitTypeCoercion::NativeBindings native_implicit_type_coercion_bindings(duckdb::Connection &);
catalyst::ConditionalTypeCoercionBindings native_conditional_type_coercion_bindings(
    duckdb::Connection &, catalyst::FieldNameEquality names_equal = {});
catalyst::StringPromotionTypeCoercionBindings native_string_promotion_type_coercion_bindings(
    duckdb::Connection &, bool cast_datetime_to_string = false);
catalyst::AnsiStringPromotionTypeCoercionBindings native_ansi_string_promotion_type_coercion_bindings(duckdb::Connection &);
catalyst::InTypeCoercionBindings native_in_type_coercion_bindings(duckdb::Connection &);
catalyst::WindowFrameTypeCoercionBindings native_window_frame_type_coercion_bindings(duckdb::Connection &);
catalyst::FunctionArgumentTypeCoercionBindings native_function_argument_type_coercion_bindings(
    duckdb::Connection &, catalyst::FieldNameEquality names_equal = {});
catalyst::ConcatTypeCoercion::ImplicitCast native_concat_type_coercion_cast(duckdb::Connection &);
catalyst::StringLiteralTypeCoercion::NativeBindings native_string_literal_type_coercion_bindings(duckdb::Connection &);
} // namespace cspark
