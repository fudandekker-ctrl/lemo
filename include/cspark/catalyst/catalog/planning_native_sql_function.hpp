// Native SQL routine descriptors, not parsed function bodies or plan owners.
#pragma once
#include "cspark/catalyst/catalog/sql_function.hpp"
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include <memory>
#include <type_traits>
#include <variant>

namespace cspark::catalyst {
// Spark 4.0.1 SQLFunction.scala:50-85 stores the routine declaration and
// parses bodies only when getExpressionAndQuery is called. The exact final
// C++ SQLFunction likewise stores only names, schema/type metadata, text,
// optional flags, properties and scalar creation time; UserDefinedFunction
// contributes no fields. Qualify all native types recursively rather than
// admitting extension payloads merely because this descriptor is nonnull.
template<> struct NativeQualification<std::shared_ptr<const SQLFunction>> {
    static void validate(const std::shared_ptr<const SQLFunction> &function) {
        if (!function) throw std::invalid_argument("missing planning SQL function descriptor");
        if (function->input_param()) validate_schema(*function->input_param());
        std::visit([](const auto &result) {
            using T = std::decay_t<decltype(result)>;
            if constexpr (std::is_same_v<T, AnnotatedType>) NativeQualification<AnnotatedType>::validate(result);
            else validate_schema(result);
        }, function->return_type());
    }
private:
    static void validate_schema(const PlanSchema &schema) {
        for (const auto &field : schema.fields) NativeQualification<StructField>::validate(field);
    }
};
} // namespace cspark::catalyst
