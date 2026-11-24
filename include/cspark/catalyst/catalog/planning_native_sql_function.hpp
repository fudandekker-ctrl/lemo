// Native SQL routine declarations, not parsed bodies or external owners.
#pragma once
#include "cspark/catalyst/catalog/sql_function.hpp"
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include <memory>
#include <type_traits>
#include <variant>

namespace cspark::catalyst {
// The only shared control block here is made internally from an exact final
// SQLFunction declaration. No constructor imports a caller's shared owner.
// Copies share this internally owned declaration so immutable rewrites retain
// native descriptor identity; the initial snapshot recursively owns metadata.
class PlanningSQLFunctionValue final {
public:
    explicit PlanningSQLFunctionValue(const SQLFunction &source)
        : function_(std::make_shared<const SQLFunction>(source.name(), snapshot_input(source), snapshot_return(source),
              source.expr_text(), source.query_text(), source.comment(), source.deterministic(), source.contains_sql(),
              source.is_table_func(), source.properties(), source.owner(), source.create_time_ms())) {}
    PlanningSQLFunctionValue(const PlanningSQLFunctionValue &) noexcept = default;
    PlanningSQLFunctionValue(PlanningSQLFunctionValue &&) noexcept = default;
    PlanningSQLFunctionValue &operator=(const PlanningSQLFunctionValue &) noexcept = default;
    PlanningSQLFunctionValue &operator=(PlanningSQLFunctionValue &&) noexcept = default;
    const std::shared_ptr<const SQLFunction> &function() const { return function_; }
private:
    static PlanSchema snapshot_schema(PlanSchema schema) {
        for (auto &field : schema.fields) field = NativeQualification<StructField>::prepare(std::move(field));
        return schema;
    }
    static std::optional<PlanSchema> snapshot_input(const SQLFunction &source) {
        return source.input_param() ? std::optional<PlanSchema>(snapshot_schema(*source.input_param())) : std::nullopt;
    }
    static SQLFunction::ReturnType snapshot_return(const SQLFunction &source) {
        return std::visit([](const auto &result) -> SQLFunction::ReturnType {
            using T = std::decay_t<decltype(result)>;
            if constexpr (std::is_same_v<T, AnnotatedType>) return NativeQualification<AnnotatedType>::prepare(result);
            else return snapshot_schema(result);
        }, source.return_type());
    }
    std::shared_ptr<const SQLFunction> function_;
};
// Spark 4.0.1 SQLFunction.scala:50-85 stores the declaration and parses a body
// only on getExpressionAndQuery. The final C++ descriptor and its empty native
// UserDefinedFunction base contain no persisted plan or expression edge.
template<> struct NativeQualification<PlanningSQLFunctionValue> {
    static PlanningSQLFunctionValue prepare(PlanningSQLFunctionValue value) noexcept { return value; }
    static void validate(const PlanningSQLFunctionValue &value) {
        const auto &function = value.function();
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
