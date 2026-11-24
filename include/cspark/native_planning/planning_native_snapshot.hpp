#pragma once
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/duckdb/expression_definition.hpp"
namespace cspark::catalyst {
template<> struct NativeQualification<NativeAggregateProperties> {
    static NativeAggregateProperties prepare(NativeAggregateProperties value) {
        value.expression.type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.expression.type));
        for (auto &type : value.argument_types) type = NativeQualification<duckdb::LogicalType>::prepare(std::move(type));
        return value;
    }
    static void validate(const NativeAggregateProperties &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.expression.type);
        for (const auto &type : value.argument_types) NativeQualification<duckdb::LogicalType>::validate(type);
    }
};
template<> struct NativeQualification<NativeExpressionSnapshot> {
    static NativeExpressionSnapshot prepare(NativeExpressionSnapshot value) {
        value.properties.type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.properties.type));
        return value;
    }
    static void validate(const NativeExpressionSnapshot &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.properties.type);
    }
};
template<> struct NativeQualification<std::vector<AnnotatedType>> {
    static std::vector<AnnotatedType> prepare(std::vector<AnnotatedType> values) {
        std::vector<AnnotatedType> prepared; prepared.reserve(values.size());
        for (const auto &value : values) prepared.push_back(NativeQualification<AnnotatedType>::prepare(value));
        return prepared;
    }
    static void validate(const std::vector<AnnotatedType> &values) {
        for (const auto &value : values) NativeQualification<AnnotatedType>::validate(value);
    }
};
template<> struct NativeQualification<std::vector<NativeExpressionSnapshot>> {
    static std::vector<NativeExpressionSnapshot> prepare(std::vector<NativeExpressionSnapshot> values) {
        for (auto &value : values) value = NativeQualification<NativeExpressionSnapshot>::prepare(std::move(value));
        return values;
    }
    static void validate(const std::vector<NativeExpressionSnapshot> &values) {
        for (const auto &value : values) NativeQualification<NativeExpressionSnapshot>::validate(value);
    }
};
template<> struct NativeQualification<std::vector<std::optional<duckdb::Value>>> {
    static std::vector<std::optional<duckdb::Value>> prepare(std::vector<std::optional<duckdb::Value>> values) {
        for (auto &value : values) if (value) *value = NativeQualification<duckdb::Value>::prepare(std::move(*value));
        return values;
    }
    static void validate(const std::vector<std::optional<duckdb::Value>> &values) {
        for (const auto &value : values) if (value) NativeQualification<duckdb::Value>::validate(*value);
    }
};
} // namespace cspark::catalyst
