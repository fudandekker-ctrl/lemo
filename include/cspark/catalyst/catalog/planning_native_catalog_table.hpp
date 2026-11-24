// Exact catalog declaration values; parsed plans and providers are not fields.
#pragma once
#include "cspark/catalyst/catalog/catalog_table.hpp"
#include "cspark/catalyst/expressions/planning_native_values.hpp"
namespace cspark::catalyst {
// CatalogTable's 21 stored fields are owned text/maps/vectors, scalar flags,
// TableIdentifier, storage and bucket values, PlanSchema and CatalogStatistics.
// CatalogStatistics owns BigInt counts, external min/max strings and histogram
// scalar bins, not AttributeMap or executable native Value attachments. The
// only computational-type attachments are recursively qualified schema fields.
template<> struct NativeQualification<CatalogTable> {
    static CatalogTable prepare(CatalogTable table) {
        for (auto &field : table.schema.fields)
            field = NativeQualification<StructField>::prepare(std::move(field));
        return table;
    }
    static void validate(const CatalogTable &table) {
        for (const auto &field : table.schema.fields) NativeQualification<StructField>::validate(field);
    }
};
} // namespace cspark::catalyst
