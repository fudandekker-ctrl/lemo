// Spark 4.0.1 catalyst/expressions/SchemaPruning.scala; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"

namespace lemo::catalyst {

// Schema metadata only: native computational types remain DuckDB types. This
// helper has no LogicalPlan dependency and introduces no runtime value codec.
class SchemaPruning final {
public:
    using Schema = std::vector<StructField>;
    struct RootField {
        StructField field;
        bool derived_from_att;
        bool pruned_if_any_child_accessed = false;
        bool operator==(const RootField &other) const {
            return field == other.field && derived_from_att == other.derived_from_att &&
                pruned_if_any_child_accessed == other.pruned_if_any_child_accessed;
        }
    };
    static Schema prune_schema(const Schema &, const std::vector<RootField> &, bool case_sensitive);
    static std::vector<RootField> identify_root_fields(const std::vector<NamedExpressionPtr> &,
        const Expression::Children &, bool case_sensitive);
    static std::vector<RootField> get_root_fields(Expression::Ptr);
    // StructType.merge/schema construction dependencies, preserving source
    // field order/nullability/metadata. They do not calculate SQL values.
    static Schema merge_schemas(const Schema &, const Schema &, bool case_sensitive = true);
    static AnnotatedType schema_type(const Schema &);
};

} // namespace lemo::catalyst
