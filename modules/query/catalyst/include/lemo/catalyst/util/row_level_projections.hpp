// Spark 4.0.1 ReplaceDataProjections.scala / WriteDeltaProjections.scala /
// ProjectingInternalRow.scala metadata; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
namespace lemo::catalyst {
// The source schema/ordinal mapping is retained. Row getters/project/copy are
// not a C++ row engine: downstream execution must use actual native DuckDB batches.
struct ProjectingInternalRow {
    PlanSchema schema;
    std::vector<int32_t> col_ordinals;
    ProjectingInternalRow(PlanSchema schema_value, std::vector<int32_t> ordinals)
        : schema(std::move(schema_value)), col_ordinals(std::move(ordinals)) {
        if (schema.fields.size() != col_ordinals.size()) {
            throw std::invalid_argument("ProjectingInternalRow schema and ordinal arity differ");
        }
    }
    size_t num_fields() const { return col_ordinals.size(); }
    bool operator==(const ProjectingInternalRow &other) const {
        return schema.fields == other.schema.fields && col_ordinals == other.col_ordinals;
    }
};
struct ReplaceDataProjections {
    ProjectingInternalRow row_projection;
    std::optional<ProjectingInternalRow> metadata_projection;
    PlanSchema row_projection_schema() const { return row_projection.schema; }
    std::optional<PlanSchema> metadata_projection_schema() const {
        return metadata_projection ? std::optional<PlanSchema>(metadata_projection->schema) : std::optional<PlanSchema>{};
    }
    bool operator==(const ReplaceDataProjections &other) const {
        return row_projection == other.row_projection && metadata_projection == other.metadata_projection;
    }
};
struct WriteDeltaProjections {
    std::optional<ProjectingInternalRow> row_projection;
    ProjectingInternalRow row_id_projection;
    std::optional<ProjectingInternalRow> metadata_projection;
    std::optional<PlanSchema> row_projection_schema() const {
        return row_projection ? std::optional<PlanSchema>(row_projection->schema) : std::optional<PlanSchema>{};
    }
    PlanSchema row_id_projection_schema() const { return row_id_projection.schema; }
    std::optional<PlanSchema> metadata_projection_schema() const {
        return metadata_projection ? std::optional<PlanSchema>(metadata_projection->schema) : std::optional<PlanSchema>{};
    }
    bool operator==(const WriteDeltaProjections &other) const {
        return row_projection == other.row_projection && row_id_projection == other.row_id_projection &&
            metadata_projection == other.metadata_projection;
    }
};
template<> struct NativeQualification<ProjectingInternalRow> {
    static ProjectingInternalRow prepare(ProjectingInternalRow value) {
        value.schema = NativeQualification<PlanSchema>::prepare(std::move(value.schema));
        return value;
    }
    static void validate(const ProjectingInternalRow &value) {
        NativeQualification<PlanSchema>::validate(value.schema);
        if (value.schema.fields.size() != value.col_ordinals.size()) throw std::invalid_argument("invalid row projection arity");
    }
};
template<> struct NativeQualification<ReplaceDataProjections> {
    static ReplaceDataProjections prepare(ReplaceDataProjections value) {
        value.row_projection = NativeQualification<ProjectingInternalRow>::prepare(std::move(value.row_projection));
        if (value.metadata_projection) value.metadata_projection = NativeQualification<ProjectingInternalRow>::prepare(std::move(*value.metadata_projection));
        return value;
    }
    static void validate(const ReplaceDataProjections &value) {
        NativeQualification<ProjectingInternalRow>::validate(value.row_projection);
        if (value.metadata_projection) NativeQualification<ProjectingInternalRow>::validate(*value.metadata_projection);
    }
};
template<> struct NativeQualification<WriteDeltaProjections> {
    static WriteDeltaProjections prepare(WriteDeltaProjections value) {
        if (value.row_projection) value.row_projection = NativeQualification<ProjectingInternalRow>::prepare(std::move(*value.row_projection));
        value.row_id_projection = NativeQualification<ProjectingInternalRow>::prepare(std::move(value.row_id_projection));
        if (value.metadata_projection) value.metadata_projection = NativeQualification<ProjectingInternalRow>::prepare(std::move(*value.metadata_projection));
        return value;
    }
    static void validate(const WriteDeltaProjections &value) {
        if (value.row_projection) NativeQualification<ProjectingInternalRow>::validate(*value.row_projection);
        NativeQualification<ProjectingInternalRow>::validate(value.row_id_projection);
        if (value.metadata_projection) NativeQualification<ProjectingInternalRow>::validate(*value.metadata_projection);
    }
};
struct RowDeltaUtils {
    inline static constexpr const char *OPERATION_COLUMN = "__row_operation";
    inline static constexpr const char *ORIGINAL_ROW_ID_VALUE_PREFIX = "__original_row_id_";
    inline static constexpr int32_t DELETE_OPERATION = 1, UPDATE_OPERATION = 2, INSERT_OPERATION = 3,
        REINSERT_OPERATION = 4, WRITE_OPERATION = 5, WRITE_WITH_METADATA_OPERATION = 6;
};
}
