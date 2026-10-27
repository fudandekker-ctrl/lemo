#include "cspark/master/relational_statistics.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
constexpr size_t max_column_hints = 256;
CountEstimate count(uint64_t value, StatisticsKind kind = StatisticsKind::Exact) { return {value, kind}; }
double default_width(DataType type) {
    switch (type.kind) {
    case TypeKind::Boolean: case TypeKind::TinyInt: case TypeKind::UTinyInt: return 1;
    case TypeKind::SmallInt: case TypeKind::USmallInt: return 2;
    case TypeKind::Integer: case TypeKind::UInteger: case TypeKind::Float: case TypeKind::Date: return 4;
    case TypeKind::Decimal: case TypeKind::Uuid: return 16;
    case TypeKind::Varchar: return 20;
    case TypeKind::Blob: return 100;
    default: return 8;
    }
}
uint64_t scale(uint64_t value, long double fraction) {
    if (fraction <= 0) return 0;
    if (fraction >= 1) return value;
    const auto product = static_cast<long double>(value) * fraction;
    // Avoid an extra row when chained floating operations land just above an
    // integer (e.g. 100 * (1 - 20/100) / 10). This remains an estimate.
    const auto tolerance = std::min<long double>(0.000001L,
        8 * std::numeric_limits<long double>::epsilon() * std::max<long double>(1, product));
    const auto result = std::ceil(product - tolerance);
    // Also avoid converting the rounded floating representation of UINT64_MAX.
    return result >= static_cast<long double>(value) ? value : static_cast<uint64_t>(result);
}
void output_size(RelationalStatistics &result, const Schema &schema) {
    if (!result.rows.value) return;
    if (!*result.rows.value && result.rows.kind == StatisticsKind::Exact) {
        result.logical_bytes = count(0); return;
    }
    // Planning model only: one NULL marker per value plus non-NULL payload.
    // This is neither compressed file bytes nor DuckDB vector/hash-table RAM.
    long double width = 0;
    for (const auto &field : schema) {
        const auto column = result.columns.find(field.id);
        const auto payload = column != result.columns.end() && column->second.average_width.value ?
            *column->second.average_width.value : default_width(field.type);
        long double nonnull = 1;
        if (column != result.columns.end() && column->second.null_count.value && *result.rows.value)
            nonnull -= std::min<long double>(1, static_cast<long double>(*column->second.null_count.value) / *result.rows.value);
        width += 1 + nonnull * payload;
    }
    const auto bytes = std::ceil(width * *result.rows.value);
    if (std::isfinite(bytes) && bytes < static_cast<long double>(UINT64_MAX))
        result.logical_bytes = count(static_cast<uint64_t>(bytes), StatisticsKind::Estimated);
    else result.reason += "; logical size overflow/unknown";
}
ColumnEstimate empty_column() { return {count(0), count(0), {}}; }
ColumnEstimate literal_column(const Expression &expression, const RelationalStatistics &input) {
    ColumnEstimate result;
    if (expression->kind == ExpressionKind::Null) {
        result.distinct_count = count(0); result.null_count = input.rows; return result;
    }
    switch (expression->kind) {
    case ExpressionKind::Integer: case ExpressionKind::BooleanLiteral: case ExpressionKind::DecimalLiteral:
    case ExpressionKind::DateLiteral: case ExpressionKind::TextLiteral: case ExpressionKind::DoubleLiteral:
        result.distinct_count = input.rows.value && input.rows.kind == StatisticsKind::Exact ?
            count(*input.rows.value ? 1 : 0) : count(1, StatisticsKind::UpperBound);
        result.null_count = count(0);
        if (expression->kind == ExpressionKind::TextLiteral)
            result.average_width = {static_cast<double>(expression->name.size()), StatisticsKind::Exact};
        break;
    default: break;
    }
    return result;
}
bool literal(const Expression &expression) {
    switch (expression->kind) {
    case ExpressionKind::Integer: case ExpressionKind::BooleanLiteral: case ExpressionKind::DecimalLiteral:
    case ExpressionKind::DateLiteral: case ExpressionKind::TextLiteral: case ExpressionKind::DoubleLiteral:
    case ExpressionKind::Null: return true;
    default: return false;
    }
}
struct Selectivity {
    long double fraction = 1;
    std::optional<uint64_t> exact_rows;
    bool preserves_rows = false;
};
void filter_constraints(const Expression &e, RelationalStatistics &result) {
    if (e->kind == ExpressionKind::And) {
        for (const auto &child : e->children) filter_constraints(child, result);
        return;
    }
    Expression column, value;
    bool null_only = e->kind == ExpressionKind::IsNull, nonnull = e->kind == ExpressionKind::IsNotNull;
    bool equality = false;
    if (null_only || nonnull) column = e->children[0];
    else if (e->kind == ExpressionKind::Compare && (e->name == "=" || e->name == "<>" || e->name == "!=")) {
        column = e->children[0]; value = e->children[1]; equality = e->name == "=";
    } else if (e->kind == ExpressionKind::Scalar && e->name == "not" && e->children.size() == 1 &&
        e->children[0]->kind == ExpressionKind::Scalar && e->children[0]->name == "distinct_from") {
        column = e->children[0]->children[0]; value = e->children[0]->children[1]; equality = true;
    } else return;
    if (value && column->kind != ExpressionKind::Column && value->kind == ExpressionKind::Column) std::swap(column, value);
    if (column->kind != ExpressionKind::Column || !result.columns.count(column->column_id) || (value && !literal(value))) return;
    if (value) { null_only = value->kind == ExpressionKind::Null; nonnull = !null_only; }
    auto &stats = result.columns.at(column->column_id);
    if (result.rows.kind == StatisticsKind::Exact && result.rows.value == std::optional<uint64_t>{0}) {
        stats = empty_column(); return;
    }
    if (null_only) { stats.distinct_count = count(0); stats.null_count = result.rows; }
    if (nonnull) stats.null_count = count(0);
    if (equality && nonnull) {
        stats.distinct_count = count(1, StatisticsKind::UpperBound);
        if (value->kind == ExpressionKind::TextLiteral)
            stats.average_width = {static_cast<double>(value->name.size()), StatisticsKind::Exact};
    }
}
std::optional<Selectivity> selectivity(const Expression &e, const RelationalStatistics &input, unsigned depth = 0) {
    if (depth >= 64) return {};
    if (e->kind == ExpressionKind::Null || (e->kind == ExpressionKind::BooleanLiteral && !e->integer)) return Selectivity{0, 0, false};
    if (e->kind == ExpressionKind::BooleanLiteral) return Selectivity{1, {}, true};
    if (e->kind == ExpressionKind::And || e->kind == ExpressionKind::Or) {
        long double probability = e->kind == ExpressionKind::And ? 1 : 0;
        bool known = true, preserve = true;
        for (const auto &child : e->children) {
            const auto part = selectivity(child, input, depth + 1);
            if (!part) { known = false; preserve = false; continue; }
            if (e->kind == ExpressionKind::And && part->exact_rows == std::optional<uint64_t>{0}) return Selectivity{0, 0, false};
            if (e->kind == ExpressionKind::Or && part->preserves_rows) return Selectivity{1, {}, true};
            preserve &= part->preserves_rows;
            probability = e->kind == ExpressionKind::And ? probability * part->fraction :
                probability + part->fraction - probability * part->fraction;
        }
        if (!known) return {};
        return Selectivity{std::clamp<long double>(probability, 0, 1), {}, preserve};
    }
    bool is_null = e->kind == ExpressionKind::IsNull;
    const bool null_test = is_null || e->kind == ExpressionKind::IsNotNull;
    Expression column, value;
    bool unequal = false, null_safe = false;
    if (null_test) column = e->children[0];
    else if (e->kind == ExpressionKind::Compare && (e->name == "=" || e->name == "<>" || e->name == "!=")) {
        column = e->children[0]; value = e->children[1]; unequal = e->name != "=";
    } else if (e->kind == ExpressionKind::Scalar && e->name == "not" && e->children.size() == 1 &&
        e->children[0]->kind == ExpressionKind::Scalar && e->children[0]->name == "distinct_from") {
        column = e->children[0]->children[0]; value = e->children[0]->children[1]; null_safe = true;
    } else return {};
    if (value && column->kind != ExpressionKind::Column && value->kind == ExpressionKind::Column) std::swap(column, value);
    if (column->kind != ExpressionKind::Column || column->relation_id != 0 || (value && !literal(value))) return {};
    if (value && value->kind == ExpressionKind::Null) {
        if (!null_safe) return Selectivity{0, 0, false};
        is_null = true;
    }
    const auto found = input.columns.find(column->column_id);
    if (found == input.columns.end() || !input.rows.value) return {};
    const auto &stats = found->second;
    if (!stats.null_count.value) return {};
    const auto rows = *input.rows.value;
    const auto nulls = std::min(rows, *stats.null_count.value);
    if (null_test || (value && value->kind == ExpressionKind::Null)) {
        const auto output = is_null ? nulls : rows - nulls;
        const bool exact = input.rows.kind == StatisticsKind::Exact && stats.null_count.kind == StatisticsKind::Exact;
        return Selectivity{rows ? static_cast<long double>(output) / rows : 0,
            exact ? std::optional<uint64_t>{output} : std::nullopt, false};
    }
    if (!stats.distinct_count.value || !*stats.distinct_count.value) return {};
    const auto nonnull = rows ? static_cast<long double>(rows - nulls) / rows : 0;
    const auto equal = 1.0L / *stats.distinct_count.value;
    return Selectivity{nonnull * (unequal ? 1 - equal : equal), {}, false};
}
RelationalStatistics source_statistics(const BoundRelation &relation, const TableDefinition &actual) {
    const auto &a = actual.snapshot, &b = relation.definition.snapshot;
    if (actual.schema != relation.definition.schema || bool(a) != bool(b) ||
        (a && (a->table_id != b->table_id || a->catalog_revision != b->catalog_revision ||
            a->snapshot_id != b->snapshot_id || a->metadata_uri != b->metadata_uri)))
        throw std::invalid_argument("statistics: stale source Schema/snapshot");
    RelationalStatistics result;
    result.reason = "fixed-source metadata; missing column hints remain unknown";
    if (actual.statistics) {
        result.rows = count(actual.statistics->rows); result.rows_upper_bound = actual.statistics->rows;
        result.stored_bytes = actual.statistics->data_bytes;
        if (actual.statistics->columns.size() > max_column_hints) throw std::invalid_argument("statistics: column hint budget");
        for (const auto &[id, raw] : actual.statistics->columns) {
            const auto field_id = id;
            const auto field = std::find_if(actual.schema.begin(), actual.schema.end(), [&](const auto &f) { return f.id == field_id; });
            const auto rows = actual.statistics->rows;
            if (field == actual.schema.end() || raw.type != field->type ||
                (raw.null_count && (*raw.null_count > rows || (!field->nullable && *raw.null_count))) ||
                (raw.distinct_count && *raw.distinct_count > rows - raw.null_count.value_or(0)) ||
                (raw.distinct_count && !*raw.distinct_count && raw.null_count && *raw.null_count != rows) ||
                (raw.average_width && (!std::isfinite(*raw.average_width) || *raw.average_width < 0)))
                throw std::invalid_argument("statistics: invalid fixed-source column hint");
            ColumnEstimate column;
            if (raw.distinct_count) column.distinct_count = count(*raw.distinct_count);
            if (raw.null_count) column.null_count = count(*raw.null_count);
            if (raw.average_width) column.average_width = {*raw.average_width, StatisticsKind::Exact};
            result.columns.emplace(id, std::move(column));
        }
    }
    if (actual.empty_source) {
        if (result.rows.value && *result.rows.value) throw std::invalid_argument("statistics: nonempty hint for empty source");
        result.rows = count(0); result.rows_upper_bound = 0;
    }
    for (const auto &field : actual.schema) {
        if (result.columns.size() >= max_column_hints && !result.columns.count(field.id)) break;
        if (result.rows.value && !*result.rows.value) result.columns[field.id] = empty_column();
        else if (!field.nullable) result.columns[field.id].null_count = count(0);
        if (!result.columns[field.id].average_width.value)
            result.columns[field.id].average_width = {default_width(field.type), StatisticsKind::Estimated};
    }
    return result;
}
const char *kind_name(StatisticsKind kind) {
    switch (kind) {
    case StatisticsKind::Exact: return "exact";
    case StatisticsKind::UpperBound: return "upper";
    case StatisticsKind::Estimated: return "estimated";
    default: return "unknown";
    }
}
} // namespace

// Spark 4.0.1 ProjectEstimation / FilterEstimation / EstimationUtils adapted to
// owned fields. Equality uses uniform NDV and AND/OR independence heuristics;
// absent/unsupported evidence explicitly retains a bound instead of a guess.
std::map<uint32_t, RelationalStatistics> estimate_bound_graph(const BoundPlan &plan, const TableCatalog &sources) {
    BoundGraphView view(plan);
    std::map<uint32_t, RelationalStatistics> results;
    for (auto id : view.order()) {
        const auto &node = view.node(id);
        RelationalStatistics result;
        result.reason = "unsupported operator; rows unknown";
        if (node.kind == LocalNodeKind::Input) {
            const auto &relation = view.source(node.input_port);
            const auto source = sources.find(relation.table);
            if (source == sources.end()) throw std::invalid_argument("statistics: unresolved source");
            result = source_statistics(relation, source->second);
        } else if (node.kind == LocalNodeKind::Empty) {
            result.rows = count(0); result.rows_upper_bound = 0; result.reason = "declared empty relation";
        } else if (node.kind == LocalNodeKind::Project) {
            const auto &input = results.at(node.children[0]);
            result.rows = input.rows; result.rows_upper_bound = input.rows_upper_bound;
            result.reason = "Project preserves rows; direct fields/literals only";
            for (size_t i = 0; i < node.schema.size() && result.columns.size() < max_column_hints; ++i) {
                const auto &e = node.expressions[i];
                if (e->kind == ExpressionKind::Column && input.columns.count(e->column_id))
                    result.columns.emplace(node.schema[i].id, input.columns.at(e->column_id));
                else if (literal(e)) result.columns.emplace(node.schema[i].id, literal_column(e, input));
            }
        } else if (node.kind == LocalNodeKind::Filter) {
            const auto &input = results.at(node.children[0]);
            result.rows_upper_bound = input.rows_upper_bound; result.columns = input.columns;
            const auto probability = selectivity(*node.predicate, input);
            if (probability && probability->exact_rows) {
                result.rows = count(*probability->exact_rows); result.rows_upper_bound = *probability->exact_rows;
                result.reason = "Filter exact constant/NULL-count selectivity";
            } else if (probability && probability->preserves_rows) {
                result.rows = input.rows; result.reason = "Filter known true; rows preserved";
            } else if (probability && input.rows.value && input.rows.kind != StatisticsKind::UpperBound) {
                result.rows = count(scale(*input.rows.value, probability->fraction), StatisticsKind::Estimated);
                result.reason = "Filter uniform NDV / AND-OR independence estimate; no range or value-existence proof";
            } else {
                if (input.rows_upper_bound) result.rows = count(*input.rows_upper_bound, StatisticsKind::UpperBound);
                result.reason = "Filter selectivity unknown; preserve proven row upper bound";
            }
            for (auto &[field, column] : result.columns) {
                (void)field;
                for (auto *metric : {&column.distinct_count, &column.null_count}) if (metric->value) {
                    if (result.rows.kind == StatisticsKind::Exact && result.rows.value == std::optional<uint64_t>{0}) *metric = count(0);
                    else if (metric->kind == StatisticsKind::Exact && !*metric->value) continue;
                    else if (probability && !probability->preserves_rows && result.rows.kind == StatisticsKind::Estimated) {
                        metric->value = scale(*metric->value, probability->fraction); metric->kind = StatisticsKind::Estimated;
                    } else if (!probability || !probability->preserves_rows) metric->kind = StatisticsKind::UpperBound;
                }
                if (column.average_width.value && (!probability || !probability->preserves_rows)) column.average_width.kind = StatisticsKind::Estimated;
            }
            filter_constraints(*node.predicate, result);
        }
        if (node.schema.size() > max_column_hints) result.reason += "; column hints capped at 256";
        output_size(result, node.schema);
        results.emplace(id, std::move(result));
    }
    return results;
}
std::string describe_relational_statistics(const RelationalStatistics &statistics, size_t max_columns) {
    std::ostringstream out;
    const auto metric = [&](const CountEstimate &value) {
        if (value.value) out << *value.value << ':' << kind_name(value.kind);
        else out << "unknown";
    };
    out << "rows="; metric(statistics.rows);
    out << " row_upper=";
    if (statistics.rows_upper_bound) out << *statistics.rows_upper_bound; else out << "unknown";
    out << " logical_bytes="; metric(statistics.logical_bytes);
    out << " stored_bytes=";
    if (statistics.stored_bytes) out << *statistics.stored_bytes; else out << "unknown";
    size_t n = 0;
    for (const auto &[field, column] : statistics.columns) {
        if (n++ >= std::min<size_t>(max_columns, 8)) break;
        out << " field=" << field << "{ndv="; metric(column.distinct_count);
        out << ",nulls="; metric(column.null_count);
        out << ",avg_bytes=";
        if (column.average_width.value) out << std::setprecision(8) << *column.average_width.value << ':' << kind_name(column.average_width.kind);
        else out << "unknown";
        out << '}';
    }
    out << " [" << statistics.reason << ']';
    return out.str();
}
} // namespace cspark
