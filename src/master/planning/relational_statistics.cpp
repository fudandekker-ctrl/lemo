#include "cspark/master/relational_statistics.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <iomanip>
#include <sstream>
#include <set>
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
                (raw.distinct_count && !*raw.distinct_count && ((raw.null_count && *raw.null_count != rows) || (!field->nullable && rows))) ||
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
// Cardinality arithmetic must never wrap or turn overflow into an exact count.
std::optional<uint64_t> multiply(uint64_t a, uint64_t b) {
    if (b && a > UINT64_MAX / b) return {};
    return a * b;
}
bool exact_zero(const RelationalStatistics &stats) {
    return stats.rows.kind == StatisticsKind::Exact && stats.rows.value == std::optional<uint64_t>{0};
}
std::optional<uint64_t> rounded_count(long double value) {
    if (!std::isfinite(value) || value < 0 || value >= static_cast<long double>(UINT64_MAX)) return {};
    const auto tolerance = std::min<long double>(0.000001L,
        8 * std::numeric_limits<long double>::epsilon() * std::max<long double>(1, value));
    return static_cast<uint64_t>(std::ceil(value - tolerance));
}
// Only ordinary equality conjuncts are modeled. Unsupported residual predicates
// retain a cross-product bound; NULL-safe keys need their additional NULL domain.
bool join_keys(const Expression &e, std::vector<std::pair<uint32_t, uint32_t>> &keys, unsigned depth = 0) {
    if (depth >= 64) return false;
    if (e->kind == ExpressionKind::And) {
        for (const auto &child : e->children) if (!join_keys(child, keys, depth + 1)) return false;
        return true;
    }
    if (e->kind != ExpressionKind::Compare || e->name != "=") return false;
    auto left = e->children[0], right = e->children[1];
    if (left->kind != ExpressionKind::Column || right->kind != ExpressionKind::Column) return false;
    if (left->relation_id == 1) std::swap(left, right);
    if (left->relation_id != 0 || right->relation_id != 1) return false;
    const auto pair = std::make_pair(left->column_id, right->column_id);
    if (std::find(keys.begin(), keys.end(), pair) == keys.end()) keys.push_back(pair);
    return true;
}
RelationalStatistics inner_join_statistics(const LocalPlanNode &node,
    const RelationalStatistics &left, const RelationalStatistics &right) {
    RelationalStatistics result;
    result.reason = "InnerJoin selectivity unknown; cross-product row bound only";
    if (left.rows_upper_bound && right.rows_upper_bound)
        result.rows_upper_bound = multiply(*left.rows_upper_bound, *right.rows_upper_bound);
    if (exact_zero(left) || exact_zero(right)) {
        result.rows = count(0); result.rows_upper_bound = 0;
        result.reason = "InnerJoin proven empty input"; return result;
    }
    std::vector<std::pair<uint32_t,uint32_t>> keys;
    bool estimated = node.predicate && join_keys(*node.predicate, keys) && !keys.empty() &&
        left.rows.value && right.rows.value && left.rows.kind != StatisticsKind::UpperBound &&
        right.rows.kind != StatisticsKind::UpperBound;
    long double rows = left.rows.value && right.rows.value ?
        static_cast<long double>(*left.rows.value) * *right.rows.value : 0;
    for (const auto &[l, r] : keys) {
        if (!estimated) break;
        const auto a = left.columns.find(l), b = right.columns.find(r);
        if (a == left.columns.end() || b == right.columns.end() || !a->second.distinct_count.value ||
            !b->second.distinct_count.value || !a->second.null_count.value || !b->second.null_count.value) {
            estimated = false; break;
        }
        const auto ndv = std::max(*a->second.distinct_count.value, *b->second.distinct_count.value);
        // The most selective key avoids multiplying correlated key selectivities.
        const auto ln = *left.rows.value - std::min(*left.rows.value, *a->second.null_count.value);
        const auto rn = *right.rows.value - std::min(*right.rows.value, *b->second.null_count.value);
        rows = std::min(rows, ndv ? static_cast<long double>(ln) * rn / ndv : 0);
    }
    if (estimated) {
        if (const auto rounded = rounded_count(rows)) {
            result.rows = count(*rounded, StatisticsKind::Estimated);
            result.reason = "InnerJoin uniform max-NDV equality estimate; most selective key, no overlap proof";
        }
    }
    if (!result.rows.value && result.rows_upper_bound) result.rows = count(*result.rows_upper_bound, StatisticsKind::UpperBound);
    // Preserve only direct output identities, downgrade facts changed by row
    // multiplication/filtering, and do not invent expression statistics.
    for (size_t i = 0; i < node.expressions.size() && result.columns.size() < max_column_hints; ++i) {
        const auto &e = node.expressions[i];
        if (e->kind != ExpressionKind::Column) continue;
        const auto &input = e->relation_id ? right : left;
        const auto found = input.columns.find(e->column_id);
        if (found == input.columns.end()) continue;
        auto column = found->second;
        if (column.distinct_count.value && column.distinct_count.kind != StatisticsKind::Estimated)
            column.distinct_count.kind = StatisticsKind::UpperBound;
        if (column.null_count.value && *column.null_count.value) column.null_count = {};
        if (column.average_width.value) column.average_width.kind = StatisticsKind::Estimated;
        if (estimated) for (const auto &key : keys) if (e->column_id == (e->relation_id ? key.second : key.first)) {
            column.null_count = count(0);
            const auto &other = e->relation_id ? left.columns.at(key.first) : right.columns.at(key.second);
            const auto kind = column.distinct_count.kind == StatisticsKind::Estimated || other.distinct_count.kind == StatisticsKind::Estimated ?
                StatisticsKind::Estimated : StatisticsKind::UpperBound;
            column.distinct_count = count(std::min(*column.distinct_count.value, *other.distinct_count.value), kind);
        }
        result.columns.emplace(node.schema[i].id, std::move(column));
    }
    return result;
}
RelationalStatistics aggregate_statistics(const LocalPlanNode &node, const RelationalStatistics &input) {
    RelationalStatistics result;
    result.reason = "Aggregate grouping NDV unknown; input row bound only";
    if (node.expressions.empty()) {
        result.rows = count(1); result.rows_upper_bound = 1;
        result.reason = "global Aggregate always emits one row"; return result;
    }
    if (exact_zero(input)) {
        result.rows = count(0); result.rows_upper_bound = 0;
        result.reason = "grouped Aggregate proven empty input"; return result;
    }
    result.rows_upper_bound = input.rows_upper_bound;
    std::optional<uint64_t> groups = 1;
    bool exact_group = node.expressions.size() == 1 && input.rows.kind == StatisticsKind::Exact;
    std::set<uint32_t> seen;
    for (size_t i = 0; i < node.expressions.size(); ++i) {
        const auto &e = node.expressions[i];
        const auto found = e->kind == ExpressionKind::Column ? input.columns.find(e->column_id) : input.columns.end();
        if (found == input.columns.end() || !found->second.distinct_count.value || !found->second.null_count.value) {
            groups.reset(); exact_group = false; continue;
        }
        const auto &column = found->second;
        const auto null_group = *column.null_count.value ? 1ULL : 0ULL;
        if (groups && seen.insert(e->column_id).second) {
            if (*column.distinct_count.value > UINT64_MAX - null_group) groups.reset();
            else groups = multiply(*groups, *column.distinct_count.value + null_group);
        }
        exact_group &= column.distinct_count.kind == StatisticsKind::Exact && column.null_count.kind == StatisticsKind::Exact;
        if (result.columns.size() < max_column_hints) {
            ColumnEstimate output;
            output.distinct_count = column.distinct_count;
            if (output.distinct_count.kind != StatisticsKind::Estimated) output.distinct_count.kind = StatisticsKind::UpperBound;
            output.average_width = column.average_width;
            if (output.average_width.value) output.average_width.kind = StatisticsKind::Estimated;
            if (!*column.null_count.value) output.null_count = count(0);
            result.columns.emplace(node.schema[i].id, std::move(output));
        }
    }
    if (groups) {
        if (result.rows_upper_bound) result.rows_upper_bound = std::min(*groups, *result.rows_upper_bound);
        // A product of estimated NDVs is not a proven bound.
        if (exact_group) {
            result.rows = count(*groups); result.rows_upper_bound = *groups;
            result.reason = "single grouping field exact NDV plus NULL group";
        } else {
            bool proven = true;
            for (const auto &e : node.expressions) {
                const auto &column = input.columns.at(e->column_id);
                proven &= column.distinct_count.kind != StatisticsKind::Estimated && column.null_count.kind != StatisticsKind::Estimated;
            }
            if (!proven) result.rows_upper_bound = input.rows_upper_bound;
            else result.rows_upper_bound = input.rows_upper_bound ? std::min(*groups,*input.rows_upper_bound) : *groups;
            auto value = proven ? *result.rows_upper_bound : *groups;
            if (!proven && input.rows.value) value = std::min(value, *input.rows.value);
            result.rows = count(value, proven ? StatisticsKind::UpperBound : StatisticsKind::Estimated);
            result.reason = "Aggregate product of grouping NDV plus NULL groups, capped by input rows";
        }
    } else if (result.rows_upper_bound) result.rows = count(*result.rows_upper_bound, StatisticsKind::UpperBound);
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
        if (node.kind == LocalNodeKind::InnerJoin) {
            result = inner_join_statistics(node, results.at(node.children[0]), results.at(node.children[1]));
        } else if (node.kind == LocalNodeKind::Aggregate) {
            result = aggregate_statistics(node, results.at(node.children[0]));
        } else if (node.kind == LocalNodeKind::Sort || node.kind == LocalNodeKind::PartitionSort || is_window_node(node.kind)) {
            const auto &input = results.at(node.children[0]);
            result.rows = input.rows; result.rows_upper_bound = input.rows_upper_bound; result.columns = input.columns;
            result.reason = "Sort/window preserves input rows";
        } else if (node.kind == LocalNodeKind::Limit) {
            const auto &input = results.at(node.children[0]);
            const auto limited = [&](uint64_t value) { value = value > node.offset ? value - node.offset : 0;
                return node.limit ? std::min(value, *node.limit) : value; };
            if (input.rows.value) result.rows = count(limited(*input.rows.value), input.rows.kind);
            if (input.rows_upper_bound) result.rows_upper_bound = limited(*input.rows_upper_bound);
            else if (node.limit) result.rows_upper_bound = *node.limit;
            if (result.rows_upper_bound == std::optional<uint64_t>{0}) result.rows = count(0);
            else if (!result.rows.value && result.rows_upper_bound) result.rows = count(*result.rows_upper_bound, StatisticsKind::UpperBound);
            result.reason = "Limit/Offset bounds rows; subset column counts unknown";
        }
        if (exact_zero(result)) for (size_t i = 0; i < node.schema.size() && i < max_column_hints; ++i)
            result.columns[node.schema[i].id] = empty_column();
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
