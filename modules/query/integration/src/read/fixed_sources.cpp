#include "lemo/catalog/managed_types.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/common/floating_point.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/projection.hpp"
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/common/types/date.hpp>
#include <duckdb/common/types/time.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/common/types/uuid.hpp>
#include <duckdb/common/types/value.hpp>
#include <algorithm>
#include <iterator>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace lemo {
namespace {
namespace d = duckdb;
using Id = d::LogicalTypeId;

// A pending PG numeric observation is not a partition-key declaration.
// UNKNOWN can only disable this optional pruning proof, never supply a cast.
duckdb::LogicalType filter_type(const Expression &expr) {
    if (expr->type == pg_numeric_family) return duckdb::LogicalType::UNKNOWN;
    return decode_duckdb_type(expr->type);
}
std::optional<int64_t> bigint_literal(lemo::Expression value) {
    using lemo::ExpressionKind;
    if (value->kind == ExpressionKind::Cast && filter_type(value).id() == Id::BIGINT &&
        value->children.size() == 1) value = value->children.front();
    if (value->kind != ExpressionKind::Integer) return {};
    const auto id = filter_type(value).id();
    if (id != Id::BIGINT && id != Id::INTEGER && id != Id::SMALLINT) return {};
    return value->integer;
}

std::optional<std::pair<lemo::Expression, int64_t>> bigint_equality(const lemo::Expression &filter) {
    using lemo::ExpressionKind;
    if (!filter || filter->kind != ExpressionKind::Compare || filter->name != "=" ||
        filter->children.size() != 2) return {};
    auto column = filter->children[0];
    auto value = filter->children[1];
    if (value->kind == ExpressionKind::Column) std::swap(column, value);
    if (column->kind != ExpressionKind::Column || filter_type(column).id() != Id::BIGINT) return {};
    if (const auto key = bigint_literal(value)) return std::make_pair(column, *key);
    return {};
}

std::optional<__int128> decimal_unscaled(std::string_view literal, const duckdb::LogicalType &type) {
    if (literal.empty()) return {};
    const auto precision = duckdb::DecimalType::GetWidth(type);
    const auto target_scale = duckdb::DecimalType::GetScale(type);
    __int128 limit = 1;
    for (uint32_t i = 0; i < precision; ++i) limit *= 10;
    const bool negative = literal.front() == '-';
    if (negative) literal.remove_prefix(1);
    bool any_digit = false, fractional = false;
    uint32_t scale = 0;
    __int128 value = 0;
    for (const char ch : literal) {
        if (ch == '.' && !fractional && any_digit) {
            fractional = true;
            continue;
        }
        if (ch < '0' || ch > '9') return {};
        any_digit = true;
        if (fractional && scale == target_scale) {
            if (ch != '0') return {};
            continue;
        }
        if (fractional) ++scale;
        const int digit = ch - '0';
        if (value > (limit - 1 - digit) / 10) return {};
        value = value * 10 + digit;
    }
    if (!any_digit) return {};
    for (; scale < target_scale; ++scale) {
        if (value > (limit - 1) / 10) return {};
        value *= 10;
    }
    return negative ? -value : value;
}

__int128 uuid_partition_key(const d::hugeint_t &uuid) {
    // UUID manifest summaries follow Java UUID.compareTo, signed high then signed low.
    const int64_t high = uuid.upper ^ INT64_MIN;
    return static_cast<__int128>(high) * (__int128{1} << 64) + (uuid.lower ^ (uint64_t{1} << 63));
}

std::optional<__int128> partition_literal(const lemo::Expression &value, const duckdb::LogicalType &type) {
    using lemo::ExpressionKind;
    if (type.id() == Id::BIGINT) return bigint_literal(value);
    if (type.id() == Id::INTEGER) {
        const auto key = bigint_literal(value->kind == ExpressionKind::Cast &&
            filter_type(value).id() == Id::INTEGER && value->children.size() == 1
            ? value->children.front() : value);
        if (key && *key >= INT32_MIN && *key <= INT32_MAX) return key;
        return {};
    }
    if (type.id() == Id::BOOLEAN && value->kind == ExpressionKind::BooleanLiteral)
        return value->integer != 0;
    if (type.id() == Id::DECIMAL) {
        auto literal = value;
        std::vector<duckdb::LogicalType> casts;
        while (literal->kind == ExpressionKind::Cast && literal->children.size() == 1) {
            auto target = filter_type(literal);
            if (target.id() != Id::DECIMAL) return {};
            casts.push_back(std::move(target));
            literal = literal->children.front();
        }
        if (literal->kind != ExpressionKind::Integer && literal->kind != ExpressionKind::DecimalLiteral &&
            !(literal->kind == ExpressionKind::TextLiteral && !casts.empty())) return {};
        const auto lexeme = literal->kind == ExpressionKind::Integer ? std::to_string(literal->integer) : literal->name;
        if (std::any_of(casts.begin(), casts.end(), [&](const auto &cast) { return !decimal_unscaled(lexeme, cast); }))
            return {};
        return decimal_unscaled(lexeme, type);
    }
    if (type.id() == Id::UUID && value->kind == ExpressionKind::Cast &&
        filter_type(value).id() == Id::UUID && value->children.size() == 1 &&
        value->children.front()->kind == ExpressionKind::TextLiteral) {
        duckdb::hugeint_t uuid;
        if (!duckdb::UUID::FromString(value->children.front()->name, uuid, true)) return {};
        return uuid_partition_key(uuid);
    }
    if (type.id() == Id::TIME && value->kind == ExpressionKind::Cast &&
        filter_type(value).id() == Id::TIME && value->children.size() == 1 &&
        value->children.front()->kind == ExpressionKind::TextLiteral) {
        const auto &text = value->children.front()->name;
        duckdb::idx_t position = 0;
        duckdb::dtime_t time;
        if (!duckdb::Time::TryConvertTime(text.data(), text.size(), position, time, true) ||
            position != text.size() || time.value < 0 || time.value >= 86400000000LL) return {};
        return time.value;
    }
    if ((type.id() == Id::FLOAT || type.id() == Id::DOUBLE) &&
        value->kind == ExpressionKind::DoubleLiteral && filter_type(value).id() == type.id()) {
        const bool single = type.id() == Id::FLOAT;
        const auto key = duckdb::Value(value->name).DefaultTryCastAs(type);
        if (!key) return {};
        if (single) return lemo::float_equality_key(key->GetValueUnsafe<float>());
        return lemo::float_equality_key(key->GetValueUnsafe<double>());
    }
    if ((type.id() == Id::TIMESTAMP || type.id() == Id::TIMESTAMP_TZ) &&
        value->kind == ExpressionKind::Cast && filter_type(value).id() == type.id() &&
        value->children.size() == 1 && value->children.front()->kind == ExpressionKind::TextLiteral) {
        const auto &text = value->children.front()->name;
        const bool zoned = type.id() == Id::TIMESTAMP_TZ;
        if (zoned && (text.size() < 3 || text.compare(text.size() - 3, 3, "+00") != 0)) return {};
        duckdb::timestamp_t time;
        if (duckdb::Timestamp::TryConvertTimestamp(text.data(), text.size(), time, zoned) !=
                duckdb::TimestampCastResult::SUCCESS || !time.IsFinite())
            return {};
        return time.value;
    }
    if (type.id() != Id::DATE || value->kind != ExpressionKind::Cast ||
        filter_type(value).id() != Id::DATE || value->children.size() != 1 ||
        value->children.front()->kind != ExpressionKind::TextLiteral) return {};
    const auto &text = value->children.front()->name;
    duckdb::idx_t position = 0;
    duckdb::date_t date;
    bool special = false;
    if (duckdb::Date::TryConvertDate(text.data(), text.size(), position, date, special, true) !=
            duckdb::DateCastResult::SUCCESS || special || position != text.size()) return {};
    return date.days;
}

using PartitionDomain = lemo::IcebergPartitionDomain;

PartitionDomain intersect_domains(const PartitionDomain &left, const PartitionDomain &right) {
    PartitionDomain result{{}, left.includes_null && right.includes_null, {}};
    if (left.text_values && right.text_values) {
        auto &values = result.text_values.emplace();
        std::set_intersection(left.text_values->begin(), left.text_values->end(),
            right.text_values->begin(), right.text_values->end(), std::inserter(values, values.end()));
        return result;
    }
    auto a = left.intervals.begin(), b = right.intervals.begin();
    while (a != left.intervals.end() && b != right.intervals.end()) {
        const auto lower = std::max(a->first, b->first);
        const auto upper = std::min(a->second, b->second);
        if (lower <= upper) result.intervals.emplace_back(lower, upper);
        if (a->second < b->second) ++a;
        else ++b;
    }
    return result;
}

PartitionDomain union_domains(const PartitionDomain &left, const PartitionDomain &right) {
    PartitionDomain result{{}, left.includes_null || right.includes_null, {}};
    if (left.text_values && right.text_values) {
        result.text_values = left.text_values;
        result.text_values->insert(right.text_values->begin(), right.text_values->end());
        return result;
    }
    auto a = left.intervals.begin(), b = right.intervals.begin();
    while (a != left.intervals.end() || b != right.intervals.end()) {
        const auto &interval = b == right.intervals.end() ||
            (a != left.intervals.end() && *a < *b) ? *a++ : *b++;
        if (result.intervals.empty() || result.intervals.back().second < interval.first)
            result.intervals.push_back(interval);
        else
            result.intervals.back().second = std::max(result.intervals.back().second, interval.second);
    }
    return result;
}

void intersect_scan_domains(ScanDomains &result, ScanDomains next) {
    for (auto &[source, fields] : next) {
        auto &target = result[source];
        for (auto &[field, domain] : fields) {
            auto [it, inserted] = target.try_emplace(field, domain);
            if (!inserted) it->second = intersect_domains(it->second, domain);
        }
    }
}

ScanDomains union_scan_domains(const ScanDomains &left, const ScanDomains &right) {
    ScanDomains result;
    for (const auto &[source, fields] : left) {
        const auto target = right.find(source);
        if (target == right.end()) continue;
        for (const auto &[field, domain] : fields) {
            const auto other = target->second.find(field);
            if (other != target->second.end()) result[source].emplace(field, union_domains(domain, other->second));
        }
    }
    return result;
}

bool add_byte_literal(PartitionDomain &domain, lemo::Expression literal, Id type) {
    using lemo::ExpressionKind;
    const auto typed_cast = literal->kind == ExpressionKind::Cast && filter_type(literal).id() == type &&
        literal->children.size() == 1;
    if (typed_cast) literal = literal->children.front();
    if (literal->kind != ExpressionKind::TextLiteral || filter_type(literal).id() != Id::VARCHAR) return false;
    if (type == Id::BLOB) {
        if (!typed_cast) return false;
        const auto bytes = duckdb::Value(literal->name).DefaultTryCastAs(duckdb::LogicalType::BLOB);
        if (!bytes) return false;
        domain.text_values->insert(bytes->GetValueUnsafe<std::string>());
    } else {
        domain.text_values->insert(literal->name);
    }
    return true;
}

lemo::Expression partition_column(lemo::Expression value) {
    using lemo::ExpressionKind;
    while (value->kind == ExpressionKind::Cast && value->children.size() == 1) {
        const auto &child = value->children.front();
        const auto target = filter_type(value);
        if (target.id() != Id::DECIMAL) break;
        const auto source = filter_type(child);
        if (source.id() != Id::DECIMAL) break;
        using Decimal = duckdb::DecimalType;
        if (Decimal::GetScale(target) < Decimal::GetScale(source) ||
            Decimal::GetWidth(target) - Decimal::GetScale(target) <
                Decimal::GetWidth(source) - Decimal::GetScale(source)) break;
        value = child;
    }
    return value;
}

constexpr __int128 wide_max = ((__int128{1} << 126) - 1) * 2 + 1;

void reverse_comparison(std::string &operation) {
    if (operation == "<") operation = ">";
    else if (operation == "<=") operation = ">=";
    else if (operation == ">") operation = "<";
    else if (operation == ">=") operation = "<=";
}

std::optional<PartitionDomain> comparison_domain(Id type, const std::string &operation, __int128 key) {
    if ((type == Id::FLOAT || type == Id::DOUBLE || type == Id::UUID) && operation != "=") return {};
    const auto max = (type == Id::DECIMAL || type == Id::UUID) ? wide_max : INT64_MAX;
    const auto min = (type == Id::DECIMAL || type == Id::UUID) ? -wide_max - 1 : INT64_MIN;
    PartitionDomain result;
    if (operation == "=") result.intervals.emplace_back(key, key);
    else if (operation == "<=") result.intervals.emplace_back(min, key);
    else if (operation == ">=") result.intervals.emplace_back(key, max);
    else if (operation == "<") {
        if (key != min) result.intervals.emplace_back(min, key - 1);
    } else if (operation == ">") {
        if (key != max) result.intervals.emplace_back(key + 1, max);
    } else return {};
    return result;
}

bool partition_type(Id type) {
    return type == Id::BIGINT || type == Id::INTEGER || type == Id::DATE || type == Id::BOOLEAN ||
        type == Id::DECIMAL || type == Id::TIMESTAMP || type == Id::TIMESTAMP_TZ || type == Id::FLOAT ||
        type == Id::DOUBLE || type == Id::TIME || type == Id::UUID || type == Id::VARCHAR || type == Id::BLOB;
}

std::optional<PartitionDomain> null_domain(Id type, bool is_null) {
    if (!partition_type(type)) return {};
    PartitionDomain result;
    if (type == Id::VARCHAR || type == Id::BLOB) {
        if (!is_null) return {};
        result.text_values.emplace();
    }
    result.includes_null = is_null;
    if (!is_null) result.intervals.emplace_back(-wide_max - 1, wide_max);
    return result;
}

std::optional<std::pair<lemo::Expression, PartitionDomain>> partition_domain(const lemo::Expression &filter) {
    using lemo::ExpressionKind;
    PartitionDomain result;
    if (filter->kind == ExpressionKind::Compare && filter->children.size() == 2) {
        auto column = filter->children[0], value = filter->children[1];
        auto operation = filter->name;
        if (partition_column(value)->kind == ExpressionKind::Column) {
            std::swap(column, value);
            reverse_comparison(operation);
        }
        column = partition_column(column);
        if (column->kind != ExpressionKind::Column) return {};
        const auto type = filter_type(column);
        if (type.id() == Id::VARCHAR || type.id() == Id::BLOB) {
            result.text_values.emplace();
            if (operation != "=" || !add_byte_literal(result, value, type.id())) return {};
            return std::make_pair(column, std::move(result));
        }
        const auto key = partition_literal(value, type);
        if (!key) return {};
        auto domain = comparison_domain(type.id(), operation, *key);
        if (!domain) return {};
        return std::make_pair(column, std::move(*domain));
    }
    if (filter->children.empty()) return {};
    const auto column = partition_column(filter->children.front());
    if (column->kind != ExpressionKind::Column) return {};
    const auto type = filter_type(column);
    if ((filter->kind == ExpressionKind::IsNull || filter->kind == ExpressionKind::IsNotNull) &&
        filter->children.size() == 1) {
        auto domain = null_domain(type.id(), filter->kind == ExpressionKind::IsNull);
        if (!domain) return {};
        return std::make_pair(column, std::move(*domain));
    }
    if (!partition_type(type.id())) return {};
    const bool text = type.id() == Id::VARCHAR || type.id() == Id::BLOB;
    if (text) result.text_values.emplace();
    if (filter->kind == ExpressionKind::Scalar && filter->name == "in" && filter->children.size() > 1) {
        for (auto it = std::next(filter->children.begin()); it != filter->children.end(); ++it) {
            if ((*it)->kind == ExpressionKind::Null) continue;
            if (text) {
                if (!add_byte_literal(result, *it, type.id())) return {};
                continue;
            }
            const auto key = partition_literal(*it, type);
            if (!key) return {};
            result.intervals.emplace_back(*key, *key);
        }
        std::sort(result.intervals.begin(), result.intervals.end());
        result.intervals.erase(std::unique(result.intervals.begin(), result.intervals.end()), result.intervals.end());
    } else return {};
    return std::make_pair(column, std::move(result));
}

// Bound literals already have the comparison type. No evaluation,
// SQL formatting or narrowing casts are needed for file selection.
std::optional<__int128> bound_partition_key(const d::Value &value) {
    switch (value.type().id()) {
    case Id::BIGINT: return value.GetValue<int64_t>();
    case Id::INTEGER: return value.GetValue<int32_t>();
    case Id::BOOLEAN: return value.GetValue<bool>();
    case Id::FLOAT: return float_equality_key(value.GetValue<float>());
    case Id::DOUBLE: return float_equality_key(value.GetValue<double>());
    case Id::UUID: return uuid_partition_key(value.GetValueUnsafe<d::hugeint_t>());
    case Id::DATE: {
        const auto date = value.GetValue<d::date_t>();
        if (date.IsFinite()) return date.days;
        return {};
    }
    case Id::TIME: {
        const auto time = value.GetValue<d::dtime_t>().value;
        if (time >= 0 && time < 86400000000LL) return time;
        return {};
    }
    case Id::TIMESTAMP:
    case Id::TIMESTAMP_TZ: {
        const auto time = value.GetValue<d::timestamp_t>();
        if (time.IsFinite()) return time.value;
        return {};
    }
    case Id::DECIMAL:
        switch (value.type().InternalType()) {
        case d::PhysicalType::INT16: return value.GetValueUnsafe<int16_t>();
        case d::PhysicalType::INT32: return value.GetValueUnsafe<int32_t>();
        case d::PhysicalType::INT64: return value.GetValueUnsafe<int64_t>();
        case d::PhysicalType::INT128: {
            const auto wide = value.GetValueUnsafe<d::hugeint_t>();
            return static_cast<__int128>(wide.upper) * (__int128{1} << 64) + wide.lower;
        }
        default: return {};
        }
    default: return {};
    }
}

using Kind = d::ExpressionType;
using Class = d::ExpressionClass;

struct BoundComparison {
    size_t ordinal;
    std::string operation;
    d::Value value;
};

std::optional<BoundComparison> bound_comparison(const d::Expression &expr, const DuckDBColumnOrigin &origin) {
    if (expr.GetExpressionClass() != Class::BOUND_FUNCTION) return {};
    std::string operation;
    switch (expr.GetExpressionType()) {
    case Kind::COMPARE_EQUAL: operation = "="; break;
    case Kind::COMPARE_LESSTHAN: operation = "<"; break;
    case Kind::COMPARE_GREATERTHAN: operation = ">"; break;
    case Kind::COMPARE_LESSTHANOREQUALTO: operation = "<="; break;
    case Kind::COMPARE_GREATERTHANOREQUALTO: operation = ">="; break;
    default: return {};
    }
    const auto &args = expr.Cast<d::BoundFunctionExpression>().GetChildren();
    if (args.size() != 2) return {};
    const d::Expression *column = args[0].get(), *literal = args[1].get();
    if (literal->GetExpressionClass() == Class::BOUND_COLUMN_REF) {
        std::swap(column, literal);
        reverse_comparison(operation);
    }
    if (column->GetExpressionClass() != Class::BOUND_COLUMN_REF) return {};
    if (d::BoundCastExpression::IsCast(*literal)) {
        const auto &cast = literal->Cast<d::BoundFunctionExpression>();
        const auto &child = d::BoundCastExpression::Child(cast);
        if (is_duckdb_widened_bigint_literal(cast)) {
            const auto &value = child.Cast<d::BoundConstantExpression>().GetValue();
            if (value.IsNull() || column->GetReturnType() != d::LogicalType::BIGINT) return {};
            return BoundComparison{origin(*column), std::move(operation), value.DefaultCastAs(d::LogicalType::BIGINT)};
        }
        if (!child.GetReturnType().EqualsIncludingCollation(cast.GetReturnType())) return {};
        literal = &child;
    }
    if (literal->GetExpressionClass() != Class::BOUND_CONSTANT) return {};
    const auto &value = literal->Cast<d::BoundConstantExpression>().GetValue();
    if (value.IsNull() || !column->GetReturnType().EqualsIncludingCollation(value.type())) return {};
    return BoundComparison{origin(*column), std::move(operation), value};
}

std::optional<PartitionDomain> bound_domain(const BoundComparison &comparison) {
    const auto &value = comparison.value;
    const auto type = value.type().id();
    if (type == Id::VARCHAR || type == Id::BLOB) {
        if (comparison.operation != "=" || (type == Id::VARCHAR && !d::StringType::GetCollation(value.type()).empty()))
            return {};
        PartitionDomain domain;
        domain.text_values.emplace().insert(value.GetValueUnsafe<std::string>());
        return domain;
    }
    const auto key = bound_partition_key(value);
    if (!key) return {};
    return comparison_domain(type, comparison.operation, *key);
}

using ScanColumn = std::pair<std::string, uint32_t>;

struct ProjectionSourcesView {
    const BoundRelation &left;
    const BoundRelation *right;

    ScanColumn column(size_t ordinal) const {
        const auto width = left.definition.schema.size();
        if (right && ordinal >= width)
            return {right->table, right->definition.schema.at(ordinal - width).id};
        return {left.table, left.definition.schema.at(ordinal).id};
    }
};

ScanDomains bound_scan_domains(const d::Expression &expr, const DuckDBColumnOrigin &origin,
        const ProjectionSourcesView &sources) {
    const auto type = expr.GetExpressionType();
    if (type == Kind::CONJUNCTION_AND || type == Kind::CONJUNCTION_OR) {
        if (expr.GetExpressionClass() != Class::BOUND_CONJUNCTION) return {};
        ScanDomains result;
        bool first = true;
        for (const auto &child : expr.Cast<d::BoundConjunctionExpression>().GetChildren()) {
            auto branch = bound_scan_domains(*child, origin, sources);
            if (first || type == Kind::CONJUNCTION_AND) intersect_scan_domains(result, std::move(branch));
            else result = union_scan_domains(result, branch);
            if (type == Kind::CONJUNCTION_OR && result.empty()) break;
            first = false;
        }
        return result;
    }
    size_t ordinal;
    std::optional<PartitionDomain> domain;
    if (type == Kind::OPERATOR_IS_NULL || type == Kind::OPERATOR_IS_NOT_NULL) {
        if (expr.GetExpressionClass() != Class::BOUND_OPERATOR) return {};
        const auto &args = expr.Cast<d::BoundOperatorExpression>().GetChildren();
        if (args.size() != 1 || args.front()->GetExpressionClass() != Class::BOUND_COLUMN_REF) return {};
        ordinal = origin(*args.front());
        domain = null_domain(args.front()->GetReturnType().id(), type == Kind::OPERATOR_IS_NULL);
    } else {
        const auto comparison = bound_comparison(expr, origin);
        if (!comparison) return {};
        ordinal = comparison->ordinal;
        domain = bound_domain(*comparison);
    }
    ScanDomains result;
    if (domain) {
        const auto [table, field] = sources.column(ordinal);
        result[table].emplace(field, std::move(*domain));
    }
    return result;
}

using EqualScanColumns = std::map<ScanColumn, std::set<ScanColumn>>;

void propagate_scan_domains(ScanDomains &domains, const EqualScanColumns &equalities) {
    std::set<ScanColumn> visited;
    // Bound the additional interval copies when a large domain has many peers.
    size_t remaining_intervals = 100000;
    for (const auto &entry : equalities) {
        const auto &start = entry.first;
        if (!visited.insert(start).second) continue;
        std::vector<ScanColumn> component{start};
        std::optional<PartitionDomain> inferred;
        for (size_t i = 0; i < component.size(); ++i) {
            const auto &[source, field] = component[i];
            const auto source_domains = domains.find(source);
            if (source_domains != domains.end()) {
                const auto domain = source_domains->second.find(field);
                if (domain != source_domains->second.end())
                    inferred = inferred ? intersect_domains(*inferred, domain->second) : domain->second;
            }
            for (const auto &peer : equalities.at(component[i])) {
                if (visited.insert(peer).second) component.push_back(peer);
            }
        }
        if (!inferred || inferred->intervals.size() > remaining_intervals / component.size()) continue;
        remaining_intervals -= inferred->intervals.size() * component.size();
        // Every qualifying row must match all ordinary equality predicates.
        inferred->includes_null = false;
        for (const auto &[source, field] : component) domains[source].insert_or_assign(field, *inferred);
    }
}

} // namespace

ProjectionPrunings projection_prunings(d::LogicalOperator &root, const BoundRelation &left,
        const BoundRelation *right, bool master_scan, bool propagate_join_keys) {
    if (right && left.table == right->table) throw std::invalid_argument("duplicate projection source");
    const ProjectionSourcesView sources{left, right};
    ProjectionPrunings result;
    ScanDomains domains;
    size_t conjuncts = 0;
    const DuckDBFilterVisitor visit = [&](const d::Expression &expr, const DuckDBColumnOrigin &origin) {
        if (master_scan) {
            intersect_scan_domains(domains, bound_scan_domains(expr, origin, sources));
            return;
        }
        // The metadata RPC accepts only one direct BIGINT equality.
        if (++conjuncts > 1) {
            result.clear();
            return;
        }
        const auto match = bound_comparison(expr, origin);
        if (match && match->operation == "=" && match->value.type().id() == Id::BIGINT) {
            const auto [table, field] = sources.column(match->ordinal);
            result[table].equality = MetadataIntegerEquality{field, match->value.GetValue<int64_t>()};
        }
    };
    const auto width = left.definition.schema.size();
    const auto shape = right ? inspect_duckdb_join(root, width, right->definition.schema.size(), visit)
                             : inspect_duckdb_projection(root, width, visit);
    if (!shape || !shape->supports_bound_filter())
        throw std::invalid_argument("unexpected bound projection during file selection");
    if (right && master_scan && propagate_join_keys && shape->join_keys) {
        const auto a = sources.column(shape->join_keys->first);
        const auto b = sources.column(width + shape->join_keys->second);
        propagate_scan_domains(domains, {{a, {b}}, {b, {a}}});
    }
    for (auto &[table, fields] : domains) result[table].partitions = std::move(fields);
    return result;
}

ScanDomains scan_partition_domains(const lemo::NativeQuery &plan, bool propagate_join_keys) {
    using namespace lemo;
    const auto *relations = bound_relations(plan);
    if (!relations || plan.native_blocks.size() != 1 || plan.native_root != 1) return {};
    const auto &block = plan.native_blocks.front();
    if (block.kind != NativeQueryKind::Select || !block.subqueries.empty() ||
        std::any_of(block.joins.begin(), block.joins.end(), [](const auto &join) {
            return join.kind != NativeJoinKind::Inner;
        })) return {};
    std::map<std::string, size_t> occurrences;
    for (const auto &relation : *relations) ++occurrences[relation.table];
    std::map<uint32_t, size_t> inputs;
    for (const auto &input : block.inputs) if (input.source) ++inputs[input.source];
    const auto resolve_column = [&](const Expression &column) -> std::optional<ScanColumn> {
        if (column->kind != ExpressionKind::Column ||
            column->relation_id == 0 || column->relation_id > block.inputs.size()) return {};
        const auto &input = block.inputs[column->relation_id - 1];
        if (input.kind != NativeQueryInputKind::Existing || input.query || input.source == 0 ||
            input.source > relations->size() || inputs.at(input.source) != 1) return {};
        const auto &relation = relations->at(input.source - 1);
        // Fixed descriptors are shared per registered name. An occurrence-local
        // predicate must never narrow another occurrence of the same table.
        if (occurrences.at(relation.table) != 1) return {};
        for (const auto &field : relation.definition.schema)
            if (field.id == column->column_id && field.name == column->name && field.type == column->type)
                return ScanColumn{relation.table, field.id};
        return {};
    };
    EqualScanColumns equalities;
    const auto collect = [&](const auto &self, const Expression &filter, bool conjunctive) -> ScanDomains {
        if (!filter) return {};
        if (filter->kind == ExpressionKind::And) {
            ScanDomains result;
            for (const auto &child : filter->children) intersect_scan_domains(result, self(self, child, conjunctive));
            return result;
        }
        if (filter->kind == ExpressionKind::Or && !filter->children.empty()) {
            auto result = self(self, filter->children.front(), false);
            for (auto it = std::next(filter->children.begin()); it != filter->children.end() && !result.empty(); ++it)
                result = union_scan_domains(result, self(self, *it, false));
            return result;
        }
        if (propagate_join_keys && conjunctive && filter->kind == ExpressionKind::Compare && filter->name == "=" &&
            filter->children.size() == 2 && filter_type(filter->children[0]).id() == Id::BIGINT &&
            filter_type(filter->children[1]).id() == Id::BIGINT) {
            const auto left = resolve_column(filter->children[0]);
            const auto right = resolve_column(filter->children[1]);
            if (left && right && left->first != right->first) {
                equalities[*left].insert(*right);
                equalities[*right].insert(*left);
                return {};
            }
        }
        auto match = partition_domain(filter);
        if (!match) return {};
        const auto column = resolve_column(match->first);
        if (!column) return {};
        ScanDomains result;
        result[column->first].emplace(column->second, std::move(match->second));
        return result;
    };
    auto result = collect(collect, block.filter, true);
    for (const auto &join : block.joins) intersect_scan_domains(result, collect(collect, join.condition, true));
    if (!result.empty()) propagate_scan_domains(result, equalities);
    return result;
}

std::optional<MetadataIntegerEquality> fixed_source_integer_equality(const NativeQuery &plan) {
    std::optional<MetadataIntegerEquality> equality;
    const auto *relations = bound_relations(plan);
    if (relations && relations->size() == 1 &&
        plan.native_blocks.size() == 1 && plan.native_root == 1) {
        const auto &block = plan.native_blocks.front();
        const auto &filter = block.filter;
        if (block.kind == lemo::NativeQueryKind::Select && block.inputs.size() == 1 &&
            block.inputs.front().kind == lemo::NativeQueryInputKind::Existing &&
            block.inputs.front().source == 1 && !block.inputs.front().query &&
            block.joins.size() == 1 && block.join_root == 1 &&
            block.joins.front().source == 1 && block.subqueries.empty()) {
            if (const auto match = bigint_equality(filter); match && match->first->relation_id == 1) {
                const auto &[column, value] = *match;
                const auto &schema = relations->front().definition.schema;
                for (const auto &field : schema) {
                    if (field.id == column->column_id && field.name == column->name &&
                        field.type == column->type)
                        equality = lemo::MetadataIntegerEquality{field.id, value};
                }
            }
        }
    }
    return equality;
}

void restrict_rewrite_sources(TableCatalog &fixed, const std::vector<std::string> &rewrite_files) {
    if (fixed.empty())
        throw std::invalid_argument("rewrite inputs differ from the pinned snapshot");
    auto &input = fixed.begin()->second;
    input.selected_file_rows.reset();
    const std::set<std::string> paths(rewrite_files.begin(), rewrite_files.end());
    auto &uris = input.object_uris;
    uris.erase(std::remove_if(uris.begin(), uris.end(), [&](const auto &uri) { return !paths.count(uri); }), uris.end());
    auto &files = input.files;
    files.erase(std::remove_if(files.begin(), files.end(), [&](const auto &file) {
        return !paths.count(file.string());
    }), files.end());
    if (uris.size() + files.size() != paths.size())
        throw std::invalid_argument("rewrite inputs differ from the pinned snapshot");
}

FixedSourceResolver::FixedSourceResolver(TableCatalog tables, std::map<std::string, std::string> catalog_tables,
    std::optional<Endpoint> catalog_endpoint, std::filesystem::path extensions, bool iceberg_metadata,
    ManagedTarget managed_target)
    : tables_(std::move(tables)), catalog_tables_(std::move(catalog_tables)),
      catalog_endpoint_(std::move(catalog_endpoint)), extensions_(std::move(extensions)),
      iceberg_metadata_(iceberg_metadata),
      managed_target_(std::move(managed_target)) {}

TableDefinition fixed_metadata_source(const MetadataRead &read) {
    TableDefinition result;
    result.schema = read.schema;
    result.parquet_read_schema = read.storage_schema.empty()
        ? managed_storage_schema(read.schema)
        : read.storage_schema;
    result.empty_source = read.files.empty();
    for (const auto &file : read.files) {
        if (file.rfind("hdfs://", 0) == 0 || file.rfind("s3://", 0) == 0) result.object_uris.push_back(file);
        else result.files.emplace_back(file);
    }
    if (read.file_bytes.size() == read.files.size()) {
        for (size_t n = 0; n < read.files.size(); ++n) {
            auto &stats = result.file_statistics[read.files[n]];
            stats.rows_known = false;
            stats.data_bytes = read.file_bytes[n];
            stats.data_bytes_known = stats.data_bytes > 0;
        }
    }
    result.selected_file_rows = read.selected_file_rows;
    result.snapshot = SourceSnapshot{read.table_id, read.revision, read.metadata, read.snapshot};
    return result;
}

TableDefinition FixedSourceResolver::operator()(const std::string &name,
    const std::optional<SourceSnapshot> &snapshot, SourceAccess access,
    const std::shared_ptr<MetadataReadScope> &scope, std::optional<MetadataIntegerEquality> equality,
    bool snapshot_only, const IcebergPartitionDomains &partitions, PartitionFileSelectors *selectors,
    const PlanningCheck &check_cancelled, std::map<std::string, MetadataRead> *observed) const {
    const auto require = [](bool ok, const char *message) {
        if (!ok) throw std::invalid_argument(message);
    };
    const auto revision=snapshot?std::optional<int64_t>(snapshot->catalog_revision):std::nullopt;
    const auto local=tables_.find(name);
    if(local!=tables_.end()){require(!revision,"local source cannot have Catalog revision");return local->second;}
    const auto remote=catalog_tables_.find(name);const auto dynamic=managed_target_(name);
    require(remote!=catalog_tables_.end() || dynamic,"unregistered source");
    if(iceberg_metadata_){
        MetadataClient client(*catalog_endpoint_);
        const auto id=resolve_metadata_table(dynamic?*dynamic:remote->second);
        if(access==SourceAccess::Describe){
            const auto description=snapshot?client.describe_table_version(id,snapshot->metadata_uri,check_cancelled).table:client.describe_table(id,check_cancelled);TableDefinition result;result.schema=description.schema;
            if(dynamic)require(description.ownership=="managed","dynamic source is not managed");
            result.snapshot=SourceSnapshot{description.table_id,description.revision,description.metadata,description.snapshot};return result;
        }
        require(bool(scope),"missing execution read scope");
        auto bound = snapshot;
        std::string expected_id;
        if (!bound) {
            const auto head = client.describe_table(id, check_cancelled);
            expected_id = head.table_id;
            if (head.ownership == "external")
                bound = SourceSnapshot{head.table_id, head.revision, head.metadata, head.snapshot};
        }
        auto read = scope->acquire(id, bound ? bound->catalog_revision : 0,
                                   bound ? bound->table_id : expected_id, equality, snapshot_only, check_cancelled);
        const SourceSnapshot fixed{read.table_id,read.revision,read.metadata,read.snapshot};
        if (bound) require(bound->table_id == fixed.table_id && bound->catalog_revision == fixed.catalog_revision &&
                           bound->metadata_uri == fixed.metadata_uri && bound->snapshot_id == fixed.snapshot_id,
                           "fixed read differs from bound source snapshot");
        if (!read.pinned_iceberg_uuid.empty()) {
            StartupTrace timing("master","query.managed_manifest");
            require(snapshot_only && read.files.empty(),"unexpected snapshot-only metadata reply");
            const CatalogSnapshot manifest{read.pinned_iceberg_uuid,name,read.revision,read.metadata,read.schema};
            const IcebergTableFormat format(extensions_);
            std::unique_ptr<FileIO> io;
            // Only this scan owns the session. Drain the callback before io exits.
            std::shared_ptr<void> io_cancel;
            if (read.metadata.rfind("hdfs://",0)==0) {
                const auto env=[](const char *key){const auto value=get_environment(key);return std::string(value?value:"");};
                io=std::make_unique<HdfsFileIO>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),env("LEMO_STORAGE_HDFS_AUTHORITY"),env("LEMO_STORAGE_HDFS_USER"));
                auto *session = static_cast<HdfsFileIO *>(io.get());
                io_cancel = check_cancelled.subscribe([session] { session->request_stop(); });
            } else if(read.metadata.rfind("s3://",0)==0)io=std::make_unique<S3FileIO>();
            else io=std::make_unique<LocalFileIO>();
            try {
                auto scan=format.plan_pinned(manifest,read.snapshot,*io,partitions,bool(selectors),check_cancelled);
                require(read.storage_schema.empty() || read.storage_schema == scan.table.parquet_read_schema,
                    "metadata storage schema differs from pinned Iceberg layout");
                if (selectors && scan.integer_identity_partition && !scan.file_partition_values.empty()) {
                    using PartitionValues = decltype(scan.file_partition_values);
                    auto values = std::make_shared<const PartitionValues>(std::move(scan.file_partition_values));
                    const auto file_count = scan.table.files.size() + scan.table.object_uris.size();
                    selectors->insert_or_assign(std::make_pair(read.table_id,read.metadata),
                        PartitionFileSelector{*scan.integer_identity_partition,
                        [name,values,file_count](const std::set<int64_t> &keys) {
                            std::set<std::string> excluded;
                            for (const auto &[file,value] : *values)
                                if (!value || !keys.count(*value)) excluded.insert(file);
                            log_planning_decision("planning","iceberg_partition_pruning",[&](auto &record) {
                                record.field("source",name).field("phase","dispatch").field("applied",uint64_t(1))
                                    .field("manifests_read",uint64_t(0)).field("files_selected",file_count-excluded.size());
                            });
                            return excluded;
                        }, fixed, values});
                }
                auto result=std::move(scan.table);
                result.snapshot=fixed;
                return result;
            } catch (const IcebergManifestScanLimit &limit) {
                // Replay the original transaction. A new acquisition
                // could be denied after a concurrent drop or expiry.
                auto fallback = client.begin_read_transaction(id,read.transaction_id,read.revision,read.table_id,{},false,check_cancelled);
                require(fallback.transaction_id == read.transaction_id && fallback.table_id == read.table_id &&
                    fallback.revision == read.revision && fallback.metadata == read.metadata &&
                    fallback.snapshot == read.snapshot && fallback.schema_id == read.schema_id &&
                    fallback.schema == read.schema && fallback.storage_schema == read.storage_schema &&
                    fallback.pinned_iceberg_uuid.empty(),
                    "metadata scan fallback differs from pinned read");
                log_planning_decision("planning","iceberg_manifest_scan_fallback",[&](auto &record) {
                    record.field("source",name).field("reason",limit.what());
                });
                read = std::move(fallback);
            }
        }
        auto result = fixed_metadata_source(read);
        // Preserve the actual transaction and enumerated occurrence bag only
        // for the optional observer. Never reconstruct a pin from a snapshot.
        if (observed) {
            try { observed->emplace(name, std::move(read)); }
            catch (...) { note_log_capture_failure(); }
        }
        return result;
    }
    CatalogClient catalog(*catalog_endpoint_);LocalFileIO io;IcebergTableFormat format(extensions_);
    return ScanPlanner(catalog,format,io).plan(remote->second,revision).table;
}
} // namespace lemo
