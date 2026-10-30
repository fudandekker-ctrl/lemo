#include "../../legacy_planning_api.hpp"
#include "cspark/master/relational_statistics.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <iomanip>
#include <sstream>
#include <set>
#include <charconv>
#include <functional>
#include <stdexcept>

namespace cspark {
namespace {
constexpr size_t max_column_hints = 256;
CountEstimate count(uint64_t value, StatisticsKind kind = StatisticsKind::Exact) {
    return {value,kind,{StatisticsOrigin::Derived,StatisticsUnavailable::None}};
}
StatisticsEvidence supplied(StatisticsEvidence value) {
    if(value.origin==StatisticsOrigin::Unknown)value.origin=StatisticsOrigin::Provided;
    value.unavailable=StatisticsUnavailable::None;return value;
}
double default_width(DataType type) {
    switch (type.kind) {
    case TypeKind::Boolean: case TypeKind::TinyInt: case TypeKind::UTinyInt: return 1;
    case TypeKind::SmallInt: case TypeKind::USmallInt: return 2;
    case TypeKind::Integer: case TypeKind::UInteger: case TypeKind::Float: case TypeKind::Date: return 4;
    case TypeKind::Decimal: case TypeKind::Uuid: return 16;
    case TypeKind::Varchar: case TypeKind::Blob: return 0; // Payload remains unknown until measured/proven empty.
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
    const auto result = product<tolerance ? 1 : std::ceil(product-tolerance);
    // Also avoid converting the rounded floating representation of UINT64_MAX.
    return result >= static_cast<long double>(value) ? value : static_cast<uint64_t>(result);
}
void output_size(RelationalStatistics &result, const Schema &schema) {
    if (!result.rows.value) {result.logical_bytes.evidence.unavailable=StatisticsUnavailable::MissingInput;return;}
    if (!*result.rows.value && result.rows.kind == StatisticsKind::Exact) {
        result.logical_bytes = count(0); return;
    }
    // Planning model only: one NULL marker per value plus non-NULL payload.
    // This is neither compressed file bytes nor DuckDB vector/hash-table RAM.
    long double width = 0;
    for (const auto &field : schema) {
        const auto column = result.columns.find(field.id);
        const bool variable=field.type.kind==TypeKind::Varchar || field.type.kind==TypeKind::Blob;
        const bool all_null=column!=result.columns.end() && ((column->second.distinct_count.value==std::optional<uint64_t>{0} &&
            (column->second.distinct_count.kind==StatisticsKind::Exact || column->second.distinct_count.kind==StatisticsKind::UpperBound)) ||
            (column->second.null_count.kind==StatisticsKind::Exact && result.rows.kind==StatisticsKind::Exact && column->second.null_count.value==result.rows.value));
        if(variable && !all_null && (column==result.columns.end() || !column->second.average_width.value)) {
            result.logical_bytes={};result.logical_bytes.evidence.unavailable=StatisticsUnavailable::MissingInput;
            result.reason+="; logical bytes unknown: variable-width payload unavailable";return;
        }
        const auto payload=column!=result.columns.end() && column->second.average_width.value?*column->second.average_width.value:default_width(field.type);
        long double nonnull=all_null?0:1;
        if (!all_null && column != result.columns.end() && column->second.null_count.value && *result.rows.value &&
            column->second.null_count.kind!=StatisticsKind::UpperBound && result.rows.kind!=StatisticsKind::UpperBound)
            nonnull -= std::min<long double>(1, static_cast<long double>(*column->second.null_count.value) / *result.rows.value);
        width += 1 + nonnull * payload;
    }
    const auto bytes = std::ceil(width * *result.rows.value);
    if (std::isfinite(bytes) && bytes < static_cast<long double>(UINT64_MAX))
        result.logical_bytes = count(static_cast<uint64_t>(bytes), StatisticsKind::Estimated);
    else { result.logical_bytes.evidence.unavailable=StatisticsUnavailable::Overflow;result.reason += "; logical size overflow/unknown"; }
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
            result.average_width = {static_cast<double>(expression->name.size()),StatisticsKind::Exact,{StatisticsOrigin::Derived,StatisticsUnavailable::None}};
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
std::optional<int64_t> range_literal(const Expression &e) {
    if (e->kind == ExpressionKind::Integer) return e->integer;
    if (e->kind != ExpressionKind::DateLiteral || e->name.size() != 10 || e->name[4] != '-' || e->name[7] != '-') return {};
    const auto &s = e->name; int year = 0, month = 0, day = 0;
    const auto number = [&](size_t begin, size_t size, int &value) {
        const auto parsed = std::from_chars(s.data()+begin,s.data()+begin+size,value);
        return parsed.ec == std::errc{} && parsed.ptr == s.data()+begin+size;
    };
    if (!number(0,4,year) || !number(5,2,month) || !number(8,2,day) || !year || month<1 || month>12) return {};
    const int days[] = {31,28,31,30,31,30,31,31,30,31,30,31};
    const auto leap = year%4==0 && (year%100!=0 || year%400==0);
    if (day<1 || day>days[month-1]+(month==2 && leap)) return {};
    year -= month<=2; const auto era = year/400, yoe = year-era*400;
    const auto doy = (153*(month+(month>2?-3:9))+2)/5+day-1;
    return int64_t(era)*146097+yoe*365+yoe/4-yoe/100+doy-719468;
}
struct RangeConstraint { uint32_t field; std::string operation; int64_t value; };
std::optional<RangeConstraint> range_constraint(const Expression &e) {
    if (e->kind != ExpressionKind::Compare || (e->name!="<" && e->name!="<=" && e->name!=">" && e->name!=">=")) return {};
    auto column=e->children[0], value=e->children[1]; auto operation=e->name;
    if (column->kind!=ExpressionKind::Column && value->kind==ExpressionKind::Column) {
        std::swap(column,value); operation=operation=="<"?">":operation=="<="?">=":operation==">"?"<":"<=";
    }
    if (column->kind!=ExpressionKind::Column || column->relation_id || !statistics_range_type(column->type)) return {};
    if ((column->type.kind==TypeKind::Date) != (value->kind==ExpressionKind::DateLiteral)) return {};
    const auto literal=range_literal(value); if (!literal) return {};
    return RangeConstraint{column->column_id,operation,*literal};
}
bool intersect_range(const RangeConstraint &part, int64_t &low, int64_t &high) {
    if (part.operation=="<") { if (part.value==INT64_MIN) return false; high=std::min(high,part.value-1); }
    else if (part.operation=="<=") high=std::min(high,part.value);
    else if (part.operation==">") { if (part.value==INT64_MAX) return false; low=std::max(low,part.value+1); }
    else low=std::max(low,part.value);
    return low<=high;
}
struct Selectivity {
    long double fraction = 1;
    std::optional<uint64_t> exact_rows;
    bool preserves_rows = false;
    std::optional<uint64_t> upper_rows = {};
    bool bound_only = false;
};
std::optional<Selectivity> range_selectivity(const Expression &e, const RelationalStatistics &input) {
    std::vector<RangeConstraint> parts;
    std::function<bool(const Expression &,unsigned)> collect = [&](const Expression &value,unsigned depth) {
        if (depth>=64) return false;
        if (value->kind==ExpressionKind::And) {
            for (const auto &child:value->children) if (!collect(child,depth+1)) return false;
            return true;
        }
        const auto part=range_constraint(value); if (!part) return false;
        parts.push_back(*part); return true;
    };
    if (!collect(e,0) || parts.empty()) return {};
    const auto field=parts.front().field;
    if (std::any_of(parts.begin(),parts.end(),[&](const auto &p){return p.field!=field;})) return {};
    const auto found=input.columns.find(field);
    if (found==input.columns.end() || !found->second.minimum || !found->second.maximum) return {};
    const auto &column=found->second;
    auto low=*column.minimum, high=*column.maximum;
    for (const auto &part:parts) if (!intersect_range(part,low,high)) return Selectivity{0,0,false};
    if (!input.rows.value || !column.null_count.value || input.rows.kind==StatisticsKind::UpperBound || column.null_count.kind==StatisticsKind::UpperBound) return {};
    const auto rows=*input.rows.value, nulls=std::min(rows,*column.null_count.value);
    const auto nonnull=rows?static_cast<long double>(rows-nulls)/rows:0;
    const bool full=low==*column.minimum && high==*column.maximum;
    const bool exact=full && input.rows.kind==StatisticsKind::Exact && column.null_count.kind==StatisticsKind::Exact;
    // Typed comparisons establish proofs; floating arithmetic is used only for
    // uniform integer/day interpolation and can never establish exact emptiness.
    const auto span=static_cast<long double>(uint64_t(*column.maximum)-uint64_t(*column.minimum))+1;
    const auto selected=static_cast<long double>(uint64_t(high)-uint64_t(low))+1;
    if (span<=0 || selected<=0) return {};
    return Selectivity{std::clamp<long double>(selected/span,0,1)*nonnull,
        exact?std::optional<uint64_t>{rows-nulls}:std::nullopt,exact && !nulls};
}
void filter_constraints(const Expression &e, RelationalStatistics &result) {
    if (e->kind == ExpressionKind::And) {
        for (const auto &child : e->children) filter_constraints(child, result);
        return;
    }
    if (const auto part=range_constraint(e)) {
        const auto found=result.columns.find(part->field);
        if (found!=result.columns.end()) {
            auto &stats=found->second; stats.null_count=count(0);
            if (stats.minimum && stats.maximum) {
                auto low=*stats.minimum, high=*stats.maximum;
                if (intersect_range(*part,low,high)) { stats.minimum=low; stats.maximum=high; stats.range_kind=StatisticsKind::UpperBound; }
                else { stats.minimum.reset(); stats.maximum.reset(); stats.range_kind=StatisticsKind::Unknown; }
            }
        }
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
    if (null_only) { stats.distinct_count = count(0); stats.null_count = result.rows;
        stats.minimum.reset();stats.maximum.reset();stats.range_kind=StatisticsKind::Unknown; }
    if (nonnull) stats.null_count = count(0);
    if (equality && nonnull) {
        stats.distinct_count = count(1, StatisticsKind::UpperBound);
        if (statistics_range_type(column->type)) if (const auto point=range_literal(value)) {
            stats.minimum=*point;stats.maximum=*point;stats.range_kind=StatisticsKind::UpperBound;
        }
        if (value->kind == ExpressionKind::TextLiteral)
            stats.average_width = {static_cast<double>(value->name.size()),StatisticsKind::Exact,{StatisticsOrigin::Derived,StatisticsUnavailable::None}};
    }
}
std::optional<Selectivity> selectivity(const Expression &e, const RelationalStatistics &input, unsigned depth = 0) {
    if (depth >= 64) return {};
    if (const auto range=range_selectivity(e,input)) return range;
    if (e->kind==ExpressionKind::Compare && (e->children[0]->kind==ExpressionKind::Null || e->children[1]->kind==ExpressionKind::Null)) return Selectivity{0,0,false};
    if (e->kind == ExpressionKind::Null || (e->kind == ExpressionKind::BooleanLiteral && !e->integer)) return Selectivity{0, 0, false};
    if (e->kind == ExpressionKind::BooleanLiteral) return Selectivity{1, {}, true};
    if (e->kind == ExpressionKind::And || e->kind == ExpressionKind::Or) {
        long double probability = e->kind == ExpressionKind::And ? 1 : 0;
        bool known = true, preserve = true;
        std::optional<uint64_t> upper;
        for (const auto &child : e->children) {
            const auto part = selectivity(child, input, depth + 1);
            if (!part) { known = false; preserve = false; continue; }
            if (e->kind == ExpressionKind::And && part->exact_rows == std::optional<uint64_t>{0}) return Selectivity{0, 0, false};
            if (e->kind == ExpressionKind::Or && part->preserves_rows) return Selectivity{1, {}, true};
            if(e->kind==ExpressionKind::And) {
                const auto bound=part->exact_rows?part->exact_rows:part->upper_rows;
                if(bound) upper=upper?std::min(*upper,*bound):*bound;
            }
            preserve &= part->preserves_rows;
            probability = e->kind == ExpressionKind::And ? probability * part->fraction :
                probability + part->fraction - probability * part->fraction;
        }
        if(!known) {
            if(e->kind==ExpressionKind::And && upper) return Selectivity{1,{},false,upper,true};
            return {};
        }
        return Selectivity{std::clamp<long double>(probability,0,1),{},preserve,upper,false};
    }
    bool is_null = e->kind == ExpressionKind::IsNull;
    const bool null_test = is_null || e->kind == ExpressionKind::IsNotNull;
    Expression column, value;
    bool unequal = false, null_safe = false, distinct = false;
    if (null_test) column = e->children[0];
    else if (e->kind == ExpressionKind::Compare && (e->name == "=" || e->name == "<>" || e->name == "!=")) {
        column = e->children[0]; value = e->children[1]; unequal = e->name != "=";
    } else if (e->kind == ExpressionKind::Scalar && e->name == "not" && e->children.size() == 1 &&
        e->children[0]->kind == ExpressionKind::Scalar && e->children[0]->name == "distinct_from") {
        column = e->children[0]->children[0]; value = e->children[0]->children[1]; null_safe = true;
    } else if (e->kind==ExpressionKind::Scalar && e->name=="distinct_from") {
        column=e->children[0];value=e->children[1];null_safe=true;distinct=true;
    } else return {};
    if (value && column->kind != ExpressionKind::Column && value->kind == ExpressionKind::Column) std::swap(column, value);
    if (column->kind != ExpressionKind::Column || column->relation_id != 0 || (value && !literal(value))) return {};
    if (value && value->kind == ExpressionKind::Null) {
        if (!null_safe) return Selectivity{0, 0, false};
        is_null = true;
    }
    const auto found=input.columns.find(column->column_id);
    if(found==input.columns.end()) return {};
    const auto &stats=found->second;
    if(value && statistics_range_type(column->type) && stats.minimum) if(const auto point=range_literal(value)) {
        if(*point<*stats.minimum || *point>*stats.maximum) {
            if(distinct)return Selectivity{1,{},true};
            if(!unequal)return Selectivity{0,0,false};
        }
    }
    if((null_test || (value && value->kind==ExpressionKind::Null)) && stats.null_count.kind==StatisticsKind::Exact && stats.null_count.value==std::optional<uint64_t>{0})
        return (is_null!=distinct)?Selectivity{0,0,false}:Selectivity{1,{},true};
    if((null_test || (value && value->kind==ExpressionKind::Null)) && (is_null!=distinct) && stats.null_count.value && stats.null_count.kind==StatisticsKind::Exact)
        return Selectivity{input.rows.value && *input.rows.value?static_cast<long double>(*stats.null_count.value)/ *input.rows.value:1,stats.null_count.value,false};
    if(!input.rows.value || !stats.null_count.value || input.rows.kind==StatisticsKind::UpperBound || stats.null_count.kind==StatisticsKind::UpperBound) return {};
    const auto rows = *input.rows.value;
    const auto nulls = std::min(rows, *stats.null_count.value);
    if (null_test || (value && value->kind == ExpressionKind::Null)) {
        const auto output = (is_null != distinct) ? nulls : rows - nulls;
        const bool exact = input.rows.kind == StatisticsKind::Exact && stats.null_count.kind == StatisticsKind::Exact;
        return Selectivity{rows ? static_cast<long double>(output) / rows : 0,
            exact ? std::optional<uint64_t>{output} : std::nullopt, false};
    }
    if (value && statistics_range_type(column->type) && stats.minimum) if (const auto point=range_literal(value)) {
        if (*point<*stats.minimum || *point>*stats.maximum) {
            if (distinct) return Selectivity{1,{},true};
            if (!unequal) return Selectivity{0,0,false};
            const bool exact=input.rows.kind==StatisticsKind::Exact && stats.null_count.kind==StatisticsKind::Exact;
            return Selectivity{rows?static_cast<long double>(rows-nulls)/rows:0,exact?std::optional<uint64_t>{rows-nulls}:std::nullopt,false};
        }
    }
    if (!stats.distinct_count.value) return {};
    if (!*stats.distinct_count.value) {
        if (stats.distinct_count.kind==StatisticsKind::Exact && stats.null_count.kind==StatisticsKind::Exact)
            return distinct ? Selectivity{1,{},true} : Selectivity{0,0,false};
        return {};
    }
    const auto nonnull = rows ? static_cast<long double>(rows - nulls) / rows : 0;
    if (e->kind==ExpressionKind::Compare && e->name=="=" && value->kind==ExpressionKind::Integer &&
        value->type==column->type && statistics_frequency_type(column->type) && stats.common_values &&
        input.rows.kind==StatisticsKind::Exact && stats.null_count.kind==StatisticsKind::Exact &&
        stats.distinct_count.kind==StatisticsKind::Exact) {
        uint64_t common_rows=0;
        for(const auto &entry:*stats.common_values) {
            if(entry.value==value->integer)
                return Selectivity{rows?static_cast<long double>(entry.count)/rows:0,{},false};
            common_rows+=entry.count;
        }
        const auto remaining_distinct=*stats.distinct_count.value-stats.common_values->size();
        long double matches=remaining_distinct?static_cast<long double>(rows-nulls-common_rows)/remaining_distinct:0;
        if(!stats.common_values->empty())matches=std::min(matches,static_cast<long double>(stats.common_values->back().count));
        return Selectivity{rows?matches/rows:0,{},false};
    }
    const auto equal = 1.0L / *stats.distinct_count.value;
    const auto fraction=nonnull * (unequal || distinct ? 1-equal : equal);
    return Selectivity{distinct ? 1-nonnull+fraction : fraction, {}, false};
}
RelationalStatistics source_statistics(const BoundRelation &relation, const TableDefinition &actual) {
    const auto &a = actual.snapshot, &b = relation.definition.snapshot;
    if (actual.schema != relation.definition.schema || bool(a) != bool(b) ||
        (a && (a->table_id != b->table_id || a->catalog_revision != b->catalog_revision ||
            a->snapshot_id != b->snapshot_id || a->metadata_uri != b->metadata_uri)))
        throw std::invalid_argument("statistics: stale source Schema/snapshot");
    RelationalStatistics result;
    result.reason = "fixed-source facts; unknown: histogram/frequent-values/joint-NDV/hash-RAM (not implemented)";
    if (actual.statistics) {
        if(actual.statistics->rows_known) {result.rows=count(actual.statistics->rows);result.rows_upper_bound=actual.statistics->rows;}
        if(actual.statistics->data_bytes_known) result.stored_bytes=actual.statistics->data_bytes;
        if (actual.statistics->columns.size() > max_column_hints) throw std::invalid_argument("statistics: column hint budget");
        size_t frequency_columns=0;
        for (const auto &[id, raw] : actual.statistics->columns) {
            const auto field_id = id;
            const auto field = std::find_if(actual.schema.begin(), actual.schema.end(), [&](const auto &f) { return f.id == field_id; });
            const auto rows = actual.statistics->rows;const auto known=actual.statistics->rows_known;
            if (field == actual.schema.end() || raw.type != field->type ||
                (raw.null_count && ((known && *raw.null_count>rows) || (!field->nullable && *raw.null_count))) ||
                (known && raw.distinct_count && *raw.distinct_count>rows-raw.null_count.value_or(0)) ||
                (known && raw.distinct_count && !*raw.distinct_count && ((raw.null_count && *raw.null_count!=rows) || (!field->nullable && rows))) ||
                (raw.average_width && (!std::isfinite(*raw.average_width) || *raw.average_width < 0)))
                throw std::invalid_argument("statistics: invalid fixed-source column hint");
            if (bool(raw.minimum)!=bool(raw.maximum) || (raw.minimum &&
                (!statistics_valid_range(raw.type,*raw.minimum,*raw.maximum) || (known && (!rows || raw.null_count==std::optional<uint64_t>{rows})) || raw.distinct_count==std::optional<uint64_t>{0})))
                throw std::invalid_argument("statistics: invalid fixed-source range");
            if(raw.minimum && raw.distinct_count) {
                const auto span=uint64_t(*raw.maximum)-uint64_t(*raw.minimum);
                if(span!=UINT64_MAX && *raw.distinct_count>span+1) throw std::invalid_argument("statistics: NDV exceeds integer/day domain");
            }
            if(raw.common_values) {
                if(++frequency_columns>max_frequency_columns)throw std::invalid_argument("statistics: frequency column budget");
                if(!known || !raw.null_count || !raw.distinct_count || !statistics_frequency_type(raw.type) ||
                    raw.common_values->size()>max_common_values || raw.common_values->size()>*raw.distinct_count)
                    throw std::invalid_argument("statistics: invalid common-value metadata");
                uint64_t sum=0,previous=UINT64_MAX;int64_t last=INT64_MIN;std::set<int64_t> values;
                for(const auto &entry:*raw.common_values) {
                    if(!entry.count || entry.count>previous || (entry.count==previous && !values.empty() && entry.value<=last) ||
                        !statistics_valid_range(raw.type,entry.value,entry.value) || !values.insert(entry.value).second ||
                        entry.count>rows-*raw.null_count-sum || (raw.minimum && (entry.value<*raw.minimum || entry.value>*raw.maximum)))
                        throw std::invalid_argument("statistics: invalid common-value frequency");
                    sum+=entry.count;previous=entry.count;last=entry.value;
                }
                const auto remaining=*raw.distinct_count-raw.common_values->size();
                if(remaining>rows-*raw.null_count-sum || (!remaining && sum!=rows-*raw.null_count))
                    throw std::invalid_argument("statistics: inconsistent common-value coverage");
            }
            ColumnEstimate column;
            column.distinct_count.evidence=raw.ndv_evidence;column.null_count.evidence=raw.null_evidence;
            column.average_width.evidence=raw.width_evidence;column.range_evidence=raw.range_evidence;
            column.common_values=raw.common_values;column.frequency_evidence=raw.common_values?supplied(raw.frequency_evidence):raw.frequency_evidence;
            column.minimum=raw.minimum;column.maximum=raw.maximum;
            if(raw.minimum) {column.range_kind=raw.range_exact?StatisticsKind::Exact:StatisticsKind::UpperBound;column.range_evidence=supplied(raw.range_evidence);}
            if(raw.distinct_count) {column.distinct_count=count(*raw.distinct_count);column.distinct_count.evidence=supplied(raw.ndv_evidence);}
            if(raw.null_count) {column.null_count=count(*raw.null_count);column.null_count.evidence=supplied(raw.null_evidence);}
            if(raw.average_width) column.average_width={*raw.average_width,StatisticsKind::Exact,supplied(raw.width_evidence)};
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
        auto &column=result.columns[field.id];
        if(actual.statistics && !actual.statistics->columns.count(field.id)) {
            const auto proof=actual.statistics->column_evidence;
            if(!column.distinct_count.value)column.distinct_count.evidence=proof;
            if(!column.null_count.value)column.null_count.evidence=proof;
            if(!column.average_width.value)column.average_width.evidence=proof;
            if(!column.minimum)column.range_evidence=proof;
        }
        if(!field.nullable)column.null_count=count(0);
        if(result.rows.kind==StatisticsKind::Exact && column.null_count.kind==StatisticsKind::Exact && column.null_count.value==result.rows.value) {
            column.distinct_count=count(0);
            if(!column.average_width.value)column.average_width.evidence={StatisticsOrigin::Derived,StatisticsUnavailable::NoNonNullValues};
        } else if(result.rows.kind==StatisticsKind::Exact && column.null_count.kind==StatisticsKind::Exact && column.null_count.value &&
            column.minimum && column.minimum==column.maximum && *column.null_count.value<*result.rows.value && !column.distinct_count.value)
            column.distinct_count=count(1);
        if(!column.average_width.value && field.type.kind!=TypeKind::Varchar && field.type.kind!=TypeKind::Blob)
            column.average_width={default_width(field.type),StatisticsKind::Estimated,{StatisticsOrigin::TypeModel,StatisticsUnavailable::None}};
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
    return static_cast<uint64_t>(value>0 && value<tolerance ? 1 : std::ceil(value-tolerance));
}
// Direct ordinary / NULL-safe equality conjuncts only. Unsupported residuals
// retain a cross-product bound; NULL-safe keys also match the NULL row domains.
struct JoinKey { uint32_t left,right; bool null_safe;
    bool operator==(const JoinKey &other) const { return left==other.left && right==other.right && null_safe==other.null_safe; }
};
bool join_keys(const Expression &e, std::vector<JoinKey> &keys, unsigned depth = 0) {
    if (depth >= 64) return false;
    if (e->kind == ExpressionKind::And) {
        for (const auto &child : e->children) if (!join_keys(child, keys, depth + 1)) return false;
        return true;
    }
    if (e->kind==ExpressionKind::BooleanLiteral && e->integer) return true;
    if (e->kind==ExpressionKind::Compare && e->name=="=" && e->children[0]->kind==ExpressionKind::Integer &&
        e->children[1]->kind==ExpressionKind::Integer && e->children[0]->integer==e->children[1]->integer) return true;
    const bool null_safe=e->kind==ExpressionKind::Scalar && e->name=="not" && e->children.size()==1 &&
        e->children[0]->kind==ExpressionKind::Scalar && e->children[0]->name=="distinct_from";
    if (!null_safe && (e->kind!=ExpressionKind::Compare || e->name!="=")) return false;
    const auto &value=null_safe?e->children[0]:e;
    auto left = value->children[0], right = value->children[1];
    if (left->kind != ExpressionKind::Column || right->kind != ExpressionKind::Column) return false;
    if (left->relation_id == 1) std::swap(left, right);
    if (left->relation_id != 0 || right->relation_id != 1) return false;
    const JoinKey pair{left->column_id,right->column_id,null_safe};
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
    std::vector<JoinKey> keys;
    const bool supported=node.predicate && join_keys(*node.predicate,keys) && !keys.empty();
    bool estimated=supported && left.rows.value && right.rows.value && left.rows.kind!=StatisticsKind::UpperBound && right.rows.kind!=StatisticsKind::UpperBound;
    long double rows=left.rows.value && right.rows.value?static_cast<long double>(*left.rows.value)* *right.rows.value:0;
    std::optional<uint64_t> exact_matches;
    if(supported) for(const auto &[l,r,null_safe]:keys) {
        const auto a=left.columns.find(l),b=right.columns.find(r);
        if(a==left.columns.end() || b==right.columns.end()) {estimated=false;continue;}
        const auto &lc=a->second,&rc=b->second;
        const bool disjoint=lc.minimum && rc.minimum && (*lc.maximum<*rc.minimum || *rc.maximum<*lc.minimum);
        const auto zero_ndv=[](const ColumnEstimate &c) {return c.distinct_count.value==std::optional<uint64_t>{0} &&
            (c.distinct_count.kind==StatisticsKind::Exact || c.distinct_count.kind==StatisticsKind::UpperBound);};
        const auto zero_nulls=[](const ColumnEstimate &c) {return c.null_count.value==std::optional<uint64_t>{0} && c.null_count.kind==StatisticsKind::Exact;};
        const bool empty_nonnull=disjoint || zero_ndv(lc) || zero_ndv(rc);
        if(empty_nonnull && (!null_safe || zero_nulls(lc) || zero_nulls(rc)))exact_matches=0;
        else if(empty_nonnull && keys.size()==1 && lc.null_count.value && rc.null_count.value &&
            lc.null_count.kind==StatisticsKind::Exact && rc.null_count.kind==StatisticsKind::Exact)
            exact_matches=multiply(*lc.null_count.value,*rc.null_count.value);
        if(!estimated || !lc.distinct_count.value || !rc.distinct_count.value || !lc.null_count.value || !rc.null_count.value || lc.null_count.kind==StatisticsKind::UpperBound || rc.null_count.kind==StatisticsKind::UpperBound) {estimated=false;continue;}
        const auto ndv=std::max(*lc.distinct_count.value,*rc.distinct_count.value);
        const auto ln=*left.rows.value-std::min(*left.rows.value,*lc.null_count.value);
        const auto rn=*right.rows.value-std::min(*right.rows.value,*rc.null_count.value);
        const auto nonnull=empty_nonnull?0:(ndv?static_cast<long double>(ln)*rn/ndv:0);
        const auto nulls=null_safe?static_cast<long double>(*lc.null_count.value)* *rc.null_count.value:0;
        rows=std::min(rows,nonnull+nulls);
    }
    if (estimated) {
        if (const auto rounded = rounded_count(rows)) {
            result.rows = count(*rounded, StatisticsKind::Estimated);
            result.reason = "InnerJoin uniform max-NDV/NULL-domain estimate; most selective key, overlap unknown";
        }
    }
    if (exact_matches) { result.rows=count(*exact_matches); result.rows_upper_bound=*exact_matches;
        result.reason="Join proven disjoint/empty non-NULL domain with exact NULL matching"; }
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
        column.common_values.reset();column.frequency_evidence={StatisticsOrigin::Derived,StatisticsUnavailable::NotApplicable};
        if (column.distinct_count.value && column.distinct_count.kind != StatisticsKind::Estimated)
            column.distinct_count.kind = StatisticsKind::UpperBound;
        if (column.null_count.value && *column.null_count.value) column.null_count = {};
        if (column.average_width.value) column.average_width.kind = StatisticsKind::Estimated;
        if (column.minimum) column.range_kind=StatisticsKind::UpperBound;
        if (estimated) for (const auto &key : keys) if (e->column_id == (e->relation_id ? key.right : key.left)) {
            if (!key.null_safe) column.null_count = count(0);
            const auto &other = e->relation_id ? left.columns.at(key.left) : right.columns.at(key.right);
            const bool disjoint=column.minimum && other.minimum && (*column.maximum<*other.minimum || *other.maximum<*column.minimum);
            const bool no_nonnull=disjoint || (column.distinct_count.kind!=StatisticsKind::Estimated && column.distinct_count.value==std::optional<uint64_t>{0}) ||
                (other.distinct_count.kind!=StatisticsKind::Estimated && other.distinct_count.value==std::optional<uint64_t>{0});
            if(key.null_safe && no_nonnull) { column=empty_column();column.null_count=result.rows;continue; }

            const auto kind = column.distinct_count.kind == StatisticsKind::Estimated || other.distinct_count.kind == StatisticsKind::Estimated ?
                StatisticsKind::Estimated : StatisticsKind::UpperBound;
            column.distinct_count = count(std::min(*column.distinct_count.value, *other.distinct_count.value), kind);
        }
        result.columns.emplace(node.schema[i].id, std::move(column));
    }
    return result;
}
std::optional<uint64_t> add_counts(uint64_t a,uint64_t b) {
    if (a>UINT64_MAX-b) return {};return a+b;
}
RelationalStatistics outer_join_statistics(const LocalPlanNode &node,
    const RelationalStatistics &left,const RelationalStatistics &right) {
    auto inner=inner_join_statistics(node,left,right);
    const bool keep_left=node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::FullJoin;
    const bool keep_right=node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin;
    RelationalStatistics result;
    result.reason="OuterJoin match selectivity unknown; preserved-side/cross-product bound";
    const bool left_empty=exact_zero(left),right_empty=exact_zero(right),unmatched=exact_zero(inner);
    if (left_empty || right_empty || unmatched) {
        if (left_empty && !keep_right) result.rows=count(0);
        else if (right_empty && !keep_left) result.rows=count(0);
        else if (left_empty) result.rows=right.rows;
        else if (right_empty) result.rows=left.rows;
        else if (keep_left && keep_right && left.rows.value && right.rows.value && left.rows.kind!=StatisticsKind::UpperBound && right.rows.kind!=StatisticsKind::UpperBound) {
            if (const auto rows=add_counts(*left.rows.value,*right.rows.value)) result.rows=count(*rows,
                left.rows.kind==StatisticsKind::Exact && right.rows.kind==StatisticsKind::Exact?StatisticsKind::Exact:StatisticsKind::Estimated);
        } else if (!(keep_left && keep_right)) result.rows=keep_left?left.rows:right.rows;
        result.reason="OuterJoin proven empty/unmatched input domain";
    } else if (inner.rows.value && inner.rows.kind!=StatisticsKind::UpperBound && left.rows.value && right.rows.value &&
        left.rows.kind!=StatisticsKind::UpperBound && right.rows.kind!=StatisticsKind::UpperBound) {
        const auto l=keep_left?std::max(*left.rows.value,*inner.rows.value):*inner.rows.value;
        const auto r=keep_right?std::max(*right.rows.value,*inner.rows.value):*inner.rows.value;
        if (const auto value=add_counts(l-*inner.rows.value,r)) result.rows=count(*value,StatisticsKind::Estimated);
        result.reason="OuterJoin uniform matches with preserved-side row floor; NULL extension counts unknown";
    }
    if (left_empty) result.rows_upper_bound=keep_right?right.rows_upper_bound:std::optional<uint64_t>{0};
    else if (right_empty) result.rows_upper_bound=keep_left?left.rows_upper_bound:std::optional<uint64_t>{0};
    else if (unmatched) {
        if (keep_left && keep_right && left.rows_upper_bound && right.rows_upper_bound)
            result.rows_upper_bound=add_counts(*left.rows_upper_bound,*right.rows_upper_bound);
        else if (!keep_right) result.rows_upper_bound=left.rows_upper_bound;
        else if (!keep_left) result.rows_upper_bound=right.rows_upper_bound;
    } else if (left.rows_upper_bound && right.rows_upper_bound) {
        if (keep_left && keep_right) {
            if (const auto product=multiply(*left.rows_upper_bound,*right.rows_upper_bound))
                if (const auto sum=add_counts(*left.rows_upper_bound,*right.rows_upper_bound)) result.rows_upper_bound=add_counts(*product,*sum);
        } else result.rows_upper_bound=multiply(keep_left?*left.rows_upper_bound:*right.rows_upper_bound,
            std::max<uint64_t>(1,keep_left?*right.rows_upper_bound:*left.rows_upper_bound));
    }
    if (result.rows.kind==StatisticsKind::Exact) result.rows_upper_bound=result.rows.value;
    if (!result.rows.value && result.rows_upper_bound) result.rows=count(*result.rows_upper_bound,StatisticsKind::UpperBound);
    for (size_t i=0;i<node.expressions.size() && result.columns.size()<max_column_hints;++i) {
        const auto &e=node.expressions[i];if (e->kind!=ExpressionKind::Column) continue;
        const auto &input=e->relation_id?right:left;
        const bool all_null=e->relation_id ? (keep_left && (right_empty || (unmatched && !keep_right))) : (keep_right && (left_empty || (unmatched && !keep_left)));
        ColumnEstimate column;
        if (const auto found=input.columns.find(e->column_id);found!=input.columns.end()) column=found->second;
        if (all_null) { column=empty_column();column.null_count=result.rows; }
        else {
            if (column.distinct_count.value && column.distinct_count.kind!=StatisticsKind::Estimated) column.distinct_count.kind=StatisticsKind::UpperBound;
            if ((e->relation_id?keep_left:keep_right) || (column.null_count.value && *column.null_count.value)) column.null_count={};
            if (column.minimum) column.range_kind=StatisticsKind::UpperBound;
            if (column.average_width.value) column.average_width.kind=StatisticsKind::Estimated;
        }
        result.columns.emplace(node.schema[i].id,std::move(column));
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
    bool exact_group = node.expressions.size()==1;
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
            output.minimum=column.minimum;output.maximum=column.maximum;
            if(column.minimum)output.range_kind=StatisticsKind::UpperBound;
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
const char *origin_name(StatisticsOrigin origin) {
    switch(origin) {
    case StatisticsOrigin::Provided:return "provided";
    case StatisticsOrigin::ParquetFooter:return "parquet-footer";
    case StatisticsOrigin::FullScan:return "full-scan";
    case StatisticsOrigin::Derived:return "derived";
    case StatisticsOrigin::TypeModel:return "type-model";
    default:return "unknown";
    }
}
const char *unavailable_name(StatisticsUnavailable reason) {
    switch(reason) {
    case StatisticsUnavailable::None:return "none";
    case StatisticsUnavailable::NotCollected:return "not-collected";
    case StatisticsUnavailable::NotInMetadata:return "not-in-metadata";
    case StatisticsUnavailable::RequiresScan:return "requires-scan";
    case StatisticsUnavailable::UnsupportedType:return "unsupported-type";
    case StatisticsUnavailable::UnsupportedSource:return "unsupported-source";
    case StatisticsUnavailable::UnsupportedValue:return "unsupported-value";
    case StatisticsUnavailable::IncompleteMetadata:return "incomplete-metadata";
    case StatisticsUnavailable::InvalidMetadata:return "invalid-metadata";
    case StatisticsUnavailable::BudgetExceeded:return "budget-exceeded";
    case StatisticsUnavailable::NoNonNullValues:return "no-non-null-values";
    case StatisticsUnavailable::NotApplicable:return "not-applicable";
    case StatisticsUnavailable::MissingInput:return "missing-input";
    case StatisticsUnavailable::Overflow:return "overflow";
    }
    return "unknown";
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

RelationalStatistics estimate_relational_join(const LocalPlanNode &node,const RelationalStatistics &left,const RelationalStatistics &right) {
    auto result=node.kind==LocalNodeKind::InnerJoin?inner_join_statistics(node,left,right):outer_join_statistics(node,left,right);
    for(auto &[field,column]:result.columns) { (void)field;column.common_values.reset();column.frequency_evidence={StatisticsOrigin::Derived,StatisticsUnavailable::NotApplicable}; }
    if(result.rows_upper_bound==std::optional<uint64_t>{0}) result.rows=count(0);
    if (exact_zero(result)) for (const auto &field:node.schema) if (result.columns.size()<max_column_hints) result.columns[field.id]=empty_column();
    output_size(result,node.schema);return result;
}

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
            if(probability && probability->upper_rows)
                result.rows_upper_bound=result.rows_upper_bound?std::min(*result.rows_upper_bound,*probability->upper_rows):probability->upper_rows;
            if(probability && probability->bound_only) {
                result.rows=count(*result.rows_upper_bound,StatisticsKind::UpperBound);
                result.reason="Filter partial AND evidence; proven row upper bound only";
            } else if (probability && probability->exact_rows) {
                result.rows = count(*probability->exact_rows); result.rows_upper_bound = *probability->exact_rows;
                result.reason = "Filter exact constant/NULL-count selectivity";
            } else if (probability && probability->preserves_rows) {
                result.rows = input.rows; result.reason = "Filter known true; rows preserved";
            } else if (probability && input.rows.value && input.rows.kind != StatisticsKind::UpperBound) {
                result.rows = count(scale(*input.rows.value, probability->fraction), StatisticsKind::Estimated);
                result.reason = "Filter frequency/NDV/range / AND-OR estimate; not a row-count proof";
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
                        metric->evidence={StatisticsOrigin::Derived,StatisticsUnavailable::None};
                    } else if (!probability || !probability->preserves_rows) metric->kind = StatisticsKind::UpperBound;
                }
                if (column.minimum && (!probability || !probability->preserves_rows)) column.range_kind=StatisticsKind::UpperBound;
                if (column.average_width.value && (!probability || !probability->preserves_rows)) column.average_width.kind = StatisticsKind::Estimated;
            }
            filter_constraints(*node.predicate, result);
        }
        if (node.kind==LocalNodeKind::InnerJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin) {
            result = node.kind==LocalNodeKind::InnerJoin ? inner_join_statistics(node,results.at(node.children[0]),results.at(node.children[1])) :
                outer_join_statistics(node,results.at(node.children[0]),results.at(node.children[1]));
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
        if(node.kind!=LocalNodeKind::Input && node.kind!=LocalNodeKind::Project && node.kind!=LocalNodeKind::Sort &&
            node.kind!=LocalNodeKind::PartitionSort && !is_window_node(node.kind))
            for(auto &[field,column]:result.columns) { (void)field; column.common_values.reset();column.frequency_evidence={StatisticsOrigin::Derived,StatisticsUnavailable::NotApplicable}; }
        if(result.rows_upper_bound==std::optional<uint64_t>{0}) result.rows=count(0);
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
    if(!statistics.rows.value)out<<'('<<unavailable_name(statistics.rows.evidence.unavailable)<<')';
    out << " row_upper=";
    if (statistics.rows_upper_bound) out << *statistics.rows_upper_bound; else out << "unknown";
    out << " logical_bytes="; metric(statistics.logical_bytes);
    if(!statistics.logical_bytes.value)out<<'('<<unavailable_name(statistics.logical_bytes.evidence.unavailable)<<')';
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
        if (column.minimum) out << ",range=" << *column.minimum << ".." << *column.maximum << ':' << kind_name(column.range_kind);
        const auto describe_evidence=[&](const char *name,const StatisticsEvidence &proof,bool known) {
            out<<','<<name<<"_source="<<origin_name(known?supplied(proof).origin:proof.origin);
            if(!known)out<<"("<<unavailable_name(proof.unavailable)<<")";
        };
        describe_evidence("ndv",column.distinct_count.evidence,bool(column.distinct_count.value));
        describe_evidence("nulls",column.null_count.evidence,bool(column.null_count.value));
        describe_evidence("width",column.average_width.evidence,bool(column.average_width.value));
        out << " common_values=" << (column.common_values?std::to_string(column.common_values->size()):"unknown");
        describe_evidence("frequency",column.frequency_evidence,bool(column.common_values));
        describe_evidence("range",column.range_evidence,bool(column.minimum));
        out << '}';
    }
    out << " [" << statistics.reason << ']';
    return out.str();
}
} // namespace cspark
