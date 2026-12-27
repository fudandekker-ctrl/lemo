#include "lemo/common/temporary_cleanup.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/storage/parquet.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/storage/file_io.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/storage/uri.hpp"
#include <charconv>
#include <unistd.h>
#include <set>
#include <map>
#include <stdexcept>

namespace lemo {
namespace fs = std::filesystem;
namespace {
std::string text_at(duckdb_vector vector, idx_t row) {
    auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row)) throw std::runtime_error("NULL in Parquet schema");
    auto values = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&values[row]), duckdb_string_t_length(values[row])};
}
std::optional<__int128> decimal_endpoint(const std::string &text, LogicalType type) {
    if (text.empty() || type.precision == 0 || type.precision > 38 || type.scale > type.precision) return {};
    const bool negative = text.front() == '-';
    size_t digits = 0, fraction = 0;
    bool after_point = false;
    __int128 unscaled = 0;
    for (size_t i = negative ? 1 : 0; i < text.size(); ++i) {
        const char digit = text[i];
        if (digit == '.' && !after_point && digits) {
            after_point = true;
            continue;
        }
        if (digit < '0' || digit > '9' || ++digits > 39) return {};
        if (after_point) ++fraction;
        // A leading zero is allowed when width equals scale.
        if (digits == 39 && text[negative ? 1 : 0] != '0') return {};
        unscaled = unscaled * 10 + (digit - '0');
    }
    if (!digits || fraction != type.scale || after_point != (type.scale != 0)) return {};
    return negative ? -unscaled : unscaled;
}
LogicalType parse_type(const std::string &text) {
    if (text == "BIGINT") return {};
    if (text == "DATE") return {LogicalTypeId::Date};
    if (text == "UUID") return {LogicalTypeId::Uuid};
    if (text == "BLOB") return {LogicalTypeId::Blob};
    if (text == "TIMESTAMP") return {LogicalTypeId::Timestamp};
    if (text == "TIME") return {LogicalTypeId::Time};
    if (text == "TINYINT") return {LogicalTypeId::TinyInt};
    if (text == "UTINYINT") return {LogicalTypeId::UTinyInt};
    if (text == "USMALLINT") return {LogicalTypeId::USmallInt};
    if (text == "UINTEGER") return {LogicalTypeId::UInteger};
    if (text == "UBIGINT") return {LogicalTypeId::UBigInt};
    if (text == "TIMESTAMP WITH TIME ZONE") return {LogicalTypeId::TimestampTz};
    if (text == "FLOAT" || text == "REAL") return {LogicalTypeId::Float};
    if (text == "DOUBLE") return {LogicalTypeId::Double};
    if (text == "SMALLINT") return {LogicalTypeId::SmallInt};
    if (text == "INTEGER") return {LogicalTypeId::Integer};
    if (text == "VARCHAR") return {LogicalTypeId::Varchar};
    if (text == "BOOLEAN") return {LogicalTypeId::Boolean};
    if (text.rfind("DECIMAL(", 0) == 0 && text.back() == ')') {
        const auto comma = text.find(',', 8);
        if (comma != std::string::npos) {
            uint32_t precision = 0, scale = 0;
            const auto p = std::from_chars(text.data() + 8, text.data() + comma, precision);
            const auto s = std::from_chars(text.data() + comma + 1, text.data() + text.size() - 1, scale);
            if (p.ec == std::errc{} && s.ec == std::errc{} && p.ptr == text.data() + comma && s.ptr == text.data() + text.size() - 1) {
                LogicalType type{LogicalTypeId::Decimal, precision, scale}; type_sql(type); return type;
            }
        }
    }
    throw std::invalid_argument("unsupported Parquet type: " + text);
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto pattern = (fs::temp_directory_path() / "lemo-schema-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("cannot create schema inspection directory");
        path = pattern;
    }
    ~Temporary() { lemo::temporary_cleanup().remove(path); }
};
}
TableStatistics parquet_statistics(DuckDBExecutor &executor, const std::string &location, uint64_t *group_count) {
    TableStatistics result;
    size_t records = 0;
    executor.query("SELECT CAST(num_rows AS VARCHAR), CAST(file_size_bytes AS VARCHAR), CAST(num_row_groups AS VARCHAR) FROM parquet_file_metadata(" +
        sql_string(location) + ")", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            if (++records != 1) throw std::runtime_error("expected one Parquet footer");
            const auto value = [&](idx_t column) {
                const auto text = text_at(duckdb_data_chunk_get_vector(chunk, column), row);
                uint64_t number = 0;
                const auto parsed = std::from_chars(text.data(), text.data() + text.size(), number);
                if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) throw std::runtime_error("invalid Parquet statistics");
                return number;
            };
            result.rows = value(0); result.data_bytes = value(1);
            if (group_count) *group_count = value(2);
        }
        return true;
    });
    if (records != 1 || !result.data_bytes) throw std::runtime_error("missing Parquet statistics");
    return result;
}
namespace {
StatisticsEvidence evidence(StatisticsOrigin origin, StatisticsUnavailable why = StatisticsUnavailable::None) { return {origin,why}; }
}
std::vector<ParquetRowGroup> parquet_row_groups(DuckDBExecutor &executor, const std::string &location, uint64_t expected_rows, uint64_t max_groups) {
    if (max_groups > 10000) throw std::invalid_argument("row-group budget exceeds limit");
    if (!max_groups) return {};
    std::vector<ParquetRowGroup> groups;
    uint64_t row_start = 0;
    uint64_t group_count = 0;
    // parquet_metadata emits one record per column, so aggregate columns once
    // per group. Never infer row offsets from compressed byte offsets.
    executor.query("SELECT CAST(row_group_id AS VARCHAR), CAST(MIN(row_group_num_rows) AS VARCHAR), "
        "CAST(MAX(row_group_num_rows) AS VARCHAR), CAST(SUM(total_compressed_size) AS VARCHAR) "
        "FROM parquet_metadata(" + sql_string(location) + ") GROUP BY row_group_id ORDER BY row_group_id",
        [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                const auto value = [&](idx_t column) {
                    const auto text = text_at(duckdb_data_chunk_get_vector(chunk, column), row);
                    uint64_t number = 0;
                    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), number);
                    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
                        throw std::runtime_error("invalid Parquet row group metadata");
                    return number;
                };
                const auto id = value(0), rows = value(1), max_rows = value(2), bytes = value(3);
                if (id != group_count++ || rows != max_rows ||
                    rows > uint64_t(INT64_MAX) - row_start)
                    throw std::runtime_error("invalid Parquet row groups");
                if (group_count <= max_groups) groups.push_back({row_start, rows, bytes});
                row_start += rows;
            }
            return true;
        });
    if (row_start != expected_rows) throw std::runtime_error("Parquet row groups differ from fixed row count");
    // Too much split metadata falls back to a whole-file scan, rather than
    // rejecting a previously readable source or growing planning state unbound.
    if (group_count > max_groups) groups.clear();
    return groups;
}
std::vector<ParquetRowGroup> parquet_row_groups(const fs::path &file, uint64_t expected_rows, uint64_t max_groups) {
    if (max_groups > 10000) throw std::invalid_argument("row-group budget exceeds limit");
    if (!max_groups) return {};
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    return parquet_row_groups(executor, file.string(), expected_rows, max_groups);
}
void collect_parquet_row_groups(ParquetMetadataView source, uint64_t max_groups) {
    if (max_groups > 10000 || source.files.size() > 10000 || !source.object_uris.empty() || !source.file_row_groups.empty())
        throw std::invalid_argument("invalid local row-group collection");
    if (!max_groups || source.files.empty()) return;
    // Validate all fixed identities before opening a metadata session. Even
    // files after budget exhaustion retain their original statistics contract.
    for (const auto &file : source.files)
        if (file.empty() || !source.file_statistics.count(file.string()))
            throw std::invalid_argument("missing fixed local file statistics");
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    std::map<std::string, std::vector<ParquetRowGroup>> collected;
    std::set<fs::path> inspected;
    for (const auto &file : source.files) {
        if (!max_groups) break;
        if (!inspected.insert(file).second) continue;
        if(!source.file_statistics.at(file.string()).rows_known) continue;
        auto groups = parquet_row_groups(executor, file.string(), source.file_statistics.at(file.string()).rows, max_groups);
        if (groups.size() > 1) {
            max_groups -= groups.size();
            collected.emplace(file.string(), std::move(groups));
        }
    }
    source.file_row_groups = std::move(collected);
}
namespace {
void log_footer_collection(std::string_view source_name, size_t files, size_t unique_files, size_t budget_skipped_files,
    uint64_t budget, uint64_t remaining) {
    log_planning_decision("parquet","footer_statistics",[&](LogRecord &record) {
        record.field("file_occurrences",uint64_t(files)).field("unique_files",uint64_t(unique_files))
            .field("budget_skipped_files",uint64_t(budget_skipped_files)).field("entry_budget",budget)
            .field("entries_charged",budget-remaining);
        if(!source_name.empty())record.field("source",std::string(source_name));
    });
}
// Keep only counts that describe the whole chunk. Dictionary cardinality
// excludes NULL. A missing dictionary count cannot be inferred from a span.
std::optional<ParquetGroupDistinct> group_distinct(const LogicalField &field, uint64_t rows,
        std::optional<uint64_t> nulls, std::optional<uint64_t> count,
        std::optional<int64_t> low, std::optional<int64_t> high, bool exact) {
    const auto kind = field.type.kind;
    if (kind != LogicalTypeId::BigInt && kind != LogicalTypeId::Integer &&
        kind != LogicalTypeId::SmallInt && kind != LogicalTypeId::TinyInt) return {};
    if (!nulls || *nulls > rows) return {};
    const auto values = rows - *nulls;
    if (!values) {
        if (count.value_or(0) || low || high) return {};
        return ParquetGroupDistinct{field.id, field.type, *nulls, 0};
    }
    if (low && high && !statistics_valid_range(field.type, *low, *high)) return {};
    if (!exact || !low || !high) {
        low.reset();
        high.reset();
    }
    if (!count && (values == 1 || (low && *low == *high))) count = 1;
    if (!count || !*count || *count > values) return {};
    if (low && ((*count == 1) != (*low == *high) ||
                *count > static_cast<__int128>(*high) - *low + 1)) return {};
    return ParquetGroupDistinct{field.id, field.type, *nulls, *count, low, high};
}

TableStatistics footer_columns(DuckDBExecutor &executor,const std::string &location,const LogicalSchema &schema,
    TableStatistics base,uint64_t &remaining, std::vector<ParquetRowGroup> *groups) {
    std::vector<std::vector<ParquetGroupDistinct>> chunks;
    if (groups) {
        for (auto &group : *groups) group.distinct.clear();
        if (groups->size() <= remaining / std::max<size_t>(1, schema.size())) chunks.resize(groups->size());
    }
    base.columns.clear();base.column_evidence=evidence(StatisticsOrigin::ParquetFooter);
    const auto unknown=[&](StatisticsUnavailable why) {
        for(const auto &field:schema) {
            ColumnStatistics column;column.type=field.type;
            column.ndv_evidence=column.null_evidence=column.width_evidence=column.range_evidence=evidence(StatisticsOrigin::ParquetFooter,why);
            base.columns.emplace(field.id,std::move(column));
        }
    };
    if(schema.size()>256 || !remaining) {base.column_evidence=evidence(StatisticsOrigin::ParquetFooter,StatisticsUnavailable::BudgetExceeded);return base;}
    unknown(StatisticsUnavailable::NotInMetadata);
    if(!base.rows) {
        for(auto &[id,column]:base.columns) {(void)id;column.null_count=0;column.null_evidence=evidence(StatisticsOrigin::Derived);derive_trivial_ndv(column,0);column.range_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::NoNonNullValues);}
        return base;
    }
    struct Accumulator {
        uint64_t rows=0, groups=0; bool nulls=true, range=true, exact=true;
        uint64_t null_count=0;StatisticsUnavailable range_issue=StatisticsUnavailable::IncompleteMetadata;std::optional<uint64_t> ndv;std::optional<int64_t> low,high;
        std::optional<DecimalStatisticsRange> decimal;
    };
    std::vector<Accumulator> columns(schema.size());
    std::map<uint64_t,std::set<uint32_t>> seen;
    std::string dates;
    for(size_t i=0;i<schema.size();++i) if(schema[i].type.kind==LogicalTypeId::Date) {if(!dates.empty())dates+=',';dates+=std::to_string(i);}
    const auto endpoint=[&](const std::string &value) {
        if(dates.empty()) return value;
        return "CASE WHEN column_id IN ("+dates+") THEN CAST(CASE WHEN isfinite(TRY_CAST("+value+" AS DATE)) THEN date_diff('day',DATE '1970-01-01',TRY_CAST("+value+" AS DATE)) END AS VARCHAR) ELSE "+value+" END";
    };
    const auto sql="SELECT CAST(row_group_id AS VARCHAR),CAST(row_group_num_rows AS VARCHAR),CAST(row_group_num_columns AS VARCHAR),"
        "CAST(column_id AS VARCHAR),path_in_schema,CAST(num_values AS VARCHAR),CAST(stats_null_count AS VARCHAR),"+
        endpoint("stats_min_value")+","+endpoint("stats_max_value")+",CAST(min_is_exact AS VARCHAR),CAST(max_is_exact AS VARCHAR),CAST(stats_distinct_count AS VARCHAR),CAST((stats_min_value IS NOT NULL OR stats_max_value IS NOT NULL) AS VARCHAR) FROM parquet_metadata("+
        sql_string(location)+") LIMIT "+std::to_string(remaining+1);
    uint64_t entries=0;bool invalid=false,over_budget=false;
    executor.query(sql,[&](duckdb_data_chunk chunk) {
        const auto optional_text=[&](idx_t col,idx_t row)->std::optional<std::string> {
            auto vector=duckdb_data_chunk_get_vector(chunk,col);auto validity=duckdb_vector_get_validity(vector);
            if(validity && !duckdb_validity_row_is_valid(validity,row)) return {};
            return text_at(vector,row);
        };
        const auto number=[&](idx_t col,idx_t row)->std::optional<uint64_t> {
            const auto text=optional_text(col,row);if(!text)return {};uint64_t value=0;
            const auto parsed=std::from_chars(text->data(),text->data()+text->size(),value);
            if(parsed.ec!=std::errc{} || parsed.ptr!=text->data()+text->size())return {};return value;
        };
        const auto integer=[&](idx_t col,idx_t row)->std::optional<int64_t> {
            const auto text=optional_text(col,row);if(!text)return {};int64_t value=0;
            const auto parsed=std::from_chars(text->data(),text->data()+text->size(),value);
            if(parsed.ec!=std::errc{} || parsed.ptr!=text->data()+text->size())return {};return value;
        };
        for(idx_t row=0;row<duckdb_data_chunk_get_size(chunk);++row) {
            if(++entries>remaining){over_budget=true;continue;}
            const auto group=number(0,row),rows=number(1,row),count=number(2,row),id=number(3,row),values=number(5,row);
            if(!group || !rows || !count || !id || *count!=schema.size() || *id>=schema.size() || !values || *values!=*rows ||
                optional_text(4,row)!=std::optional<std::string>{schema[*id].name} || !seen[*group].insert(uint32_t(*id)).second) {invalid=true;continue;}
            auto &column=columns[*id];if(*rows>UINT64_MAX-column.rows){invalid=true;continue;}
            column.rows+=*rows;++column.groups;
            const auto nulls=number(6,row);
            if(!nulls || *nulls>*rows) column.nulls=false;else column.null_count+=*nulls;
            if(!nulls || *nulls!=*rows) {
                if (schema[*id].type.kind == LogicalTypeId::Decimal) {
                    const auto low_text = optional_text(7, row), high_text = optional_text(8, row);
                    const auto low = low_text ? decimal_endpoint(*low_text, schema[*id].type) : std::nullopt;
                    const auto high = high_text ? decimal_endpoint(*high_text, schema[*id].type) : std::nullopt;
                    if (!low || !high || *low > *high) {
                        column.range = false;
                    } else if (!column.decimal) {
                        column.decimal = DecimalStatisticsRange{*low, *high};
                    } else {
                        column.decimal->minimum = std::min(column.decimal->minimum, *low);
                        column.decimal->maximum = std::max(column.decimal->maximum, *high);
                    }
                } else {
                    const auto low=integer(7,row),high=integer(8,row);
                    if(!low || !high || !statistics_valid_range(schema[*id].type,*low,*high)) {
                        column.range=false;
                        if(!statistics_range_type(schema[*id].type)) column.range_issue=StatisticsUnavailable::UnsupportedType;
                        else if(optional_text(12,row)==std::optional<std::string>{"true"})
                            column.range_issue=schema[*id].type.kind==LogicalTypeId::Date?StatisticsUnavailable::UnsupportedValue:StatisticsUnavailable::InvalidMetadata;
                    }
                    else {column.low=column.low?std::min(*column.low,*low):*low;column.high=column.high?std::max(*column.high,*high):*high;}
                }
                column.exact &= optional_text(9,row)==std::optional<std::string>{"true"} && optional_text(10,row)==std::optional<std::string>{"true"};
            }
            const auto ndv=number(11,row);
            if (!chunks.empty()) {
                if (*group >= chunks.size() || groups->at(*group).rows != *rows) chunks.clear();
                else if (auto fact = group_distinct(schema[*id], *rows, nulls, ndv, integer(7,row), integer(8,row),
                        optional_text(9,row) == std::optional<std::string>{"true"} &&
                        optional_text(10,row) == std::optional<std::string>{"true"}))
                    chunks[*group].push_back(*fact);
            }
            if(column.groups==1 && ndv && *ndv<=*rows-(nulls?*nulls:0)) column.ndv=*ndv;else column.ndv.reset();
        }
        return true;
    });
    remaining=entries>remaining?0:remaining-entries;
    if(invalid || over_budget) {
        base.columns.clear();const auto why=over_budget?StatisticsUnavailable::BudgetExceeded:StatisticsUnavailable::InvalidMetadata;
        base.column_evidence=evidence(StatisticsOrigin::ParquetFooter,why);unknown(why);return base;
    }
    for(size_t i=0;i<schema.size();++i) {
        auto &value=base.columns.at(schema[i].id);const auto &raw=columns[i];
        value.ndv_evidence=evidence(StatisticsOrigin::ParquetFooter,raw.groups>1?StatisticsUnavailable::RequiresScan:StatisticsUnavailable::NotInMetadata);
        value.width_evidence=evidence(StatisticsOrigin::ParquetFooter,
            schema[i].type.kind==LogicalTypeId::Varchar || schema[i].type.kind==LogicalTypeId::Blob?StatisticsUnavailable::RequiresScan:StatisticsUnavailable::NotApplicable);
        if(!raw.groups || raw.rows!=base.rows || seen.size()!=raw.groups) {
            value.null_evidence=value.range_evidence=evidence(StatisticsOrigin::ParquetFooter,StatisticsUnavailable::IncompleteMetadata);continue;
        }
        if(raw.nulls) {value.null_count=raw.null_count;value.null_evidence=evidence(StatisticsOrigin::ParquetFooter);}
        if(raw.groups==1 && raw.ndv) {value.distinct_count=raw.ndv;value.ndv_evidence=evidence(StatisticsOrigin::ParquetFooter);}
        value.range_evidence=evidence(StatisticsOrigin::ParquetFooter,(statistics_range_type(value.type) || value.type.kind == LogicalTypeId::Decimal)?raw.range_issue:StatisticsUnavailable::UnsupportedType);
        if(raw.range && raw.low) {
            value.minimum=raw.low;value.maximum=raw.high;value.range_exact=raw.exact;value.range_evidence=evidence(StatisticsOrigin::ParquetFooter);
        }
        if (raw.range && raw.exact && raw.decimal) {
            value.decimal_range = raw.decimal;
            value.range_evidence = evidence(StatisticsOrigin::ParquetFooter);
            if (!statistics_has_exact_decimal_range(value, value.type)) {
                value.decimal_range.reset();
                value.range_evidence = evidence(StatisticsOrigin::ParquetFooter, StatisticsUnavailable::InvalidMetadata);
            }
        }
        if(value.null_count==std::optional<uint64_t>{base.rows}) {
            value.range_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::NoNonNullValues);
            if(value.type.kind==LogicalTypeId::Varchar || value.type.kind==LogicalTypeId::Blob)value.width_evidence=value.range_evidence;
        }
        if(value.distinct_count && ((!*value.distinct_count && value.null_count && *value.null_count<base.rows) ||
            (value.minimum && uint64_t(*value.maximum)-uint64_t(*value.minimum)!=UINT64_MAX &&
                *value.distinct_count>uint64_t(*value.maximum)-uint64_t(*value.minimum)+1))) {
            const auto type=value.type;value={};value.type=type;
            value.ndv_evidence=value.null_evidence=value.width_evidence=value.range_evidence=evidence(StatisticsOrigin::ParquetFooter,StatisticsUnavailable::InvalidMetadata);
            continue;
        }
        derive_trivial_ndv(value,base.rows);
    }
    if (!chunks.empty() && seen.size() == chunks.size() && entries == chunks.size() * schema.size()) {
        for (size_t g = 0; g < chunks.size(); ++g)
            groups->at(g).distinct = std::move(chunks[g]);
    }
    return base;
}
}
void collect_parquet_file_columns(DuckDBExecutor &executor, const std::string &location,
                                  const LogicalSchema &schema, TableStatistics &file, uint64_t &remaining,
                                  std::vector<ParquetRowGroup> *groups) {
    if (remaining > 10000) throw std::invalid_argument("footer statistics budget exceeds limit");
    if (!file.rows_known || !file.columns.empty()) return;
    // An empty file has no column chunks to charge, but materializing a
    // derived entry per field for every empty file would be unbounded.
    if (!file.rows) return;
    file = footer_columns(executor, location, schema, file, remaining, groups);
}
void collect_parquet_metadata_statistics(ParquetMetadataView source,uint64_t max_entries,std::string_view source_name) {
    if(max_entries>10000) throw std::invalid_argument("footer statistics budget exceeds limit");
    if(!source.statistics) return; // Do not invent rows/bytes when the base facts are absent.
    validate_schema(source.schema);
    if(!source.object_uris.empty() || (source.files.empty() && !source.empty_source)) {
        source.statistics->column_evidence=evidence(StatisticsOrigin::Unknown,StatisticsUnavailable::UnsupportedSource);return;
    }
    if(source.schema.size()>256 || !max_entries) {source.statistics->column_evidence=evidence(StatisticsOrigin::ParquetFooter,StatisticsUnavailable::BudgetExceeded);return;}
    if(source.empty_source) {
        if(!source.files.empty() || (source.statistics->rows_known && source.statistics->rows) || (source.statistics->data_bytes_known && source.statistics->data_bytes))
            throw std::invalid_argument("nonempty metadata for empty source");
        for(const auto &f:source.schema){ColumnStatistics c;c.type=f.type;c.null_count=0;derive_trivial_ndv(c,0);source.statistics->columns.emplace(f.id,c);}return;}
    Temporary temporary;DuckDBExecutor executor((temporary.path/"spill").string());
    auto groups = source.file_row_groups;
    std::map<fs::path,TableStatistics> files;TableStatistics combined;uint64_t remaining=max_entries;
    size_t budget_skipped_files=0;
    for(const auto &file:source.files) {
        if(!files.count(file)) {
            const auto fixed=source.file_statistics.find(file.string());
            if(fixed==source.file_statistics.end()) throw std::invalid_argument("footer statistics require fixed file metadata");
            const auto actual=parquet_statistics(executor,file.string());
            if((fixed->second.rows_known && actual.rows!=fixed->second.rows) || (fixed->second.data_bytes_known && actual.data_bytes!=fixed->second.data_bytes)) throw std::runtime_error("footer statistics differ from fixed source");
            size_t field=0;executor.query("DESCRIBE SELECT * FROM read_parquet("+sql_string(file.string())+", int96_as='struct')",[&](duckdb_data_chunk chunk){
                for(idx_t row=0;row<duckdb_data_chunk_get_size(chunk);++row) {
                    if(field>=source.schema.size() || text_at(duckdb_data_chunk_get_vector(chunk,0),row)!=source.schema[field].name ||
                        parse_type(text_at(duckdb_data_chunk_get_vector(chunk,1),row))!=source.schema[field].type) throw std::runtime_error("footer statistics differ from fixed Schema");
                    ++field;
                }return true;
            });
            if(field!=source.schema.size()) throw std::runtime_error("footer statistics differ from fixed Schema");
            auto it = groups.find(file.string());
            auto stats=footer_columns(executor,file.string(),source.schema,actual,remaining,
                it == groups.end() ? nullptr : &it->second);
            budget_skipped_files+=stats.column_evidence.unavailable==StatisticsUnavailable::BudgetExceeded;
            files.emplace(file,std::move(stats));
        }
        add_statistics(combined,files.at(file));
    }
    if((source.statistics->rows_known && combined.rows!=source.statistics->rows) ||
        (source.statistics->data_bytes_known && combined.data_bytes!=source.statistics->data_bytes)) throw std::runtime_error("footer statistics differ from fixed totals");
    if(files.size()==1) for(auto &[id,column]:combined.columns) {
        const auto &value=files.begin()->second.columns.at(id);column.distinct_count=value.distinct_count;column.ndv_evidence=value.ndv_evidence;
    }
    for(auto &[id,column]:combined.columns) {
        const auto old=source.statistics->columns.find(id);if(old==source.statistics->columns.end())continue;
        if(old->second.type!=column.type) throw std::invalid_argument("provided statistics differ from fixed Schema");
        if(old->second.distinct_count) {column.distinct_count=old->second.distinct_count;column.ndv_evidence=old->second.ndv_evidence;}
        if(old->second.null_count) {column.null_count=old->second.null_count;column.null_evidence=old->second.null_evidence;}
        if(old->second.average_width) {column.average_width=old->second.average_width;column.width_evidence=old->second.width_evidence;}
        if(old->second.common_values) {column.common_values=old->second.common_values;column.frequency_evidence=old->second.frequency_evidence;}
        if(old->second.minimum) {column.minimum=old->second.minimum;column.maximum=old->second.maximum;column.range_exact=old->second.range_exact;column.range_evidence=old->second.range_evidence;}
    }
    if(!source.statistics->rows_known) {source.statistics->rows=combined.rows;source.statistics->rows_known=true;}
    if(!source.statistics->data_bytes_known) {source.statistics->data_bytes=combined.data_bytes;source.statistics->data_bytes_known=true;}
    source.file_row_groups = std::move(groups);
    source.statistics->columns=std::move(combined.columns);source.statistics->column_evidence=combined.column_evidence;
    log_footer_collection(source_name,source.files.size(),files.size(),budget_skipped_files,max_entries,remaining);
}
ParquetSourceMetadata inspect_parquet_files(const std::vector<fs::path> &files,std::string_view source_name) {
    if (files.empty() || files.size() > 10000) throw std::invalid_argument("invalid table file count");
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    ParquetSourceMetadata result;
    std::set<fs::path> inspected;
    std::map<fs::path, TableStatistics> statistics;
    result.statistics = TableStatistics{};
    uint64_t remaining_groups = 10000;
    for (const auto &file : files) {
        if (file.empty()) throw std::invalid_argument("empty table path");
        const auto path = fs::absolute(file).lexically_normal();
        if (!fs::is_regular_file(path)) throw std::invalid_argument("missing table file: " + path.string());
        result.files.push_back(path);
        if (!statistics.count(path)) statistics.emplace(path, parquet_statistics(executor, path.string()));
        result.file_statistics.emplace(path.string(), statistics.at(path));
        if (!inspected.count(path) && remaining_groups) {
            auto groups = parquet_row_groups(executor, path.string(), statistics.at(path).rows, remaining_groups);
            if (groups.size() > 1) {
                remaining_groups -= groups.size();
                result.file_row_groups.emplace(path.string(), std::move(groups));
            }
        }
        add_statistics(*result.statistics, statistics.at(path));
        if (!inspected.insert(path).second) continue; // Preserve bag input multiplicity, inspect once.
        LogicalSchema schema;
        // Bind legacy INT96 without converting it to a public TIMESTAMP.
        executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(path.string()) + ", int96_as='struct')", [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                schema.push_back({static_cast<uint32_t>(schema.size() + 1),
                    text_at(duckdb_data_chunk_get_vector(chunk, 0), row),
                    parse_type(text_at(duckdb_data_chunk_get_vector(chunk, 1), row)), true});
            }
            return true;
        });
        validate_schema(schema);
        if (result.schema.empty()) result.schema = std::move(schema);
        else if (result.schema != schema) throw std::invalid_argument("inconsistent Parquet schema: " + path.string());
    }
    collect_parquet_metadata_statistics(parquet_metadata_view(result),10000,source_name);
    return result;
}
ParquetSourceMetadata inspect_shared_parquet_files(const std::vector<fs::path> &files,std::string_view source_name) {
    auto result = inspect_parquet_files(files,source_name);
    std::map<std::string, TableStatistics> statistics;
    std::map<std::string, std::vector<ParquetRowGroup>> groups;
    for (const auto &file : result.files) {
        const auto uri = "file://" + file.string();
        validate_object_uri(uri);
        result.object_uris.push_back(uri);
        statistics.emplace(uri, result.file_statistics.at(file.string()));
        const auto found = result.file_row_groups.find(file.string());
        if (found != result.file_row_groups.end()) groups.emplace(uri, found->second);
    }
    result.files.clear();
    result.file_statistics = std::move(statistics);
    result.file_row_groups = std::move(groups);
    return result;
}
ParquetSourceMetadata inspect_parquet_objects(const std::vector<std::string> &uris, const FileIO &io,
                                             uint64_t max_entries, std::string_view source_name) {
    if (uris.empty() || uris.size() > 10000) throw std::invalid_argument("invalid table file count");
    if (max_entries > 10000) throw std::invalid_argument("footer statistics budget exceeds limit");
    // Validate the whole fixed input before starting remote I/O.
    std::vector<std::string> identities;
    for (const auto &uri : uris) {
        validate_object_uri(uri);
        identities.push_back(io.canonical_uri(uri));
    }
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    configure_file_io_engine(io, executor);
    ParquetSourceMetadata result;
    result.statistics = TableStatistics{};
    uint64_t remaining_groups = 10000;
    uint64_t remaining_entries = max_entries;
    size_t budget_skipped_files=0;
    for (const auto &identity : identities) {
        if (!result.file_statistics.count(identity)) {
            const auto location = io.scan_location(identity);
            LogicalSchema schema;
            executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(location) + ", int96_as='struct')", [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row)
                    schema.push_back({static_cast<uint32_t>(schema.size() + 1),
                        text_at(duckdb_data_chunk_get_vector(chunk, 0), row),
                        parse_type(text_at(duckdb_data_chunk_get_vector(chunk, 1), row)), true});
                return true;
            });
            validate_schema(schema);
            if (result.schema.empty()) result.schema = std::move(schema);
            else if (result.schema != schema) throw std::invalid_argument("inconsistent remote Parquet schema");
            const auto statistics = parquet_statistics(executor, location);
            if (remaining_groups) {
                auto groups = parquet_row_groups(executor, location, statistics.rows, remaining_groups);
                if (groups.size() > 1) {
                    remaining_groups -= groups.size();
                    result.file_row_groups.emplace(identity, std::move(groups));
                }
            }
            auto it = result.file_row_groups.find(identity);
            auto stats=footer_columns(executor, location, result.schema, statistics, remaining_entries,
                it == result.file_row_groups.end() ? nullptr : &it->second);
            budget_skipped_files+=stats.column_evidence.unavailable==StatisticsUnavailable::BudgetExceeded;
            result.file_statistics.emplace(identity,std::move(stats));
        }
        result.object_uris.push_back(identity);
        add_statistics(*result.statistics, result.file_statistics.at(identity));
    }
    // Repeated occurrences change rows/null counts, not the distinct values of
    // the single immutable file. Multiple files have no additive NDV proof.
    if (result.file_statistics.size() == 1) {
        const auto &file = result.file_statistics.begin()->second;
        for (auto &[id, column] : result.statistics->columns) {
            column.distinct_count = file.columns.at(id).distinct_count;
            column.ndv_evidence = file.columns.at(id).ndv_evidence;
        }
    }
    log_footer_collection(source_name,identities.size(),result.file_statistics.size(),budget_skipped_files,max_entries,remaining_entries);
    return result;
}
} // namespace lemo
