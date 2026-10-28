#include "cspark/table/table.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/uri.hpp"
#include <charconv>
#include <cstdlib>
#include <unistd.h>
#include <set>
#include <map>
#include <limits>
#include <cmath>
#include <stdexcept>

namespace cspark {
namespace fs = std::filesystem;
namespace {
std::string text_at(duckdb_vector vector, idx_t row) {
    auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row)) throw std::runtime_error("NULL in Parquet schema");
    auto values = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&values[row]), duckdb_string_t_length(values[row])};
}
DataType parse_type(const std::string &text) {
    if (text == "BIGINT") return {};
    if (text == "DATE") return {TypeKind::Date};
    if (text == "UUID") return {TypeKind::Uuid};
    if (text == "BLOB") return {TypeKind::Blob};
    if (text == "TIMESTAMP") return {TypeKind::Timestamp};
    if (text == "TIME") return {TypeKind::Time};
    if (text == "TINYINT") return {TypeKind::TinyInt};
    if (text == "UTINYINT") return {TypeKind::UTinyInt};
    if (text == "USMALLINT") return {TypeKind::USmallInt};
    if (text == "UINTEGER") return {TypeKind::UInteger};
    if (text == "UBIGINT") return {TypeKind::UBigInt};
    if (text == "TIMESTAMP WITH TIME ZONE") return {TypeKind::TimestampTz};
    if (text == "FLOAT" || text == "REAL") return {TypeKind::Float};
    if (text == "DOUBLE") return {TypeKind::Double};
    if (text == "SMALLINT") return {TypeKind::SmallInt};
    if (text == "INTEGER") return {TypeKind::Integer};
    if (text == "VARCHAR") return {TypeKind::Varchar};
    if (text == "BOOLEAN") return {TypeKind::Boolean};
    if (text.rfind("DECIMAL(", 0) == 0 && text.back() == ')') {
        const auto comma = text.find(',', 8);
        if (comma != std::string::npos) {
            uint32_t precision = 0, scale = 0;
            const auto p = std::from_chars(text.data() + 8, text.data() + comma, precision);
            const auto s = std::from_chars(text.data() + comma + 1, text.data() + text.size() - 1, scale);
            if (p.ec == std::errc{} && s.ec == std::errc{} && p.ptr == text.data() + comma && s.ptr == text.data() + text.size() - 1) {
                DataType type{TypeKind::Decimal, precision, scale}; type_sql(type); return type;
            }
        }
    }
    throw std::invalid_argument("unsupported Parquet type: " + text);
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto pattern = (fs::temp_directory_path() / "cspark-schema-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("cannot create schema inspection directory");
        path = pattern;
    }
    ~Temporary() { std::error_code error; fs::remove_all(path, error); }
};
}
TableStatistics parquet_statistics(DuckDBExecutor &executor, const std::string &location) {
    TableStatistics result;
    size_t records = 0;
    executor.query("SELECT CAST(num_rows AS VARCHAR), CAST(file_size_bytes AS VARCHAR) FROM parquet_file_metadata(" +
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
        }
        return true;
    });
    if (records != 1 || !result.data_bytes) throw std::runtime_error("missing Parquet statistics");
    return result;
}
namespace {
StatisticsEvidence evidence(StatisticsOrigin origin, StatisticsUnavailable why = StatisticsUnavailable::None) { return {origin,why}; }
void derive_simple_ndv(ColumnStatistics &column, uint64_t rows) {
    if (!rows || column.null_count==std::optional<uint64_t>{rows}) {
        column.distinct_count=0;column.ndv_evidence=evidence(StatisticsOrigin::Derived);
    } else if (column.null_count && *column.null_count<rows && column.minimum && column.minimum==column.maximum) {
        column.distinct_count=1;column.ndv_evidence=evidence(StatisticsOrigin::Derived);
    }
}
ColumnStatistics combine_columns(const ColumnStatistics &left,const ColumnStatistics &right,uint64_t lrows,uint64_t rrows) {
    ColumnStatistics result;result.type=left.type;
    const auto incomplete=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::IncompleteMetadata);
    result.ndv_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::RequiresScan);
    result.null_evidence=result.range_evidence=incomplete;
    result.width_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::RequiresScan);
    const auto missing=[](StatisticsEvidence a,StatisticsEvidence b) {
        for(auto why:{StatisticsUnavailable::BudgetExceeded,StatisticsUnavailable::InvalidMetadata,StatisticsUnavailable::UnsupportedType,
            StatisticsUnavailable::UnsupportedSource,StatisticsUnavailable::NotInMetadata,StatisticsUnavailable::NotCollected})
            if(a.unavailable==why || b.unavailable==why)return why;
        return StatisticsUnavailable::IncompleteMetadata;
    };
    result.null_evidence=evidence(StatisticsOrigin::Derived,missing(left.null_evidence,right.null_evidence));
    result.range_evidence=evidence(StatisticsOrigin::Derived,missing(left.range_evidence,right.range_evidence));
    if (left.type!=right.type) return result;
    if (left.null_count && right.null_count && *left.null_count<=lrows && *right.null_count<=rrows) {
        result.null_count=*left.null_count+*right.null_count;result.null_evidence=evidence(StatisticsOrigin::Derived);
    }
    const bool ln=left.null_count==std::optional<uint64_t>{lrows},rn=right.null_count==std::optional<uint64_t>{rrows};
    if ((left.minimum || ln) && (right.minimum || rn)) {
        if (left.minimum && right.minimum) {
            result.minimum=std::min(*left.minimum,*right.minimum);result.maximum=std::max(*left.maximum,*right.maximum);
        } else if (left.minimum) {result.minimum=left.minimum;result.maximum=left.maximum;}
        else if (right.minimum) {result.minimum=right.minimum;result.maximum=right.maximum;}
        result.range_exact=(!left.minimum || left.range_exact) && (!right.minimum || right.range_exact);
        result.range_evidence=evidence(StatisticsOrigin::Derived,result.minimum?StatisticsUnavailable::None:StatisticsUnavailable::NoNonNullValues);
    }
    // Do not add distinct counts or average compressed/uncompressed chunk bytes.
    // Exact whole-bag scans are deliberately separate from footer composition.
    derive_simple_ndv(result,lrows+rrows);
    return result;
}
}
void add_statistics(TableStatistics &total, const TableStatistics &file) {
    if ((total.rows_known && file.rows_known && file.rows>UINT64_MAX-total.rows) ||
        (total.data_bytes_known && file.data_bytes_known && file.data_bytes>UINT64_MAX-total.data_bytes))
        throw std::runtime_error("table statistics overflow");
    if(!total.rows_known || !file.rows_known) {
        total.columns.clear();total.column_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::MissingInput);
    } else if (!total.rows) {total.columns=file.columns;total.column_evidence=file.column_evidence;}
    else if (file.rows) {
        for(auto &[id,column]:total.columns) {
            const auto other=file.columns.find(id);
            if(other!=file.columns.end()) column=combine_columns(column,other->second,total.rows,file.rows);
            else {
                const auto type=column.type;column={};column.type=type;
                column.ndv_evidence=column.null_evidence=column.width_evidence=column.range_evidence=
                    evidence(StatisticsOrigin::Derived,file.column_evidence.unavailable==StatisticsUnavailable::None?
                        StatisticsUnavailable::IncompleteMetadata:file.column_evidence.unavailable);
            }
        }
        // A missing first-file column must not become a full-source fact.
        const auto why=file.column_evidence.unavailable!=StatisticsUnavailable::None?file.column_evidence.unavailable:total.column_evidence.unavailable;
        total.column_evidence=evidence(StatisticsOrigin::Derived,why);
    }
    total.rows_known &= file.rows_known;total.data_bytes_known &= file.data_bytes_known;
    total.rows=total.rows_known?total.rows+file.rows:0;
    total.data_bytes=total.data_bytes_known?total.data_bytes+file.data_bytes:0;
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
void collect_local_row_groups(TableDefinition &source, uint64_t max_groups) {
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
TableStatistics footer_columns(DuckDBExecutor &executor,const fs::path &path,const Schema &schema,
    TableStatistics base,uint64_t &remaining) {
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
        for(auto &[id,column]:base.columns) {(void)id;column.null_count=0;column.null_evidence=evidence(StatisticsOrigin::Derived);derive_simple_ndv(column,0);column.range_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::NoNonNullValues);}
        return base;
    }
    struct Accumulator {
        uint64_t rows=0, groups=0; bool nulls=true, range=true, exact=true;
        uint64_t null_count=0;StatisticsUnavailable range_issue=StatisticsUnavailable::IncompleteMetadata;std::optional<uint64_t> ndv;std::optional<int64_t> low,high;
    };
    std::vector<Accumulator> columns(schema.size());
    std::map<uint64_t,std::set<uint32_t>> seen;
    std::string dates;
    for(size_t i=0;i<schema.size();++i) if(schema[i].type.kind==TypeKind::Date) {if(!dates.empty())dates+=',';dates+=std::to_string(i);}
    const auto endpoint=[&](const std::string &value) {
        if(dates.empty()) return value;
        return "CASE WHEN column_id IN ("+dates+") THEN CAST(CASE WHEN isfinite(TRY_CAST("+value+" AS DATE)) THEN date_diff('day',DATE '1970-01-01',TRY_CAST("+value+" AS DATE)) END AS VARCHAR) ELSE "+value+" END";
    };
    const auto sql="SELECT CAST(row_group_id AS VARCHAR),CAST(row_group_num_rows AS VARCHAR),CAST(row_group_num_columns AS VARCHAR),"
        "CAST(column_id AS VARCHAR),path_in_schema,CAST(num_values AS VARCHAR),CAST(stats_null_count AS VARCHAR),"+
        endpoint("stats_min_value")+","+endpoint("stats_max_value")+",CAST(min_is_exact AS VARCHAR),CAST(max_is_exact AS VARCHAR),CAST(stats_distinct_count AS VARCHAR),CAST((stats_min_value IS NOT NULL OR stats_max_value IS NOT NULL) AS VARCHAR) FROM parquet_metadata("+
        sql_string(path.string())+") LIMIT "+std::to_string(remaining+1);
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
                const auto low=integer(7,row),high=integer(8,row);
                if(!low || !high || !statistics_valid_range(schema[*id].type,*low,*high)) {
                    column.range=false;
                    if(!statistics_range_type(schema[*id].type)) column.range_issue=StatisticsUnavailable::UnsupportedType;
                    else if(optional_text(12,row)==std::optional<std::string>{"true"})
                        column.range_issue=schema[*id].type.kind==TypeKind::Date?StatisticsUnavailable::UnsupportedValue:StatisticsUnavailable::InvalidMetadata;
                }
                else {column.low=column.low?std::min(*column.low,*low):*low;column.high=column.high?std::max(*column.high,*high):*high;}
                column.exact &= optional_text(9,row)==std::optional<std::string>{"true"} && optional_text(10,row)==std::optional<std::string>{"true"};
            }
            const auto ndv=number(11,row);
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
            schema[i].type.kind==TypeKind::Varchar || schema[i].type.kind==TypeKind::Blob?StatisticsUnavailable::RequiresScan:StatisticsUnavailable::NotApplicable);
        if(!raw.groups || raw.rows!=base.rows || seen.size()!=raw.groups) {
            value.null_evidence=value.range_evidence=evidence(StatisticsOrigin::ParquetFooter,StatisticsUnavailable::IncompleteMetadata);continue;
        }
        if(raw.nulls) {value.null_count=raw.null_count;value.null_evidence=evidence(StatisticsOrigin::ParquetFooter);}
        if(raw.groups==1 && raw.ndv) {value.distinct_count=raw.ndv;value.ndv_evidence=evidence(StatisticsOrigin::ParquetFooter);}
        value.range_evidence=evidence(StatisticsOrigin::ParquetFooter,statistics_range_type(value.type)?raw.range_issue:StatisticsUnavailable::UnsupportedType);
        if(raw.range && raw.low) {
            value.minimum=raw.low;value.maximum=raw.high;value.range_exact=raw.exact;value.range_evidence=evidence(StatisticsOrigin::ParquetFooter);
        }
        if(value.null_count==std::optional<uint64_t>{base.rows}) {
            value.range_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::NoNonNullValues);
            if(value.type.kind==TypeKind::Varchar || value.type.kind==TypeKind::Blob)value.width_evidence=value.range_evidence;
        }
        if(value.distinct_count && ((!*value.distinct_count && value.null_count && *value.null_count<base.rows) ||
            (value.minimum && uint64_t(*value.maximum)-uint64_t(*value.minimum)!=UINT64_MAX &&
                *value.distinct_count>uint64_t(*value.maximum)-uint64_t(*value.minimum)+1))) {
            const auto type=value.type;value={};value.type=type;
            value.ndv_evidence=value.null_evidence=value.width_evidence=value.range_evidence=evidence(StatisticsOrigin::ParquetFooter,StatisticsUnavailable::InvalidMetadata);
            continue;
        }
        derive_simple_ndv(value,base.rows);
    }
    return base;
}
}
void collect_parquet_footer_statistics(TableDefinition &source,uint64_t max_entries) {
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
        for(const auto &f:source.schema){ColumnStatistics c;c.type=f.type;c.null_count=0;derive_simple_ndv(c,0);source.statistics->columns.emplace(f.id,c);}return;}
    Temporary temporary;DuckDBExecutor executor((temporary.path/"spill").string());
    std::map<fs::path,TableStatistics> files;TableStatistics combined;uint64_t remaining=max_entries;
    for(const auto &file:source.files) {
        if(!files.count(file)) {
            const auto fixed=source.file_statistics.find(file.string());
            if(fixed==source.file_statistics.end()) throw std::invalid_argument("footer statistics require fixed file metadata");
            const auto actual=parquet_statistics(executor,file.string());
            if((fixed->second.rows_known && actual.rows!=fixed->second.rows) || (fixed->second.data_bytes_known && actual.data_bytes!=fixed->second.data_bytes)) throw std::runtime_error("footer statistics differ from fixed source");
            size_t field=0;executor.query("DESCRIBE SELECT * FROM read_parquet("+sql_string(file.string())+")",[&](duckdb_data_chunk chunk){
                for(idx_t row=0;row<duckdb_data_chunk_get_size(chunk);++row) {
                    if(field>=source.schema.size() || text_at(duckdb_data_chunk_get_vector(chunk,0),row)!=source.schema[field].name ||
                        parse_type(text_at(duckdb_data_chunk_get_vector(chunk,1),row))!=source.schema[field].type) throw std::runtime_error("footer statistics differ from fixed Schema");
                    ++field;
                }return true;
            });
            if(field!=source.schema.size()) throw std::runtime_error("footer statistics differ from fixed Schema");
            files.emplace(file,footer_columns(executor,file,source.schema,actual,remaining));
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
    source.statistics->columns=std::move(combined.columns);source.statistics->column_evidence=combined.column_evidence;
}
void collect_parquet_column_statistics(TableDefinition &source) {
    validate_schema(source.schema);
    if (!source.statistics || !source.statistics->rows_known || !source.statistics->data_bytes_known || !source.object_uris.empty() || source.schema.size() > 256 ||
        source.files.size() > 10000 || (source.empty_source ? !source.files.empty() : source.files.empty()))
        throw std::invalid_argument("column statistics require a fixed local Parquet bag, row statistics and at most 256 columns");
    auto statistics = *source.statistics;
    statistics.columns.clear();statistics.column_evidence=evidence(StatisticsOrigin::FullScan);
    if (source.empty_source) {
        if (statistics.rows || statistics.data_bytes) throw std::invalid_argument("nonempty statistics for empty source");
        for(const auto &field:source.schema) {
            ColumnStatistics column{field.type,0,0,{}};
            column.ndv_evidence=column.null_evidence=evidence(StatisticsOrigin::Derived);
            column.width_evidence=column.range_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::NoNonNullValues);
            statistics.columns.emplace(field.id,column);
        }
        source.statistics = std::move(statistics); return;
    }
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    std::set<fs::path> inspected;
    TableStatistics total;
    std::string files = "[";
    for (const auto &file : source.files) {
        if (file.empty() || !file.is_absolute() || !source.file_statistics.count(file.string()))
            throw std::invalid_argument("missing fixed file identity for column statistics");
        if (files.size() > 1) files += ',';
        files += sql_string(file.string());
        add_statistics(total, source.file_statistics.at(file.string()));
        if (inspected.insert(file).second) {
            const auto footer = parquet_statistics(executor, file.string());
            const auto &fixed = source.file_statistics.at(file.string());
            if (footer.rows != fixed.rows || footer.data_bytes != fixed.data_bytes)
                throw std::runtime_error("analysis differs from fixed file statistics");
            size_t fields = 0;
            executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(file.string()) + ")", [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    if (fields >= source.schema.size() ||
                        text_at(duckdb_data_chunk_get_vector(chunk, 0), row) != source.schema[fields].name ||
                        parse_type(text_at(duckdb_data_chunk_get_vector(chunk, 1), row)) != source.schema[fields].type)
                        throw std::runtime_error("analysis differs from fixed source Schema");
                    ++fields;
                }
                return true;
            });
            if (fields != source.schema.size()) throw std::runtime_error("analysis differs from fixed source Schema");
        }
    }
    if (total.rows != statistics.rows || total.data_bytes != statistics.data_bytes)
        throw std::runtime_error("analysis differs from fixed source totals");
    files += ']';
    std::string sql = "SELECT CAST(COUNT(*) AS VARCHAR)";
    for (const auto &field : source.schema) {
        const auto name = sql_identifier(field.name);
        sql += ", CAST(COUNT(DISTINCT " + name + ") AS VARCHAR), CAST(COUNT(*)-COUNT(" + name + ") AS VARCHAR), ";
        if (field.type.kind == TypeKind::Varchar)
            sql += "CAST(AVG(CAST(octet_length(encode(" + name + ")) AS DOUBLE)) AS VARCHAR)";
        else if (field.type.kind == TypeKind::Blob)
            sql += "CAST(AVG(CAST(octet_length(" + name + ") AS DOUBLE)) AS VARCHAR)";
        else sql += "CAST(NULL AS VARCHAR)";
        for (const auto *aggregate : {"MIN", "MAX"}) {
            if (field.type.kind == TypeKind::Date)
                sql += ", CAST(CASE WHEN COUNT(*) FILTER (WHERE NOT isfinite(" + name + "))=0 THEN " + aggregate +
                    std::string("(date_diff('day', DATE '1970-01-01', ") + name + ")) END AS VARCHAR)";
            else if (statistics_range_type(field.type)) sql += ", CAST(" + std::string(aggregate) + "(" + name + ") AS VARCHAR)";
            else sql += ", CAST(NULL AS VARCHAR)";
        }
    }
    size_t records = 0;
    executor.query(sql + " FROM read_parquet(" + files + ")", [&](duckdb_data_chunk chunk) {
        const auto count = [&](idx_t column, idx_t row) {
            const auto text = text_at(duckdb_data_chunk_get_vector(chunk, column), row);
            uint64_t value = 0;
            const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
            if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) throw std::runtime_error("invalid analyzed count");
            return value;
        };
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            if (++records != 1 || count(0, row) != statistics.rows) throw std::runtime_error("analysis differs from fixed source row count");
            for (size_t i = 0; i < source.schema.size(); ++i) {
                ColumnStatistics column{source.schema[i].type, count(1 + i * 5, row), count(2 + i * 5, row), {}};
                if (*column.null_count > statistics.rows || *column.distinct_count > statistics.rows - *column.null_count)
                    throw std::runtime_error("invalid analyzed column counts");
                auto vector = duckdb_data_chunk_get_vector(chunk, 3 + i * 5);
                auto validity = duckdb_vector_get_validity(vector);
                if (!validity || duckdb_validity_row_is_valid(validity, row)) {
                    const auto text = text_at(vector, row); char *end = nullptr;
                    const auto width = std::strtod(text.c_str(), &end);
                    if (end != text.c_str() + text.size() || !std::isfinite(width) || width < 0)
                        throw std::runtime_error("invalid analyzed average width");
                    column.average_width = width;
                }
                for (unsigned endpoint = 0; endpoint < 2; ++endpoint) {
                    auto values = duckdb_data_chunk_get_vector(chunk, 4 + i * 5 + endpoint);
                    auto valid = duckdb_vector_get_validity(values);
                    if (valid && !duckdb_validity_row_is_valid(valid,row)) continue;
                    const auto text = text_at(values,row); int64_t value = 0;
                    const auto parsed = std::from_chars(text.data(),text.data()+text.size(),value);
                    if (parsed.ec != std::errc{} || parsed.ptr != text.data()+text.size()) throw std::runtime_error("invalid analyzed range endpoint");
                    (endpoint ? column.maximum : column.minimum) = value;
                }
                column.ndv_evidence=column.null_evidence=evidence(StatisticsOrigin::FullScan);
                column.width_evidence=evidence(StatisticsOrigin::FullScan,column.average_width?StatisticsUnavailable::None:
                    (column.type.kind==TypeKind::Varchar || column.type.kind==TypeKind::Blob?StatisticsUnavailable::NoNonNullValues:StatisticsUnavailable::NotApplicable));
                column.range_evidence=evidence(StatisticsOrigin::FullScan,column.minimum?StatisticsUnavailable::None:
                    (statistics_range_type(column.type)?(*column.null_count==statistics.rows?StatisticsUnavailable::NoNonNullValues:StatisticsUnavailable::UnsupportedValue):StatisticsUnavailable::UnsupportedType));
                statistics.columns.emplace(source.schema[i].id, std::move(column));
            }
        }
        return true;
    });
    if (records != 1) throw std::runtime_error("missing analyzed column statistics");
    size_t frequency_columns = 0;
    for (const auto &field : source.schema) {
        auto &column = statistics.columns.at(field.id);
        if (!statistics_frequency_type(field.type)) {
            column.frequency_evidence=evidence(StatisticsOrigin::FullScan,StatisticsUnavailable::UnsupportedType);
            continue;
        }
        if (frequency_columns++ >= max_frequency_columns) {
            column.frequency_evidence=evidence(StatisticsOrigin::FullScan,StatisticsUnavailable::BudgetExceeded);
            continue;
        }
        std::vector<CommonValueFrequency> frequencies;
        const auto name=sql_identifier(field.name);
        executor.query("SELECT CAST("+name+" AS VARCHAR), CAST(COUNT(*) AS VARCHAR) FROM read_parquet("+files+
            ") WHERE "+name+" IS NOT NULL GROUP BY "+name+" ORDER BY COUNT(*) DESC, "+name+" ASC LIMIT "+std::to_string(max_common_values),
            [&](duckdb_data_chunk chunk) {
                for(idx_t row=0;row<duckdb_data_chunk_get_size(chunk);++row) {
                    const auto key=text_at(duckdb_data_chunk_get_vector(chunk,0),row),frequency=text_at(duckdb_data_chunk_get_vector(chunk,1),row);
                    CommonValueFrequency entry;
                    auto k=std::from_chars(key.data(),key.data()+key.size(),entry.value);
                    auto n=std::from_chars(frequency.data(),frequency.data()+frequency.size(),entry.count);
                    if(k.ec!=std::errc{} || k.ptr!=key.data()+key.size() || n.ec!=std::errc{} || n.ptr!=frequency.data()+frequency.size() || !entry.count || frequencies.size()>=max_common_values)
                        throw std::runtime_error("invalid analyzed common-value frequency");
                    frequencies.push_back(entry);
                }
                return true;
            });
        column.common_values=std::move(frequencies);
        column.frequency_evidence=evidence(StatisticsOrigin::FullScan);
    }
    source.statistics = std::move(statistics);
}
TableDefinition discover_parquet_table(const std::vector<fs::path> &files, bool analyze_columns) {
    if (files.empty() || files.size() > 10000) throw std::invalid_argument("invalid table file count");
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    TableDefinition result;
    result.schema.clear();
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
        Schema schema;
        executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(path.string()) + ")", [&](duckdb_data_chunk chunk) {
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
    collect_parquet_footer_statistics(result);
    if (analyze_columns) collect_parquet_column_statistics(result);
    return result;
}
TableDefinition discover_shared_parquet_table(const std::vector<fs::path> &files, bool analyze_columns) {
    auto result = discover_parquet_table(files, analyze_columns);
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
} // namespace cspark
