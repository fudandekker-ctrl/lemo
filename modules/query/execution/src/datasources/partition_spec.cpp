// Spark 4.0.1 PartitioningUtils.scala: parsePartitions/parsePartition/resolvePartitions.
// Apache License 2.0. No business row/type execution is implemented here.
#include "lemo/execution/datasources/file_index_provider.hpp"
#include <duckdb/common/string_util.hpp>
#include <algorithm>
#include <set>
namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
constexpr const char *null_partition = "__HIVE_DEFAULT_PARTITION__";
std::string name_key(const std::string &name,bool sensitive) { return sensitive ? name : duckdb::StringUtil::Lower(name); }
struct ParsedPartition { std::string path; std::vector<std::string> names,raw; std::vector<duckdb::LogicalType> types; };
duckdb::LogicalType infer_type(const std::string &raw,const PartitionParseOptions &options,PartitionValueCodec::Ptr codec) {
    if (options.type_inference) {
        if (!codec) throw std::logic_error("native partition type inference provider unavailable");
        for (auto candidate : {PartitionInferenceCandidate::Integer,PartitionInferenceCandidate::Long,
                PartitionInferenceCandidate::IntegralDecimal,PartitionInferenceCandidate::Double,
                PartitionInferenceCandidate::Timestamp,PartitionInferenceCandidate::Date}) {
            if (auto type = codec->infer_candidate(candidate,raw,options.time_zone_id))
                return c::NativeQualification<duckdb::LogicalType>::prepare(std::move(*type));
        }
    }
    return raw == null_partition ? duckdb::LogicalType::SQLNULL : duckdb::LogicalType::VARCHAR;
}
duckdb::LogicalType wider(const duckdb::LogicalType &left,const duckdb::LogicalType &right) {
    using I = duckdb::LogicalTypeId;
    if (left.EqualsIncludingCollation(right)) return left;
    if (left.id() == I::SQLNULL) return right;
    if (right.id() == I::SQLNULL) return left;
    const auto a = left.id(),b = right.id();
    if (a == I::VARCHAR || b == I::VARCHAR) return duckdb::LogicalType::VARCHAR;
    auto numeric = [](I id) { return id == I::INTEGER || id == I::BIGINT || id == I::DECIMAL || id == I::DOUBLE; };
    if (numeric(a) && numeric(b)) {
        if (a == I::DOUBLE || b == I::DOUBLE) {
            const auto other = a == I::DOUBLE ? b : a;
            return other == I::BIGINT || other == I::DECIMAL ? duckdb::LogicalType::VARCHAR : duckdb::LogicalType::DOUBLE;
        }
        if (a == I::DECIMAL || b == I::DECIMAL) {
            auto precision = [](const duckdb::LogicalType &type) -> uint8_t {
                return type.id() == I::DECIMAL ? duckdb::DecimalType::GetWidth(type) : type.id() == I::BIGINT ? 20 : 10;
            };
            // Inferred decimals have scale zero. Native providers must not
            // claim arbitrary extension/computational types as this candidate.
            if ((a == I::DECIMAL && duckdb::DecimalType::GetScale(left) != 0) ||
                (b == I::DECIMAL && duckdb::DecimalType::GetScale(right) != 0)) return duckdb::LogicalType::VARCHAR;
            return duckdb::LogicalType::DECIMAL(std::max(precision(left),precision(right)),0);
        }
        return duckdb::LogicalType::BIGINT;
    }
    if (a == I::DATE && (b == I::TIMESTAMP || b == I::TIMESTAMP_TZ)) return right;
    if (b == I::DATE && (a == I::TIMESTAMP || a == I::TIMESTAMP_TZ)) return left;
    return duckdb::LogicalType::VARCHAR;
}
}
std::string PartitioningUtils::unescape_path_name(const std::string &text) {
    auto hex = [](char c)->int { if (c >= '0' && c <= '9') return c-'0'; if (c >= 'a' && c <= 'f') return c-'a'+10; if (c >= 'A' && c <= 'F') return c-'A'+10; return -1; };
    std::string result;
    for (size_t i = 0; i < text.size(); ++i) {
        if (text[i] == '%' && i+2 < text.size() && hex(text[i+1]) >= 0 && hex(text[i+2]) >= 0) {
            result += static_cast<char>(hex(text[i+1])*16+hex(text[i+2])); i += 2;
        } else result += text[i];
    }
    return result;
}
PartitionSpec PartitioningUtils::parse_partitions(const std::vector<std::string> &paths,
        const std::vector<std::string> &base_paths,const PartitionParseOptions &options,FileIndexProvider::Ptr provider) {
    if (!provider) throw std::logic_error("actual filesystem partition metadata provider unavailable");
    std::map<std::string,c::StructField> supplied;
    if (options.user_schema) for (const auto &field : options.user_schema->fields) supplied.insert_or_assign(name_key(field.name,options.case_sensitive),field);
    auto codec = provider->partition_value_codec();
    std::vector<ParsedPartition> parsed;
    std::set<std::string> discovered_bases;
    const std::set<std::string> bases(base_paths.begin(),base_paths.end());
    for (const auto &path : paths) {
        ParsedPartition part{path,{},{},{}};
        auto current = provider->path_info(path,{});
        bool finished = !current.parent.has_value(),temporary = false;
        while (!finished) {
            if (duckdb::StringUtil::Lower(current.name) == "_temporary") { temporary = true; break; }
            if (bases.count(current.qualified_path)) break;
            const auto equal = current.name.find('=');
            const bool column = equal != std::string::npos;
            if (column) {
                const auto name = unescape_path_name(current.name.substr(0,equal));
                const auto raw = current.name.substr(equal+1);
                if (name.empty() || raw.empty()) throw std::invalid_argument("empty partition name/value in " + current.name);
                part.names.push_back(name); part.raw.push_back(raw);
                auto found = supplied.find(name_key(name,options.case_sensitive));
                part.types.push_back(found == supplied.end() ? infer_type(raw,options,codec) : found->second.data_type);
            }
            finished = (!column && !part.names.empty()) || !current.parent;
            if (!finished) current = provider->path_info(*current.parent,{});
        }
        if (temporary) continue;
        discovered_bases.insert(duckdb::StringUtil::Lower(part.names.empty() ? path : current.qualified_path));
        if (!part.names.empty()) {
            std::reverse(part.names.begin(),part.names.end()); std::reverse(part.raw.begin(),part.raw.end()); std::reverse(part.types.begin(),part.types.end());
            parsed.push_back(std::move(part));
        }
    }
    if (parsed.empty()) return {};
    if (!options.ignore_invalid_partition_paths && discovered_bases.size() != 1)
        throw std::invalid_argument("conflicting directory structures in partition metadata");
    const auto &first = parsed.front();
    for (const auto &part : parsed) {
        if (part.names.size() != first.names.size()) throw std::invalid_argument("conflicting partition column names: " + part.path);
        for (size_t i = 0; i < part.names.size(); ++i) if (name_key(part.names[i],options.case_sensitive) != name_key(first.names[i],options.case_sensitive))
            throw std::invalid_argument("conflicting partition column names: " + part.path);
    }
    std::vector<duckdb::LogicalType> types = first.types;
    for (size_t i = 0; i < types.size(); ++i) for (size_t p = 1; p < parsed.size(); ++p) types[i] = wider(types[i],parsed[p].types[i]);
    PartitionSpec result;
    for (size_t i = 0; i < types.size(); ++i) {
        auto found = supplied.find(name_key(first.names[i],options.case_sensitive));
        result.partition_columns.fields.push_back({found != supplied.end() && !options.case_sensitive ? found->second.name : first.names[i],
            found != supplied.end() ? found->second.data_type : types[i],true,{},{}});
    }
    for (const auto &part : parsed) {
        PartitionPath output{{},part.path};
        for (size_t i = 0; i < types.size(); ++i) {
            const auto type = result.partition_columns.fields[i].data_type;
            if (part.raw[i] == null_partition || type.id() == duckdb::LogicalTypeId::SQLNULL) output.values.emplace_back(type);
            else {
                if (!codec) throw std::logic_error("native partition value cast provider unavailable");
                try {
                    auto value = codec->cast(unescape_path_name(part.raw[i]),type,options.time_zone_id);
                    if (!value.type().EqualsIncludingCollation(type)) throw std::logic_error("native partition cast returned mismatched type");
                    output.values.push_back(c::NativeQualification<duckdb::Value>::prepare(std::move(value)));
                } catch (const PartitionValueCastFailure &) {
                    if (options.validate_partition_columns) throw;
                    output.values.emplace_back(type);
                }
            }
        }
        result.partitions.push_back(std::move(output));
    }
    return c::NativeQualification<PartitionSpec>::prepare(std::move(result));
}
}
