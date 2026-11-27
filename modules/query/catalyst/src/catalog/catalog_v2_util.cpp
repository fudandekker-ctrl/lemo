/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
#include <stdexcept>
#include <yyjson.hpp>
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
namespace lemo::catalyst {
PlanningBorrow<const UnboundFunction> CatalogV2Util::load_function(
        const PlanningBorrow<const CatalogPlugin> &catalog, const Identifier &identifier) {
    try { return as_function_catalog(catalog)->load_function(identifier); }
    catch (const NoSuchFunctionException &) { return {}; }
    catch (const NoSuchDatabaseException &) { return {}; }
}
namespace {
using namespace duckdb_yyjson;
using MetadataDocument=std::unique_ptr<yyjson_doc,decltype(&yyjson_doc_free)>;
MetadataDocument read_metadata_json(const std::string &json,yyjson_read_flag flags) {
    MetadataDocument document(yyjson_read_opts(const_cast<char *>(json.data()),json.size(),flags,nullptr,nullptr),yyjson_doc_free);
    if(!document)throw std::invalid_argument("invalid metadata column JSON");
    return document;
}
bool integer_json_number(yyjson_val *value) {
    if(!yyjson_is_raw(value))return false;
    const std::string token(yyjson_get_raw(value),yyjson_get_len(value));
    return token.find_first_of(".eE")==std::string::npos;
}
int64_t metadata_json_long(yyjson_val *value) {
    // Spark JInt.toLong retains the low signed 64 bits, including big integers.
    const std::string token(yyjson_get_raw(value),yyjson_get_len(value));
    const bool negative=token[0]=='-';uint64_t bits=0;
    for(size_t i=negative?1:0;i<token.size();++i)bits=bits*10+uint64_t(token[i]-'0');
    if(negative)bits=uint64_t(0)-bits;
    return bits<=uint64_t(INT64_MAX)?int64_t(bits):INT64_MIN+int64_t(bits-(uint64_t(INT64_MAX)+1));
}
double metadata_json_double(yyjson_val *value) {
    const std::string token(yyjson_get_raw(value),yyjson_get_len(value));
    const auto number=read_metadata_json(token,YYJSON_READ_ALLOW_INF_AND_NAN);
    return yyjson_get_num(yyjson_doc_get_root(number.get()));
}
Metadata metadata_json_object(yyjson_val *object);
MetadataValue metadata_json_value(yyjson_val *value) {
    if(yyjson_is_null(value))return {std::monostate{}};
    if(yyjson_is_bool(value))return {yyjson_get_bool(value)};
    if(yyjson_is_str(value))return {std::string(yyjson_get_str(value),yyjson_get_len(value))};
    if(yyjson_is_raw(value)) {
        if(integer_json_number(value))return {metadata_json_long(value)};
        return {metadata_json_double(value)};
    }
    if(yyjson_is_obj(value))return {metadata_json_object(value)};
    if(yyjson_is_arr(value)) {
        const auto size=yyjson_arr_size(value);
        if(!size)return {std::vector<int64_t>{}}; // Source empty arrays are Long[].
        const auto first=yyjson_arr_get(value,0);
        const auto array=[&](auto sample,auto accepts,auto convert)->MetadataValue {
            using T=decltype(sample);std::vector<T> result;result.reserve(size);
            for(size_t i=0;i<size;++i) {
                const auto element=yyjson_arr_get(value,i);
                if(!accepts(element))throw std::invalid_argument("metadata column JSON requires homogeneous non-null arrays");
                result.push_back(convert(element));
            }
            return {std::move(result)};
        };
        if(yyjson_is_bool(first))return array(bool{},[](auto v){return yyjson_is_bool(v);},[](auto v){return yyjson_get_bool(v);});
        if(yyjson_is_str(first))return array(std::string{},[](auto v){return yyjson_is_str(v);},[](auto v){return std::string(yyjson_get_str(v),yyjson_get_len(v));});
        if(integer_json_number(first))return array(int64_t{},integer_json_number,metadata_json_long);
        if(yyjson_is_raw(first))return array(double{},[](auto v){return yyjson_is_raw(v) && !integer_json_number(v);},metadata_json_double);
        if(yyjson_is_obj(first))return array(Metadata{},[](auto v){return yyjson_is_obj(v);},metadata_json_object);
        throw std::invalid_argument("unsupported metadata column JSON array");
    }
    throw std::invalid_argument("unsupported metadata column JSON value");
}
Metadata metadata_json_object(yyjson_val *object) {
    if(!yyjson_is_obj(object))throw std::invalid_argument("metadata column JSON requires an object");
    Metadata::Entries entries;auto iterator=yyjson_obj_iter_with(object);
    while(const auto key=yyjson_obj_iter_next(&iterator))
        entries[std::string(yyjson_get_str(key),yyjson_get_len(key))]=metadata_json_value(yyjson_obj_iter_get_val(key));
    return Metadata(std::move(entries));
}
// Java String.split(",") drops trailing empty segments except for a sole empty input.
std::set<TableWritePrivilege> parse_write_privileges(const std::string &text) {
    std::vector<std::string> tokens;
    size_t start = 0;
    while (true) {
        const auto end = text.find(',', start);
        tokens.push_back(text.substr(start, end == std::string::npos ? end : end - start));
        if (end == std::string::npos) break;
        start = end + 1;
    }
    if (!text.empty()) while (!tokens.empty() && tokens.back().empty()) tokens.pop_back();
    std::set<TableWritePrivilege> result;
    for (auto token : tokens) {
        size_t begin = 0, end = token.size();
        while (begin < end && static_cast<unsigned char>(token[begin]) <= 0x20) ++begin;
        while (end > begin && static_cast<unsigned char>(token[end - 1]) <= 0x20) --end;
        token = token.substr(begin, end - begin);
        if (token == "INSERT") result.insert(TableWritePrivilege::INSERT);
        else if (token == "UPDATE") result.insert(TableWritePrivilege::UPDATE);
        else if (token == "DELETE") result.insert(TableWritePrivilege::DELETE);
        else throw std::invalid_argument("No enum constant TableWritePrivilege." + token);
    }
    return result;
}
}
Metadata CatalogV2Util::parse_column_metadata(const std::string &json) {
    const auto document=read_metadata_json(json,YYJSON_READ_NUMBER_AS_RAW);
    return metadata_json_object(yyjson_doc_get_root(document.get()));
}
PlanSchema CatalogV2Util::v2_columns_to_struct_type(const std::vector<Column::Ptr> &columns) {
    PlanSchema schema;
    for (const auto &column : columns) {
        if (!column) throw std::invalid_argument("null V2 Column");
        MetadataBuilder metadata;
        if (const auto json=column->metadata_in_json()) metadata.with_metadata(parse_column_metadata(*json));
        const auto name=column->name();const auto type=column->data_type();const bool nullable=column->nullable();
        if (const auto comment = column->comment()) metadata.put("comment", *comment);
        if (const auto defaults=column->default_value()) {
            const auto value=defaults->get_value();
            if(!value || !value->value().type().EqualsIncludingCollation(value->data_type().native_type))
                throw std::invalid_argument("V2 column default literal value/type mismatch");
            auto access=CurrentAccess::get();
            const auto literal=NodeFactory<Literal>::make(access,value->value(),value->data_type().annotations);
            // Encode the provider's already-folded value. Never parse or run
            // the current default SQL while constructing a relation schema.
            metadata.put("EXISTS_DEFAULT",literal->sql());
            metadata.put("CURRENT_DEFAULT",defaults->get_sql());
        }
        schema.fields.push_back({name, type.native_type, nullable, metadata.build(), type.annotations});
    }
    return schema;
}
TableCatalog::TablePtr CatalogV2Util::get_table(const PlanningBorrow<const CatalogPlugin> &catalog,
        const Identifier &id, const std::optional<TimeTravelSpec> &time_travel,
        const std::optional<std::string> &write_privileges) {
    if (time_travel) {
        if (write_privileges) throw std::invalid_argument("Should not write to a table with time travel");
        return std::visit([&](const auto &spec) -> TableCatalog::TablePtr {
            using Spec = std::decay_t<decltype(spec)>;
            if constexpr (std::is_same_v<Spec, AsOfVersion>) return as_table_catalog(catalog)->load_table(id, spec.version);
            else return as_table_catalog(catalog)->load_table(id, spec.timestamp);
        }, *time_travel);
    }
    if (write_privileges) {
        const auto privileges = parse_write_privileges(*write_privileges);
        return as_table_catalog(catalog)->load_table(id, privileges);
    }
    return as_table_catalog(catalog)->load_table(id);
}
TableCatalog::TablePtr CatalogV2Util::load_table(const PlanningBorrow<const CatalogPlugin> &catalog,
        const Identifier &id, const std::optional<TimeTravelSpec> &time_travel,
        const std::optional<std::string> &write_privileges) {
    try { return get_table(catalog, id, time_travel, write_privileges); }
    catch (const NoSuchTableException &) { return {}; }
    catch (const NoSuchDatabaseException &) { return {}; }
}
bool CatalogV2Util::is_session_catalog(const PlanningBorrow<const CatalogPlugin> &catalog) {
    if (!catalog) throw std::invalid_argument("null session catalog classification");
    auto name = catalog->name();
    for (char &c : name) {
        if (static_cast<unsigned char>(c)>=128) throw UnsupportedAnalysisPath("session catalog Unicode case comparison");
        if (c>='A' && c<='Z') c = static_cast<char>(c-'A'+'a');
    }
    return name == "spark_catalog";
}
TableSpec::Properties CatalogV2Util::with_default_ownership(TableSpec::Properties properties) {
    properties.insert_or_assign(TableCatalog::PROP_OWNER, CurrentUserContext::get_current_user());
    return properties;
}
TableSpec::Properties CatalogV2Util::convert_table_properties(TableSpec::Ptr spec) {
    if (!spec) throw std::invalid_argument("null TableSpec");
    auto properties = spec->properties();
    const auto append = [&](const TableSpec::Properties &values) {
        for (const auto &entry : values) properties.insert_or_assign(entry.first, entry.second);
    };
    append(spec->options());
    for (const auto &entry : spec->options()) properties.insert_or_assign(std::string(TableCatalog::OPTION_PREFIX) + entry.first, entry.second);
    if (auto serde = spec->serde()) {
        if (auto formats = serde->format_classes()) {
            properties.insert_or_assign("hive.input-format", formats->input());
            properties.insert_or_assign("hive.output-format", formats->output());
        }
        if (serde->stored_as()) properties.insert_or_assign("hive.stored-as", *serde->stored_as());
        if (serde->serde()) properties.insert_or_assign("hive.serde", *serde->serde());
        for (const auto &entry : serde->serde_properties()) properties.insert_or_assign(std::string(TableCatalog::OPTION_PREFIX) + entry.first, entry.second);
    }
    if (spec->external()) properties.insert_or_assign(TableCatalog::PROP_EXTERNAL, "true");
    const auto set = [&](const char *key, const std::optional<std::string> &value) { if (value) properties.insert_or_assign(key, *value); };
    set(TableCatalog::PROP_PROVIDER, spec->provider());
    set(TableCatalog::PROP_COMMENT, spec->comment());
    set(TableCatalog::PROP_COLLATION, spec->collation());
    set(TableCatalog::PROP_LOCATION, spec->location());
    return with_default_ownership(std::move(properties));
}
} // namespace lemo::catalyst
