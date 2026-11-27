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
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/supports_metadata_columns.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/catalog/supports_read.hpp"
#include "lemo/catalyst/connector/read/supports_report_statistics.hpp"
#include <cmath>
#include <yyjson.hpp>
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
namespace lemo::catalyst {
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
std::string quote_if_needed(const std::string &part) {
    auto letter = [](unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
    bool valid = !part.empty() && letter(part[0]);
    for (unsigned char c : part) valid = valid && (letter(c) || (c >= '0' && c <= '9'));
    if (valid) return part;
    std::string result = "`";
    for (char c : part) { result += c; if (c == '`') result += c; }
    return result + '`';
}
}
DataSourceV2RelationBase::BaseGCArgs DataSourceV2RelationBase::prepare_base(PlanningOwnerAccess &access, TablePtr table, Attributes output,
        CatalogPtr catalog, IdPtr id, CaseInsensitiveStringMap &&options) {
    Children raw_children;
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    auto native_options = std::make_unique<const CaseInsensitiveStringMap>(std::move(options));
    if (!table) throw std::invalid_argument("null DataSourceV2Relation Table");
    for (const auto &attribute : output)
        if (!access.cast<const AttributeReference>(attribute))
            throw std::invalid_argument("DataSourceV2Relation output requires AttributeReference");
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    auto native_id = qualify_native(std::move(id));
    auto qualified_options = qualify_native(std::move(native_options));
    return {std::move(origin), std::move(children), {access.member(table), std::move(stored), access.member(catalog),
        std::move(native_id), std::move(qualified_options)}};
}
DataSourceV2RelationBase::DataSourceV2RelationBase(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
PlanningBorrow<const FunctionCatalog> DataSourceV2RelationBase::fun_catalog() const {
    auto access = CurrentAccess::get(); return access.cast<const FunctionCatalog>(catalog());
}
std::string DataSourceV2RelationBase::name() const {
    if (!catalog() || !identifier()) return table()->name();
    std::string name = quote_if_needed(catalog()->name());
    for (const auto &part : identifier()->name_space()) name += '.' + quote_if_needed(part);
    return name + '.' + quote_if_needed(identifier()->name());
}
bool DataSourceV2RelationBase::skip_schema_resolution() const {
    return table()->capabilities().count(TableCapability::ACCEPT_ANY_SCHEMA) != 0;
}
Statistics DataSourceV2RelationBase::compute_stats(const StatisticsOptions &options) const {
    if (options.testing) throw CatalystInternalError("BUG: computeStats called before pushdown on DSv2 relation: " + name(), origin());
    const auto *readable = dynamic_cast<const SupportsRead *>(&*table());
    if (!readable) throw UnsupportedAnalysisPath("DataSourceV2Relation statistics require SupportsRead");
    const auto builder = readable->new_scan_builder(this->options());
    if (!builder) throw std::logic_error("DataSourceV2Relation statistics provider returned no ScanBuilder");
    const auto scan = builder->build();
    if (!scan) throw std::logic_error("DataSourceV2Relation statistics provider returned no Scan");
    if (const auto *reporter = dynamic_cast<const SupportsReportStatistics *>(&*scan))
        return DataSourceV2Relation::transform_v2_stats(reporter->estimate_statistics(), {},
            options.default_size_in_bytes, output());
    return Statistics(BigInt(options.default_size_in_bytes));
}
Statistics DataSourceV2Relation::transform_v2_stats(const ScanStatistics &reported,
        std::optional<BigInt> default_rows, int64_t default_bytes, const Attributes &output,
        const std::optional<PlanSchema> &read_schema) {
    const auto nonnegative = [](const std::optional<int64_t> &value) {
        if (value && *value < 0) throw std::invalid_argument("negative V2 statistics metric");
    };
    nonnegative(reported.num_rows); nonnegative(reported.size_in_bytes);
    if (default_bytes < 0 || (default_rows && *default_rows < 0))
        throw std::invalid_argument("negative V2 statistics fallback");
    if (read_schema && read_schema->fields.size() != output.size())
        throw std::invalid_argument("V2 statistics read/output width differs");
    std::optional<BigInt> rows = reported.num_rows ? std::optional<BigInt>(BigInt(*reported.num_rows)) : std::move(default_rows);
    AttributeMap<ColumnStat>::Entries entries;
    for (size_t i = 0; i < output.size(); ++i) {
        const auto &attribute = output[i];
        if (!attribute) throw std::invalid_argument("null V2 statistics output attribute");
        if (read_schema && (!read_schema->fields[i].data_type.EqualsIncludingCollation(attribute->data_type()) ||
                !same_type_annotations(read_schema->fields[i].type_annotations, attribute->type_annotations())))
            throw std::invalid_argument("V2 statistics read/output type differs");
        const auto &name = read_schema ? read_schema->fields[i].name : attribute->name();
        const auto found = reported.column_stats.find(std::vector<std::string>{name});
        if (found == reported.column_stats.end()) continue;
        // Scan output can be renamed while retaining its actual ordinal and
        // ExprId. Resolve provider metadata against read_schema, not a query's
        // display labels, and attach it only to the current LP occurrence.
        const auto facts = NativeQualification<ScanColumnStatistics>::prepare(found->second);
        nonnegative(facts.distinct_count); nonnegative(facts.null_count);
        nonnegative(facts.avg_len); nonnegative(facts.max_len);
        for (const auto *endpoint : {&facts.min, &facts.max}) if (*endpoint &&
                ((*endpoint)->IsNull() || !(*endpoint)->type().EqualsIncludingCollation(attribute->data_type())))
            throw std::invalid_argument("V2 statistics endpoint differs from its output type");
        ColumnStat stat;
        if (facts.distinct_count) stat.distinct_count = BigInt(*facts.distinct_count);
        stat.min = facts.min; stat.max = facts.max;
        if (facts.null_count) stat.null_count = BigInt(*facts.null_count);
        stat.avg_len = facts.avg_len; stat.max_len = facts.max_len;
        if (facts.histogram) {
            const auto &histogram = *facts.histogram;
            if (!std::isfinite(histogram.height) || histogram.height < 0)
                throw std::invalid_argument("invalid V2 statistics histogram height");
            Histogram converted{histogram.height, {}};
            for (const auto &bin : histogram.bins) {
                if (std::isnan(bin.lo) || std::isnan(bin.hi) || bin.lo > bin.hi || bin.ndv < 0)
                    throw std::invalid_argument("invalid V2 statistics histogram bin");
                converted.bins.push_back({bin.lo, bin.hi, bin.ndv});
            }
            stat.histogram = std::move(converted);
        }
        entries.emplace_back(attribute, std::move(stat));
    }
    return Statistics(BigInt(reported.size_in_bytes.value_or(default_bytes)), std::move(rows),
        AttributeMap<ColumnStat>(std::move(entries)));
}
std::string DataSourceV2RelationBase::arg_string(size_t max_fields) const {
    std::string result = "[";
    for (size_t i = 0; i < this->output().size() && i < max_fields; ++i) {
        if (i) result += ", ";
        result += this->output()[i]->simple_string(max_fields);
    }
    if (this->output().size() > max_fields) result += "...";
    result += "] ";
    if (catalog() && identifier()) result += catalog()->name() + '.' + identifier()->to_string();
    return result + ' ' + name();
}
std::string DataSourceV2RelationBase::code_arguments() const { return arg_string(this->output().size()); }
DataSourceV2RelationBase::JsonFields DataSourceV2RelationBase::json_fields() const {
    std::string options = "{";
    for (const auto &entry : this->options().as_case_sensitive_map()) {
        if (options.size() > 1) options += ',';
        options += quote_json(entry.first) + ':' + quote_json(entry.second);
    }
    return {{"table", quote_json(table()->name())}, {"catalog", catalog() ? quote_json(catalog()->name()) : "null"},
        {"identifier", identifier() ? quote_json(identifier()->to_string()) : "null"}, {"options", options + '}'}};
}
bool DataSourceV2RelationBase::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const DataSourceV2RelationBase &>(node);
    if (table() != other.table() || catalog() != other.catalog() || bool(identifier()) != bool(other.identifier()) ||
        (identifier() && !identifier()->equals(*other.identifier())) || options().entries() != other.options().entries() ||
        this->output().size() != other.output().size()) return false;
    for (size_t i = 0; i < this->output().size(); ++i) if (!this->output()[i]->fast_equals(*other.output()[i])) return false;
    return true;
}
size_t DataSourceV2RelationBase::parameter_hash() const {
    auto access = CurrentAccess::get();
    size_t hash = access.identity_hash(table()) ^ access.identity_hash(catalog());
    if (identifier()) hash ^= identifier()->hash_code();
    for (const auto &entry : options().entries()) hash ^= std::hash<std::string>{}(entry.first) ^ std::hash<std::string>{}(entry.second);
    for (const auto &attribute : this->output()) hash ^= attribute->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
PlanningBorrow<const DataSourceV2Relation> DataSourceV2Relation::create(PlanningOwnerAccess &access, TablePtr table,
        CatalogPtr catalog, IdPtr id, CaseInsensitiveStringMap options) {
    if (!table) throw std::invalid_argument("null DataSourceV2Relation Table");
    const auto schema = CatalogV2Util::v2_columns_to_struct_type(table->columns());
    Attributes output;
    for (const auto &field : schema.fields)
        output.push_back(NodeFactory<AttributeReference>::make(access, field.name, field.data_type, field.nullable, field.metadata,
            ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
    return NodeFactory<DataSourceV2Relation>::make(access, std::move(table), std::move(output), std::move(catalog), std::move(id), std::move(options));
}
LogicalPlan::Ptr DataSourceV2Relation::new_instance() const {
    auto access = CurrentAccess::get();
    Attributes output;
    for (const auto &attribute : this->output()) output.push_back(access.cast<const Attribute>(attribute->new_instance()));
    return NodeFactory<DataSourceV2Relation>::make(access, table(), std::move(output), catalog(), identifier(), options());
}
LogicalPlan::Attributes DataSourceV2Relation::metadata_output() const {
    auto access = CurrentAccess::get();
    auto &cached=metadata_.get<0>();
    if(!cached) {
        Attributes result;
        if(const auto provider=access.cast<const SupportsMetadataColumns>(table())) {
            std::vector<PlanningBorrow<const AttributeReference>> attributes;
            for(const auto &column:provider->metadata_columns()) {
                if(!column)throw std::invalid_argument("null V2 MetadataColumn");
                MetadataBuilder metadata;
                if(const auto &json=column->metadata_in_json()) {
                    const auto document=read_metadata_json(*json,YYJSON_READ_NUMBER_AS_RAW);
                    metadata.with_metadata(metadata_json_object(yyjson_doc_get_root(document.get())));
                }
                metadata.put(metadata_col_attr_key,column->name());
                if(const auto &comment=column->comment())metadata.put("comment",*comment);
                const auto &type=column->data_type();
                attributes.push_back(NodeFactory<AttributeReference>::make(access,column->name(),type.native_type,
                    column->nullable(),metadata.build(),ExprId::new_expr_id(),std::vector<std::string>{},type.annotations));
            }
            const bool sensitive=sql::internal::SQLConf::get()->case_sensitive_analysis();
            Resolver resolver=[sensitive](const std::string &left,const std::string &right) {
                return sensitive?left==right:duckdb::StringUtil::CIEquals(left,right);
            };
            const auto available=metadata_output_without_conflicts(attributes,resolver,provider->can_rename_conflicting_metadata_columns());
            result.assign(available.begin(),available.end());
        }
        cached.emplace(FieldCodec<Attributes>::store(access,std::move(result)));
    }
    return FieldRead<StoredOutput>::read(access,*cached);
}
LogicalPlan::Ptr DataSourceV2Relation::with_metadata_columns() const {
    auto access = CurrentAccess::get();
    const auto metadata = metadata_output();
    Attributes output = this->output();
    for (const auto &attribute : metadata) if (!output_set().contains(*attribute)) output.push_back(attribute);
    if (output.size() == this->output().size()) return self();
    return NodeFactory<DataSourceV2Relation>::make(access, table(), std::move(output), catalog(), identifier(), options());
}
LogicalPlan::Ptr DataSourceV2Relation::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != this->output().size()) throw std::invalid_argument("DataSourceV2Relation output arity");
    Attributes output;
    for (const auto &expression : expressions) {
        const auto attribute = access.cast<const AttributeReference>(expression);
        if (!attribute) throw std::invalid_argument("DataSourceV2Relation output requires AttributeReference");
        output.push_back(attribute);
    }
    return NodeFactory<DataSourceV2Relation>::make(access, table(), std::move(output), catalog(), identifier(), options());
}
LogicalPlan::Ptr DataSourceV2Relation::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("DataSourceV2Relation is a leaf");
    return NodeFactory<DataSourceV2Relation>::make(access, table(), this->output(), catalog(), identifier(), options());
}
} // namespace lemo::catalyst
