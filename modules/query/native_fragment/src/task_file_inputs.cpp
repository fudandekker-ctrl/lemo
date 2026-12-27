#include "lemo/catalog/managed_types.hpp"
#include "lemo/native_planning/offset.hpp"
#include "task_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window/rows_functions.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/column/column_data_scan_states.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/parser/query_node/set_operation_node.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/comparison_expression.hpp>
#include <duckdb/parser/expression/conjunction_expression.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include "lemo/native_planning/scan_preparation.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/query_trace.h"
#include <duckdb/common/multi_file/multi_file_states.hpp>
#include <duckdb/common/multi_file/multi_file_reader.hpp>
#include <duckdb/common/multi_file/multi_file_function.hpp>
#include "lemo/native_planning/detail/row_domains.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include "lemo/duckdb/types.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <stdexcept>
#include <algorithm>
#include <mutex>
#include <duckdb/parser/expression/columnref_expression.hpp>
namespace lemo::native_task_detail {
// Construct only an AST. TableFunctionRelation normally binds eagerly in its
// constructor; the caller below owns the single explicit native bind.
d::named_parameter_map_t parquet_options(const NativeFragmentSource &definition,const StorageSchema &mapping,bool ranged) {
    d::named_parameter_map_t options;
    // Expose the full legacy value to the existing type check instead of
    // letting the reader turn INT96 into a microsecond TIMESTAMP at bind time.
    options["int96_as"] = d::Value("struct");
    if(ranged)options["file_row_number"]=d::Value::BOOLEAN(true);
    if(mapping.empty())return options;
    d::vector<d::Value> keys,values;
    for(size_t i=0;i<definition.names.size();++i) {
        const auto found=std::find_if(mapping.begin(),mapping.end(),[&](const auto &field){return field.name==definition.names[i];});
        if(found==mapping.end() || !found->id || found->id>INT32_MAX ||
           (decode_duckdb_type(found->type)!=definition.types[i] &&
            found->type != managed_storage_type(encode_duckdb_type(definition.types[i])) &&
            !(definition.types[i].id()==d::LogicalTypeId::TIME && found->type.kind==StorageTypeId::BigInt)))
            throw std::invalid_argument("Iceberg projection differs from fixed source");
        keys.push_back(d::Value::INTEGER(found->id));
        const auto requested = definition.types[i].id()==d::LogicalTypeId::TIME && found->type.kind==StorageTypeId::BigInt
            ? d::LogicalType::BIGINT : definition.types[i];
        values.push_back(d::Value::STRUCT({{"name",d::Value(definition.names[i])},{"type",d::Value(requested.ToString())},{"default_value",d::Value()}}));
    }
    const auto value_type=values.front().type();
    options["schema"]=d::Value::MAP(d::LogicalType::INTEGER,value_type,std::move(keys),std::move(values));
    options["hive_partitioning"]=d::Value::BOOLEAN(false);return options;
}
d::unique_ptr<d::TableRef> parquet_table(d::Connection &connection,const std::string &path,bool ranged,const NativeFragmentSource &definition,const StorageSchema &mapping) {
    if(path.empty() || path.find('\0')!=std::string::npos)throw std::invalid_argument("invalid native file location");
    auto options=parquet_options(definition,mapping,ranged);
    d::TableFunctionRelation relation(connection.context,"read_parquet",{d::Value(path)},std::move(options),nullptr,false);
    return relation.GetTableRef();
}
d::unique_ptr<d::TableRef> parquet_collection_table(d::Connection &connection,const std::vector<std::string> &paths,const NativeFragmentSource &definition,const StorageSchema &mapping) {
    d::vector<d::Value> values;
    for(const auto &path:paths) {
        if(path.empty() || path.find('\0')!=std::string::npos)throw std::invalid_argument("invalid native file location");
        values.emplace_back(path);
    }
    d::TableFunctionRelation relation(connection.context,"read_parquet",{d::Value::LIST(d::LogicalType::VARCHAR,std::move(values))},parquet_options(definition,mapping,false),nullptr,false);
    return relation.GetTableRef();
}
// Bind the reader in the caller's index domain without a SELECT * wrapper.
// Explicitly request the complete returned layout (including an enabled row
// number). An empty LogicalGet would otherwise choose just one column.
static d::BoundStatement bind_parquet_scan(d::Binder &binder, d::TableRef &table) {
    auto bound = binder.Bind(table);
    if (!bound.plan || bound.plan->type != d::LogicalOperatorType::LOGICAL_GET)
        throw std::invalid_argument("native Parquet source binding shape");
    auto &scan = bound.plan->Cast<d::LogicalGet>();
    if (!scan.GetColumnIds().empty() || !scan.projection_ids.empty())
        throw std::invalid_argument("native Parquet source already has a projection");
    for (size_t column = 0; column < bound.types.size(); ++column) scan.AddColumnId(column);
    scan.ResolveOperatorTypes();
    if (scan.types.size() != bound.types.size())
        throw std::invalid_argument("native Parquet source binding width mismatch");
    for (size_t column = 0; column < bound.types.size(); ++column)
        if (!scan.types[column].EqualsIncludingCollation(bound.types[column]))
            throw std::invalid_argument("native Parquet source binding type mismatch");
    return bound;
}
d::unique_ptr<d::QueryNode> empty_file_query(const NativeFragmentSource &definition) {
    auto select=d::make_uniq<d::SelectNode>();select->from_table=d::make_uniq<d::EmptyTableRef>();
    select->where_clause=d::ConstantExpression::Boolean(false);
    for(size_t i=0;i<definition.types.size();++i) {
        auto value=d::ConstantExpression::FromValue(d::Value(definition.types[i]));
        value->SetAlias(d::Identifier(definition.names[i]));select->select_list.push_back(std::move(value));
    }
    return std::move(select);
}
constexpr const char *table_time_adapter = "__lemo_table_time_microseconds";
using TimeAdapter = void (*)(d::DataChunk &, d::ExpressionState &, d::Vector &);
void table_time_microseconds(d::DataChunk &input, d::ExpressionState &, d::Vector &output) {
    output.Reinterpret(input.data[0]);
}
bool needs_table_time(const NativeFragmentSource &definition, const StorageSchema &mapping) {
    return std::any_of(mapping.begin(),mapping.end(),[&](const auto &field) {
        const auto name=std::find(definition.names.begin(),definition.names.end(),field.name);
        return field.type.kind==StorageTypeId::BigInt && name!=definition.names.end() &&
            definition.types[static_cast<size_t>(name-definition.names.begin())].id()==d::LogicalTypeId::TIME;
    });
}
void register_table_time(d::Connection &connection) {
    static std::mutex mutex;
    std::lock_guard<std::mutex> lock(mutex);
    connection.context->RunFunctionInTransaction([&] {
        d::ScalarFunction function(d::Identifier(table_time_adapter),{d::LogicalType::BIGINT},
            d::LogicalType::TIME,TimeAdapter(table_time_microseconds));
        function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
        d::CreateScalarFunctionInfo info(std::move(function));
        info.internal=true;info.on_conflict=d::OnCreateConflict::IGNORE_ON_CONFLICT;
        d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context,info);
        auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system","main",d::Identifier(table_time_adapter)));
        const auto actual=entry.functions.GetFunctionByArguments(*connection.context,{d::LogicalType::BIGINT});
        const auto actual_callback=actual->GetFunctionCallback();
        const auto callback=actual_callback.target<TimeAdapter>();
        if (!callback || *callback!=table_time_microseconds || actual->HasBindCallback() ||
                actual->HasBindExpressionCallback() || actual->GetReturnType()!=d::LogicalType::TIME)
            throw std::invalid_argument("managed TIME adapter registration conflict");
    });
}
// Explicit table-storage vector adapter. A named internal function survives
// DuckDB plan copies without rebinding to the unrelated ordinary SQL cast.
void restore_table_time(d::Connection &connection, d::Binder &binder, const NativeFragmentSource &definition,
        const StorageSchema &mapping, d::BoundStatement &bound) {
    if (!needs_table_time(definition,mapping)) return;
    d::vector<d::unique_ptr<d::Expression>> columns;
    bound.plan->ResolveOperatorTypes();
    const auto bindings = bound.plan->GetColumnBindings();
    bool adapted = false;
    for (size_t i=0;i<bound.types.size();++i) {
        d::unique_ptr<d::Expression> column = d::make_uniq<d::BoundColumnRefExpression>(bound.types[i],bindings[i]);
        const auto physical = i<definition.names.size() ? std::find_if(mapping.begin(),mapping.end(),
            [&](const auto &field) { return field.name==definition.names[i]; }) : mapping.end();
        if (physical!=mapping.end() && definition.types[i].id()==d::LogicalTypeId::TIME &&
                physical->type.kind==StorageTypeId::BigInt) {
            if (bound.types[i].id()!=d::LogicalTypeId::BIGINT)
                throw std::invalid_argument("managed TIME storage differs from integer microseconds");
            d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(column));
            auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                d::QualifiedName("system","main",d::Identifier(table_time_adapter)));
            d::FunctionBinder functions(binder);d::ErrorData error;
            column=functions.BindScalarFunction(entry,std::move(arguments),error);
            if (!column) throw std::invalid_argument("cannot bind managed TIME adapter");
            bound.types[i]=d::LogicalType::TIME;
            adapted=true;
        }
        columns.push_back(std::move(column));
    }
    if (!adapted) return;
    auto projection=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(columns));
    projection->children.push_back(std::move(bound.plan));
    bound.plan=std::move(projection);
}
void check_file_columns(const NativeFragmentSource &definition,const d::BoundStatement &bound,bool ranged,bool storage) {
    if(bound.types.size()!=definition.types.size()+(ranged?1:0))throw std::invalid_argument("native file physical schema width mismatch");
    for(size_t column=0;column<definition.types.size();++column) {
        const auto expected=storage?native_boundary_vector_type(definition.types[column]):definition.types[column];
        if(bound.names[column]!=d::Identifier(definition.names[column]) || !bound.types[column].EqualsIncludingCollation(expected))
            throw std::invalid_argument("native file physical schema mismatch");
    }
}
NativeFilePreparation::File *prepared_file(const NativeFileInput &input,size_t index) {
    if(input.physical_files.empty())return nullptr;
    if(!input.preparation || input.physical_files.size()!=input.locations.size())
        throw std::invalid_argument("invalid physical input preparation identity");
    const auto &identity=input.physical_files[index];
    return identity?&input.preparation->files[identity]:nullptr;
}
// Inspect every physical root through the pinned native reader, without
// constructing N throwaway SQL binders or replacing multi-file scheduling.
void check_collection_files(d::Connection &connection,const NativeFragmentSource &definition,
    const NativeFileInput &input,d::BoundStatement &bound,bool storage, bool retain_single_reader = false) {
    auto *op=bound.plan.get();
    while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children.front().get();
    if(op->type!=d::LogicalOperatorType::LOGICAL_GET)throw std::invalid_argument("native Parquet source binding shape");
    auto &bind=op->Cast<d::LogicalGet>().bind_data->Cast<d::MultiFileBindData>();
    auto options=bind.interface->InitializeOptions(*connection.context,nullptr);
    auto file_options = bind.file_options;
    if (!bind.interface->ParseOption(*connection.context, d::Identifier("int96_as"), d::Value("struct"),
                                     file_options, *options))
        throw std::logic_error("Parquet reader lacks lossless INT96 binding");
    // DuckDB can reuse a complete, ordered set of Parquet footers. Keep it
    // local to this scan: physical aliases have independent routes and may
    // have verified schema facts but no reader of their own.
    decltype(bind.union_readers) readers;
    const bool retain_collection = !storage && input.parquet_read_schema.empty() &&
        input.locations.size() > 1 && !input.physical_files.empty() && bind.union_readers.empty() &&
        bind.initial_reader && bind.initial_reader->GetFileName() == input.locations.front();
    for(size_t file=0;file<input.locations.size();++file) {
        connection.context->InterruptCheck();
        auto *cached=prepared_file(input,file);
        NativeFilePreparation::File fresh;
        d::shared_ptr<d::BaseFileReader> reader;
        auto &facts=cached && !cached->types.empty()?*cached:fresh;
        if(facts.types.empty() || (!input.parquet_read_schema.empty() && facts.field_ids.empty())) {
            facts.names.clear();facts.types.clear();facts.field_ids.clear();
            const auto &path=input.locations[file];
            reader=bind.initial_reader && bind.initial_reader->GetFileName()==path?bind.initial_reader:
                bind.multi_file_reader->CreateReader(*connection.context,d::OpenFileInfo(path),*options,file_options,*bind.interface);
            if (!input.parquet_read_schema.empty() && lemo_query_trace_enabled()) capture_log([&] {
                LogRecord record("worker", "parquet", "DEBUG", "managed_parquet_footer");
                record.field("path", path);
                emit_log(std::clog, std::move(record));
            });
            if(input.preparation)++input.preparation->schema_reads;
            for(const auto &column:reader->GetColumns()){
                facts.names.push_back(column.name);facts.types.push_back(column.type);
                if(!input.parquet_read_schema.empty()) {
                    if(column.identifier.IsNull() || column.identifier.type()!=d::LogicalType::INTEGER)throw std::invalid_argument("Parquet field ID missing");
                    facts.field_ids.push_back(column.GetIdentifierFieldId());
                }
            }
        }
        if(!input.parquet_read_schema.empty()) {
            std::set<int32_t> ids;
            for(auto id:facts.field_ids)if(id<=0 || !ids.insert(id).second)throw std::invalid_argument("invalid/duplicate Parquet field ID");
            for(const auto &field:input.parquet_read_schema) {
                const auto found=std::find(facts.field_ids.begin(),facts.field_ids.end(),static_cast<int32_t>(field.id));
                if(found==facts.field_ids.end()) {if(!field.nullable)throw std::invalid_argument("required Parquet field ID missing");continue;}
                const auto index=static_cast<size_t>(found-facts.field_ids.begin());
                if(!facts.types[index].EqualsIncludingCollation(decode_duckdb_type(field.type)))throw std::invalid_argument("Parquet field ID type mismatch");
            }
            // Like DuckDB 2.0 BindSampledReader, hand the checked reader
            // to MultiFileInitGlobal. Keep schema mapping by ID. Installing
            // it as initial_reader would also expose physical name-based
            // statistics for renamed or missing logical columns.
            if (retain_single_reader && reader && !bind.initial_reader && bind.union_readers.empty() &&
                    bind.file_list->GetExpandResult() == d::FileExpandResult::SINGLE_FILE &&
                    bind.file_list->GetFirstFile().path == reader->GetFileName()) {
                bind.union_readers.push_back(reader->GetUnionData(0));
            }
            if(cached && cached->types.empty())*cached=std::move(fresh);
            continue;
        }
        if(facts.types.size()!=definition.types.size())throw std::invalid_argument("native file physical schema width mismatch");
        for(size_t i=0;i<facts.types.size();++i) {
            const auto expected=storage?native_boundary_vector_type(definition.types[i]):definition.types[i];
            if(facts.names[i]!=d::Identifier(definition.names[i]) || !facts.types[i].EqualsIncludingCollation(expected))
                throw std::invalid_argument("native file physical schema mismatch");
        }
        if (retain_collection && readers.size() == file && cached && reader &&
                (!file || reader != bind.initial_reader)) {
            readers.push_back(reader->GetUnionData(file));
        }
        if(cached && cached->types.empty()){cached->names=std::move(fresh.names);cached->types=std::move(fresh.types);}
    }
    if (retain_collection && readers.size() == input.locations.size()) {
        const auto files = bind.file_list->GetAllFiles();
        if (files.size() != readers.size()) return;
        for (size_t i = 0; i < files.size(); ++i) {
            if (files[i].path != readers[i]->GetFileName()) return;
        }
        bind.union_readers = std::move(readers);
    }
}
void prepare_file_functions(d::Connection &connection, const NativeFragmentSource &definition,
        const NativeFileInput &input) {
    if (needs_table_time(definition,input.parquet_read_schema)) register_table_time(connection);
}
// The caller owns the transaction and supplies the receiving index domain.
std::shared_ptr<NativeLogicalPlan> bind_file_plan(d::Connection &connection, d::Binder &binder,
        const NativeFragmentSource &definition, const NativeFileInput &input,
        d::unique_ptr<d::QueryNode> decoded_parquet) {
    auto result=std::make_shared<NativeLogicalPlan>();
    d::vector<d::unique_ptr<d::LogicalOperator>> parts;
    const bool ranged=std::any_of(input.ranges.begin(),input.ranges.end(),[](const auto &range){return bool(range);});
    if (decoded_parquet) {
        auto child = d::Binder::CreateBinder(*connection.context, &binder);
        auto bound = child->Bind(*decoded_parquet);
        restore_table_time(connection,binder,definition,input.parquet_read_schema,bound);
        check_file_columns(definition, bound, false, false);
        parts.push_back(std::move(bound.plan));
    }
    if(!ranged && input.locations.size()>1 && input.native_catalogs.empty()) {
        auto table=parquet_collection_table(connection,input.locations,definition,input.parquet_read_schema);
        if(input.preparation)++input.preparation->binds;
        auto child=d::Binder::CreateBinder(*connection.context,&binder);
        auto bound = bind_parquet_scan(*child, *table);
        restore_table_time(connection,binder,definition,input.parquet_read_schema,bound);
        check_file_columns(definition,bound,false,false);
        check_collection_files(connection,definition,input,bound,false);
        result->root=std::move(bound.plan);
    }
    for(size_t file=0;(ranged || input.locations.size()==1 || !input.native_catalogs.empty()) && file<input.locations.size();++file) {
        const auto range=input.ranges.empty()?std::optional<ParquetReadRange>{}:input.ranges[file];
        if(range)for(auto name:definition.names) {
            for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            if(name=="file_row_number")throw std::invalid_argument("native range ordinal name collision");
        }
        const auto native = input.native_catalogs.find(input.locations[file]);
        if (native != input.native_catalogs.end() && range)
            throw std::invalid_argument("native Shuffle input does not support Parquet ranges");
        d::unique_ptr<d::TableRef> parquet;
        d::unique_ptr<d::QueryNode> query;
        if (native == input.native_catalogs.end()) {
            parquet = parquet_table(connection, input.locations[file], bool(range), definition, input.parquet_read_schema);
        } else {
            auto select = d::make_uniq<d::SelectNode>();
            auto table = d::make_uniq<d::BaseTableRef>();
            table->SetQualifiedName(d::Identifier(native->second), d::Identifier("main"), d::Identifier("payload"));
            select->from_table = std::move(table);
            select->select_list.push_back(d::make_uniq<d::StarExpression>());
            query = std::move(select);
        }
        if(input.preparation)++input.preparation->binds;
        auto child=d::Binder::CreateBinder(*connection.context,&binder);
        auto bound = parquet ? bind_parquet_scan(*child, *parquet) : child->Bind(*query);
        restore_table_time(connection,binder,definition,input.parquet_read_schema,bound);
        check_file_columns(definition,bound,bool(range),false);
        if(!input.parquet_read_schema.empty()) {
            auto single=input;single.locations={input.locations[file]};single.physical_files.clear();
            check_collection_files(connection,definition,single,bound,false, !ranged && input.locations.size() == 1);
        }
        bound.plan->ResolveOperatorTypes();
        if(range) {
            const auto bindings=bound.plan->GetColumnBindings();
            auto filter=d::make_uniq<d::LogicalFilter>();
            filter->expressions.push_back(d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.back()),
                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(range->begin))));
            filter->expressions.push_back(d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.back()),
                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(range->end))));
            filter->children.push_back(std::move(bound.plan));
            d::vector<d::unique_ptr<d::Expression>> columns;
            for(size_t column=0;column<definition.types.size();++column)
                columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(definition.types[column],bindings[column]));
            auto project=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(columns));
            project->children.push_back(std::move(filter));bound.plan=std::move(project);
        }
        parts.push_back(std::move(bound.plan));
    }
    if(!result->root) {
        if(parts.size()==1)result->root=std::move(parts.front());
        else result->root=d::make_uniq<d::LogicalSetOperation>(binder.GenerateTableIndex(),definition.types.size(),
            std::move(parts),d::LogicalOperatorType::LOGICAL_UNION,true);
    }
    if (!input.key_domains.empty()) bind_native_scan_keys(connection,binder,result->root,definition,input.key_domains);
    result->root->ResolveOperatorTypes();result->types=result->root->types;
    for(const auto &name:definition.names)result->names.emplace_back(name);
    return result;
}
std::map<std::string,std::string> read_boundary_metadata(d::Connection &connection,
    const std::vector<std::string> &paths, d::ClientContext &owner) {
    std::map<std::string,std::optional<std::string>> expected;
    d::vector<d::Value> files;
    for(const auto &path:paths)if(expected.emplace(path,std::nullopt).second)files.emplace_back(path);
    if(files.empty())return {};
    auto result=connection.TableFunction("parquet_kv_metadata",
        {d::Value::LIST(d::LogicalType::VARCHAR,std::move(files))})->Execute();
    if (result->HasError()) throw std::invalid_argument(result->GetError());
    while (auto chunk = result->Fetch()) {
        owner.InterruptCheck();
        if (!chunk->size()) break;
        if (chunk->ColumnCount() != 3) throw std::invalid_argument("invalid Parquet metadata layout");
        for (d::idx_t row = 0; row < chunk->size(); ++row) {
            const auto file=chunk->GetValue(0,row);
            if(file.IsNull())throw std::invalid_argument("invalid Parquet metadata file");
            const auto found=expected.find(d::StringValue::Get(file));
            if(found==expected.end())throw std::invalid_argument("unexpected Parquet metadata file");
            const auto key = chunk->GetValue(1, row);
            if (key.IsNull() || d::StringValue::Get(key) != native_boundary_metadata_key) continue;
            const auto value = chunk->GetValue(2, row);
            if (found->second || value.IsNull()) throw std::invalid_argument("duplicate/NULL native boundary metadata");
            found->second=d::StringValue::Get(value);
        }
    }
    if (result->HasError()) throw std::invalid_argument(result->GetError());
    std::map<std::string,std::string> metadata;
    for(auto &entry:expected) {
        if(!entry.second)throw std::invalid_argument("missing native boundary metadata");
        metadata.emplace(entry.first,std::move(*entry.second));
    }
    return metadata;
}
struct ParquetScanBinding {
    d::BoundTableFunction function;
    d::unique_ptr<d::FunctionData> data;
    d::vector<d::LogicalType> types;
};
struct ParquetScanLocal : d::LocalTableFunctionState {
    d::unique_ptr<d::LocalTableFunctionState> native;
    d::DataChunk wire;
    d::DataChunk decoded;
    std::unique_ptr<NativeBoundaryDecoder> decoder;
    std::vector<uint64_t> passthrough;
    d::vector<d::column_t> output_columns;
};
// Delegate only the native Parquet source callbacks. Filters/Union/range
// predicates stay in the caller's ordinary native logical pipeline.
struct FileScan : NativeInputScan {
    std::shared_ptr<ParquetScanBinding> binding;
    d::unique_ptr<d::FunctionData> data;
    std::vector<d::LogicalType> types;
    std::shared_ptr<const NativeBoundaryDecoder> decoder;
    FileScan(std::shared_ptr<ParquetScanBinding> value,std::vector<d::LogicalType> business,
             std::shared_ptr<const NativeBoundaryDecoder> verified)
        : binding(std::move(value)),data(binding->data->Copy()),types(std::move(business)),decoder(std::move(verified)) {}
    d::TableFunctionInitInput forward(d::TableFunctionInitInput &input) {
        return {data.get(),input.column_indexes,input.projection_ids,input.filters,input.sample_options,input.op};
    }
    d::unique_ptr<d::GlobalTableFunctionState> init_global(d::ClientContext &context,d::TableFunctionInitInput &input) override {
        auto native=forward(input);return binding->function.init_global(context,native);
    }
    d::unique_ptr<d::LocalTableFunctionState> init_local(d::ExecutionContext &context,d::TableFunctionInitInput &input,
            d::GlobalTableFunctionState *global) override {
        auto native=forward(input);auto local=d::make_uniq<ParquetScanLocal>();
        local->native=binding->function.init_local(context,native,global);
        std::vector<uint64_t> columns;
        d::vector<d::LogicalType> wire;
        // Parquet can retain the full scan order when no column is removed,
        // even if the caller's final projection is a permutation of that order.
        auto projected = global->Cast<d::MultiFileGlobalState>().projection_ids;
        if (projected.empty()) for (size_t i=0;i<input.column_ids.size();++i) projected.push_back(i);
        auto requested = input.projection_ids;
        if (requested.empty()) for (size_t i=0;i<input.column_ids.size();++i) requested.push_back(i);
        for (auto ordinal : requested) {
            const auto found=std::find(projected.begin(),projected.end(),ordinal);
            if (found==projected.end()) throw std::invalid_argument("native file scan removed a requested column");
            local->output_columns.push_back(static_cast<d::column_t>(found-projected.begin()));
        }
        for (auto ordinal : projected) {
            if (ordinal>=input.column_ids.size()) throw std::invalid_argument("native file scan projection outside input");
            const auto column=input.column_ids[ordinal];
            const bool extra=column!=d::COLUMN_IDENTIFIER_ROW_ID && column>=types.size();
            columns.push_back(extra?d::COLUMN_IDENTIFIER_ROW_ID:column);
            local->passthrough.push_back(extra);
            wire.push_back(column==d::COLUMN_IDENTIFIER_ROW_ID?d::LogicalType::BIGINT:binding->types.at(column));
        }
        local->decoder=std::make_unique<NativeBoundaryDecoder>(decoder->project(columns));
        local->wire.Initialize(d::Allocator::Get(context.client),wire);
        return std::move(local);
    }
    void scan(d::ClientContext &context,d::TableFunctionInput &input,d::DataChunk &output) override {
        auto &local=input.local_state->Cast<ParquetScanLocal>();
        local.wire.Reset();
        d::TableFunctionInput native(data.get(),local.native.get(),input.global_state);
        native.results_execution_mode=input.results_execution_mode;native.interrupt_state=input.interrupt_state;
        binding->function.function(context,native,local.wire);input.async_result=std::move(native.async_result);
        if(!local.wire.size())return;
        local.decoder->decode_into(local.wire,local.decoded);
        for(size_t i=0;i<local.passthrough.size();++i)if(local.passthrough[i])local.decoded.data[i].Reference(local.wire.data[i]);
        output.ReferenceColumns(local.decoded,local.output_columns);
    }
};
d::unique_ptr<d::QueryNode> private_file_query(d::Connection &connection,const NativeFragmentSource &definition,
        const NativeFileInput &input) {
    auto runtime=definition;runtime.port=input.native_port?input.native_port:1024+input.port;
    const bool ranged=std::any_of(input.ranges.begin(),input.ranges.end(),[](const auto &r){return bool(r);});
    if(ranged) {
        for(auto name : runtime.names) {
            for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            if(name=="file_row_number")throw std::invalid_argument("native range ordinal name collision");
        }
        runtime.names.push_back("file_row_number");runtime.types.push_back(d::LogicalType::BIGINT);
    }
    std::vector<uint64_t> columns;for(size_t i=0;i<definition.types.size();++i)columns.push_back(i);
    std::shared_ptr<const NativeBoundaryDecoder> verified;
    const bool shareable=input.preparation && std::any_of(input.physical_files.begin(),input.physical_files.end(),[](const auto &id){return bool(id);});
    const bool distinct_paths=std::set<std::string>(input.locations.begin(),input.locations.end()).size()==input.locations.size();
    const auto read_metadata=[&](const std::vector<std::string> &paths) {
        if(input.preparation){input.preparation->metadata_reads+=paths.size();++input.preparation->metadata_queries;}
        return read_boundary_metadata(connection,paths,*connection.context);
    };
    std::map<std::string,std::string> fetched;
    if(distinct_paths) {
        std::vector<std::string> missing;
        std::set<const NativeFilePreparation::File *> pending_physical;
        for(size_t file=0;file<input.locations.size();++file) {
            const auto *cached=shareable?prepared_file(input,file):nullptr;
            if(cached && (cached->metadata || !pending_physical.insert(cached).second))continue;
            missing.push_back(input.locations[file]);
        }
        if(!missing.empty())fetched=read_metadata(missing);
    }
    if(!shareable) {
        std::vector<std::string> metadata;
        for(const auto &path:input.locations)metadata.push_back(distinct_paths?fetched.at(path):read_metadata({path}).at(path));
        verified=std::make_shared<const NativeBoundaryDecoder>(definition.types,columns,metadata);
    } else for(size_t file=0;file<input.locations.size();++file) {
        connection.context->InterruptCheck();
        auto *cached=prepared_file(input,file);
        const auto metadata=cached && cached->metadata?*cached->metadata:
            distinct_paths?fetched.at(input.locations[file]):read_metadata({input.locations[file]}).at(input.locations[file]);
        bool matching=cached && cached->decoder && cached->decoder_types.size()==definition.types.size();
        if(matching)for(size_t i=0;i<definition.types.size();++i)
            matching=matching && cached->decoder_types[i].EqualsIncludingCollation(definition.types[i]);
        auto decoder=matching?cached->decoder:std::make_shared<const NativeBoundaryDecoder>(definition.types,columns,std::vector<std::string>{metadata});
        if(cached){cached->metadata=metadata;cached->decoder=decoder;cached->decoder_types=definition.types;}
        if(!verified)verified=std::move(decoder);
    }
    std::vector<std::shared_ptr<ParquetScanBinding>> scans;
    const size_t count=ranged?input.locations.size():1;
    for(size_t part=0;part<count;++part) {
        auto table = ranged ? parquet_table(connection,input.locations[part],true,definition,input.parquet_read_schema)
                            : parquet_collection_table(connection,input.locations,definition,input.parquet_read_schema);
        auto scan=std::make_shared<ParquetScanBinding>();
        connection.context->RunFunctionInTransaction([&] {
            if(input.preparation)++input.preparation->binds;
            auto binder=d::Binder::CreateBinder(*connection.context);
            auto bound = bind_parquet_scan(*binder, *table);
            check_file_columns(definition,bound,ranged,true);
            if(!ranged)check_collection_files(connection,definition,input,bound,true);
            auto &get=bound.plan->Cast<d::LogicalGet>();scan->function=get.function;
            scan->data=get.bind_data->Copy();
            scan->types=get.returned_types;
        });
        scans.push_back(std::move(scan));
    }
    register_native_fragment_input(connection,runtime,[scans,verified,types=definition.types](d::ClientContext &,uint64_t slice) {
        if(slice>=scans.size())throw std::invalid_argument("native file slice outside binding");
        // Native FunctionData::Copy makes independent scan state without a
        // second bind. All files/types/identities were checked before projection.
        return std::make_shared<FileScan>(scans[slice],types,verified);
    });
    std::vector<d::unique_ptr<d::QueryNode>> parts;
    for(size_t part=0;part<count;++part) {
        auto select=d::make_uniq<d::SelectNode>();auto table=d::make_uniq<d::TableFunctionRef>();
        d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
        arguments.push_back(d::ConstantExpression::FromValue(d::Value::BIGINT(part)));
        table->function=d::make_uniq<d::FunctionExpression>(d::Identifier(native_source_function(runtime.port)),std::move(arguments));
        select->from_table=std::move(table);
        for(const auto &name : definition.names)select->select_list.push_back(d::make_uniq<d::ColumnRefExpression>(d::Identifier(name)));
        if(ranged && input.ranges[part]) {
            const auto &range=*input.ranges[part];
            auto lower=d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                d::make_uniq<d::ColumnRefExpression>(d::Identifier("file_row_number")),d::ConstantExpression::FromValue(d::Value::BIGINT(range.begin)));
            auto upper=d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_LESSTHAN,
                d::make_uniq<d::ColumnRefExpression>(d::Identifier("file_row_number")),d::ConstantExpression::FromValue(d::Value::BIGINT(range.end)));
            select->where_clause=d::make_uniq<d::ConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,std::move(lower),std::move(upper));
        }
        parts.push_back(std::move(select));
    }
    while(parts.size()>1) {
        auto count=parts.size();
        for(size_t part=0;part<count;part+=2) {
            if(part+1==count){parts[part/2]=std::move(parts[part]);continue;}
            auto combined=d::make_uniq<d::SetOperationNode>();combined->setop_type=d::SetOperationType::UNION;
            combined->setop_all=true;combined->children.push_back(std::move(parts[part]));combined->children.push_back(std::move(parts[part+1]));parts[part/2]=std::move(combined);
        }
        parts.resize((count+1)/2);
    }
    return std::move(parts.front());
}
std::shared_ptr<NativeLogicalPlan> mixed_private_file_plan(d::Connection &connection,
    const NativeFragmentSource &definition, const NativeFileInput &input) {
    auto native = input;
    auto parquet = input;
    native.locations.clear();
    native.ranges.clear();
    native.physical_files.clear();
    parquet.locations.clear();
    parquet.ranges.clear();
    parquet.physical_files.clear();
    parquet.native_catalogs.clear();
    for (size_t i = 0; i < input.locations.size(); ++i) {
        auto &target = input.native_catalogs.count(input.locations[i]) ? native : parquet;
        target.locations.push_back(input.locations[i]);
        if (!input.ranges.empty()) target.ranges.push_back(input.ranges[i]);
        if (!input.physical_files.empty()) target.physical_files.push_back(input.physical_files[i]);
    }
    auto decoded = parquet.locations.empty() ? nullptr : private_file_query(connection, definition, parquet);
    prepare_file_functions(connection, definition, native);
    std::shared_ptr<NativeLogicalPlan> result;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        result = bind_file_plan(connection, *binder, definition, native, std::move(decoded));
    });
    return result;
}
} // namespace lemo::native_task_detail

namespace lemo {
NativeBoundaryDecoder verify_native_parquet_boundary(duckdb::Connection &connection, const std::string &path,
        const std::vector<duckdb::LogicalType> &types, const std::vector<uint64_t> &columns) {
    const auto metadata = native_task_detail::read_boundary_metadata(connection, {path}, *connection.context);
    return NativeBoundaryDecoder(types, columns, {metadata.at(path)});
}
} // namespace lemo
