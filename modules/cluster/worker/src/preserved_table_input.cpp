#include "preserved_table_input.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <array>
#include <limits>
#include <stdexcept>

namespace lemo::worker_detail {
namespace {
namespace d=duckdb;
void require(bool valid,const char *message) {if(!valid)throw std::invalid_argument(message);}
void prove_complete_copy(d::Connection &connection,const NativeTaskFragment &fragment) {
    require(fragment.sources.size()==1,"preserved import requires one source declaration");
    auto plan=restore_native_task_plan(connection,fragment);
    plan.root->ResolveOperatorTypes();
    auto *node=plan.root.get();
    const auto width=fragment.sources.front().schema.size();
    while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        require(node->children.size()==1 && node->expressions.size()==width,
            "preserved import cannot change row width");
        const auto bindings=node->children.front()->GetColumnBindings();
        require(bindings.size()==width,"preserved import must retain the complete source");
        for(size_t i=0;i<width;++i) {
            const auto &expression=*node->expressions[i];
            require(expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                expression.Cast<d::BoundColumnRefExpression>().Binding()==bindings[i],
                "preserved import cannot evaluate or reorder columns");
        }
        node=node->children.front().get();
    }
    require(node->type==d::LogicalOperatorType::LOGICAL_GET && node->children.empty(),
        "preserved import cannot filter, join or transform rows");
    const auto &get=node->Cast<d::LogicalGet>();
    require(get.function.GetName()==d::Identifier(native_source_function(fragment.sources.front().port)) &&
        get.table_filters.FilterCount()==0 && !get.table_filters.HasMultiColumnFilters() &&
        (get.projection_ids.empty() || get.projection_ids.size()==width) && get.GetColumnIds().size()==width,
        "preserved import requires a complete unfiltered source scan");
    for(size_t i=0;i<width;++i)
        require(get.GetColumnIds()[i].GetPrimaryIndex()==i &&
            (get.projection_ids.empty() || get.projection_ids[i].GetIndex()==i),
            "preserved import source columns differ");
}
void copy_bytes(d::Connection &connection,DuckDBExecutor &executor,const std::string &source,
        const std::filesystem::path &destination) {
    auto &fs=d::FileSystem::GetFileSystem(*connection.context);
    auto input=fs.OpenFile(source,d::FileFlags::FILE_FLAGS_READ);
    const auto bytes=input->GetFileSize();
    require(bytes>0 && bytes<=uint64_t(INT64_MAX),"invalid preserved Parquet size");
    auto output=fs.OpenFile(destination.string(),d::FileFlags::FILE_FLAGS_WRITE |
        d::FileFlags::FILE_FLAGS_FILE_CREATE_NEW | d::FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
    std::array<char,65536> buffer;
    uint64_t copied=0;
    while(copied<bytes) {
        executor.check_stopped();
        const auto count=input->Read(buffer.data(),std::min<uint64_t>(buffer.size(),bytes-copied));
        require(count>0,"preserved import input ended early");
        uint64_t written=0;
        while(written<static_cast<uint64_t>(count)) {
            executor.check_stopped();
            const auto step=output->Write(buffer.data()+written,count-written);
            require(step>0,"preserved import write made no progress");written+=step;
        }
        copied+=count;
    }
    require(input->GetFileSize()==bytes,"preserved import input size changed");
    output->Sync();
}
}
std::vector<OutputFile> preserve_table_input(const TaskSpec &spec,const std::vector<TaskInputBinding> &bindings,
        DuckDBExecutor &executor,const std::filesystem::path &temporary,
        const std::filesystem::path &committed,std::vector<std::string> *hashes,
        std::vector<MaterializedShuffleBlock> *blocks) {
    require(spec.table_output && spec.table_output->preserve_input_file && bindings.size()==1 &&
        bindings.front().locations.size()==1 && !bindings.front().empty && bindings.front().native_files.empty(),
        "preserved import requires one physical Parquet file");
    const auto &binding=bindings.front();
    require(binding.ranges.empty() || (binding.ranges.size()==1 && !binding.ranges.front()),
        "preserved import cannot copy a partial file");
    const auto &port=spec.output_ports.front();
    const auto filename=output_file_name(port.port,port.partition);
    const auto path=temporary/filename;
    NativeFileInput input{binding.port,{path.string()},false,{}};
    input.parquet_read_schema=binding.parquet_read_schema;
    require(input.parquet_read_schema==spec.table_output->storage_schema,
        "preserved import requires its fixed physical Schema mapping");
    uint64_t rows=0;
    executor.query(DuckDBPlan{[&](d::Connection &connection) {
        const auto &fragment=*task_native_fragment(spec);
        require(fragment.sources.size()==1 && fragment.sources.front().schema==scalar_storage_schema(spec.table_output->schema),
            "preserved import source Schema differs from target");
        prove_complete_copy(connection,fragment);
        copy_bytes(connection,executor,binding.locations.front(),path);
        // Validate/execute the same complete copy query over the closed owned
        // bytes. DuckDB owns decoding; C++ observes batch cardinality only.
        return restore_native_task(connection,fragment,{input});
    }},[&](duckdb_data_chunk chunk) {
        const auto count=duckdb_data_chunk_get_size(chunk);
        require(count<=UINT64_MAX-rows,"preserved import row count overflow");rows+=count;
        return true;
    });
    executor.check_stopped();
    const auto fingerprint=fingerprint_local_file(path,[&] {executor.check_stopped();});
    if(hashes)hashes->push_back(fingerprint.sha256);
    if(blocks)blocks->push_back({committed/filename,0,fingerprint.bytes,false,fingerprint.sha256,{},{}});
    OutputFile file{port.partition,committed/filename,rows,fingerprint.bytes,port.port};
    return {std::move(file)};
}
}
