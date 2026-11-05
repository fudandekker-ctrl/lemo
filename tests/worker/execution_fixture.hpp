#pragma once
#include "../expression_builders.hpp"
#include "../registered_cluster_fixture.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/task_input.hpp"
#include "cspark/worker/worker.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/executor/output_writer.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "../native_query_fixture.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "../../src/worker/staging_cleanup.hpp"
#include <chrono>
#include <thread>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <set>
#include <future>
#include <atomic>
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>


namespace cspark::test::worker_contracts {
inline void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
inline cspark::Expression column(uint32_t input, const cspark::ColumnField &field) {
    return std::make_shared<const cspark::BoundExpression>(cspark::BoundExpression{
        cspark::ExpressionKind::Column, field.type, field.nullable, input, field.id, {}, field.name, 0, {}});
}
inline void write_native_query_fixture(cspark::NativeQuery query,const std::string &name,
    const cspark::TableDefinition &fixed,const std::filesystem::path &source,
    const cspark::Schema &output_schema,const std::filesystem::path &output) {
    using namespace cspark;
    query.native_blocks.at(query.native_root-1).output_schema=output_schema;
    const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
        test::fixed_task_fragment(query,{{name,fixed}})));
    require(fragment.sources.size()==1,"native query fixture lost its single scan dependency");
    NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
    const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
        return restore_native_task(connection,fragment,{input});
    }};
    DuckDBExecutor executor(output.string()+".spill");
    ParquetOutputWriter writer(executor,output_schema,{output});
    executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
}
inline cspark::Expression native_window_reference(const cspark::DataType &type,uint32_t slot,bool nullable) {
    cspark::BoundExpression value{cspark::ExpressionKind::Scalar,type,nullable};value.name="__cspark_native_window";value.integer=slot;
    return std::make_shared<const cspark::BoundExpression>(value);
}

void multi_file_input_contract(const std::filesystem::path &directory);
void result_store_contract(const std::filesystem::path &directory);
void native_execution_contract(const std::filesystem::path &directory);
void native_input_contract(const std::filesystem::path &directory);
void block_store_contract(const std::filesystem::path &directory);
void writer_contract(cspark::DuckDBExecutor &executor, const std::filesystem::path &directory,
    cspark::PartitionWriteMode mode);
void shuffle_contract(const std::filesystem::path &directory);
}
