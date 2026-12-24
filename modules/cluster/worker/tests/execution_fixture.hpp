#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "../../../../tests/expression_builders.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/worker/task_input.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/native_planning/query.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_task_fragment_fixture.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "../src/staging_cleanup.hpp"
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


namespace lemo::test::worker_contracts {
inline void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
inline lemo::Expression column(uint32_t input, const lemo::LogicalField &field) {
    return std::make_shared<const lemo::BoundExpression>(lemo::BoundExpression{
        lemo::ExpressionKind::Column, field.type, field.nullable, input, field.id, {}, field.name, 0, {}});
}
inline void write_native_query_fixture(lemo::NativeQuery query,const std::string &name,
    const lemo::TableDefinition &fixed,const std::filesystem::path &source,
    const lemo::LogicalSchema &output_schema,const std::filesystem::path &output,
    const std::string &time_zone = {}) {
    using namespace lemo;
    query.native_blocks.at(query.native_root-1).output_schema=output_schema;
    const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
        test::fixed_task_fragment(query,{{name,fixed}},time_zone)));
    require(fragment.sources.size()==1,"native query fixture lost its single scan dependency");
    NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
    const DuckDBPlan plan{[fragment,input,time_zone](duckdb::Connection &connection) {
        if (!time_zone.empty()) {
            const auto result = connection.Query("SET TimeZone = 'UTC'");
            if (result->HasError()) throw std::invalid_argument(result->GetError());
        }
        return restore_native_task(connection,fragment,{input});
    }};
    DuckDBExecutor executor(output.string()+".spill");
    ParquetOutputWriter writer(executor,scalar_storage_schema(output_schema),{output});
    executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
}
inline lemo::Expression native_window_reference(const lemo::LogicalType &type,uint32_t slot,bool nullable) {
    lemo::BoundExpression value{lemo::ExpressionKind::Scalar,type,nullable};value.name="__lemo_native_window";value.integer=slot;
    return std::make_shared<const lemo::BoundExpression>(value);
}

void multi_file_input_contract(const std::filesystem::path &directory);
void result_store_contract(const std::filesystem::path &directory, bool release_only = false);
void native_execution_contract(const std::filesystem::path &directory);
void native_input_contract(const std::filesystem::path &directory);
void block_store_contract(const std::filesystem::path &directory);
void writer_contract(lemo::DuckDBExecutor &executor, const std::filesystem::path &directory,
    lemo::PartitionWriteMode mode, bool routing_only = false);
void shuffle_contract(const std::filesystem::path &directory);
}
