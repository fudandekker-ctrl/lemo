#include "publication_cleanup_faults.hpp"
#include "../../src/worker/task_computation.hpp"
#include "cspark/common/query_trace.h"
#include "cspark/common/async_log.hpp"
#include "cspark/common/log_record.hpp"
#include "cspark/protocol/log_context.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include "cspark/native_planning/offset.hpp"
#include "../../src/worker/shuffle_input_filesystem.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/scan_preparation.hpp"
#include "cspark/native_planning/state.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <optional>
#include <duckdb/planner/logical_operator.hpp>


namespace cspark {
class PublicationTestWriter : public DuckDBShuffleWriter {
public:
    using DuckDBShuffleWriter::DuckDBShuffleWriter;
    std::vector<OutputFile> finish(std::vector<std::string> *hashes,std::vector<MaterializedShuffleBlock> *blocks) {
        worker_detail::publication_test::writer_finish();
        auto outputs=DuckDBShuffleWriter::finish(hashes,blocks);
        if(worker_detail::publication_test::faults)++worker_detail::publication_test::faults->successful_finishes;
        return outputs;
    }
};
}
#define DuckDBShuffleWriter PublicationTestWriter
#include "../../src/worker/fragment_execution.cpp"
#undef DuckDBShuffleWriter
