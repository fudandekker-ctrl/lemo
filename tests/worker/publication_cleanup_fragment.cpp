#include "publication_cleanup_faults.hpp"
#include "../../src/worker/task_computation.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include "lemo/native_planning/offset.hpp"
#include "../../src/worker/shuffle_input_filesystem.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/scan_preparation.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <optional>
#include <duckdb/planner/logical_operator.hpp>


namespace lemo {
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
