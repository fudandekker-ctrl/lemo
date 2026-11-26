#include "native_job_running_cancel_fault.hpp"
#include "lemo/worker/duckdb_shuffle_writer.hpp"
#include <duckdb/common/types/data_chunk.hpp>
namespace lemo::test::native_job_cancel {
std::shared_ptr<BatchGate> current_gate;
}
namespace lemo {
class NativeJobCancelWriter : public DuckDBShuffleWriter {
public:
    NativeJobCancelWriter(DuckDBExecutor &executor,const Schema &schema,TaskOutputPort port,
            const std::filesystem::path &temporary,const std::filesystem::path &committed,bool ids=false,
            PartitionWriteMode mode=PartitionWriteMode::Immediate,bool consolidated=false,bool sparse=false,
            std::shared_ptr<BlockSinkFactory> store={})
        : DuckDBShuffleWriter(executor,schema,port,temporary,committed,ids,mode,consolidated,sparse,std::move(store)),
          committed_(committed) {}
    void append(duckdb_data_chunk chunk) {
        DuckDBShuffleWriter::append(chunk);
        if (const auto gate=std::atomic_load(&test::native_job_cancel::current_gate))
            gate->appended(committed_,reinterpret_cast<duckdb::DataChunk *>(chunk)->size());
    }
private:
    const std::filesystem::path committed_;
};
}
// Same fixture technique as worker_publication_cleanup_fragment.cpp: use the
// real fragment implementation, replacing only this executable's writer type.
#define DuckDBShuffleWriter NativeJobCancelWriter
#include "../../distributed/worker/src/fragment_execution.cpp"
#undef DuckDBShuffleWriter
