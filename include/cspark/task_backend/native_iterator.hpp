#pragma once
#include "cspark/rdd/iterator.hpp"
#include "cspark/executor/native_plan.hpp"

namespace cspark::task_backend {
// Task-local engine adapter, not a global plan/RDD or a row representation.
// Single consumer; Task completion must follow execution exit. Only the owned
// executor's cancellation/stop request may race with native fetching.
class NativeTaskIterator final : public Iterator<duckdb::DataChunk> {
public:
    static std::shared_ptr<NativeTaskIterator> open(std::shared_ptr<DuckDBExecutor>,
        const DuckDBPlan &,std::shared_ptr<TaskContext>);
    ~NativeTaskIterator();
    NativeTaskIterator(const NativeTaskIterator &) = delete;
    NativeTaskIterator &operator=(const NativeTaskIterator &) = delete;
    bool has_next() override;
    // As in InterruptibleIterator, interruption is checked by has_next; next
    // delegates to the prepared-value iterator without a second Task check.
    std::shared_ptr<duckdb::DataChunk> next() override;
    // Close before EOF aborts and subsequent iteration throws, never fake EOF.
    void close();
    QueryStats stats() const;
private:
    class State;
    NativeTaskIterator(std::shared_ptr<State>,std::shared_ptr<TaskContext>);
    const std::shared_ptr<State> state_;
    const std::shared_ptr<TaskContext> context_;
};
} // namespace cspark::task_backend
