#include "cspark/task_backend/native_iterator.hpp"
#include <exception>
#include <utility>

namespace cspark::task_backend {
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// DataSourceRDD.PartitionIterator prepared-value protocol, InterruptibleIterator
// hasNext cancellation, TaskContextImpl.createResourceUninterruptibly cleanup.
// The reader here is a whole DuckDB Task, not one SQL operator or input split.
class NativeTaskIterator::State {
public:
    explicit State(std::unique_ptr<NativeQueryStream> stream) : stream_(std::move(stream)) {}
    bool has_next() {
        if (failure_) std::rethrow_exception(failure_);
        if (end_==End::Closed) throw std::logic_error("native Task iterator closed before EOF");
        if (end_==End::Exhausted) return false;
        if (prepared_) return true;
        try {
            prepared_=stream_->fetch();stats_=stream_->stats();
            if (!prepared_) { end_=End::Exhausted;stream_.reset();return false; }
            return true;
        } catch (...) {
            failure_=std::current_exception();
            stats_=stream_->stats();
            // NativeQueryStream has already preserved its primary error while
            // cleaning up; discarding it cannot restart or hide that failure.
            prepared_.reset();stream_.reset();
            throw;
        }
    }
    std::shared_ptr<duckdb::DataChunk> next() {
        if (!has_next()) throw std::out_of_range("no more native Task batches");
        return std::exchange(prepared_,{});
    }
    void close() {
        if (deferred_close_error_) {
            auto error=std::exchange(deferred_close_error_,{});
            std::rethrow_exception(error);
        }
        if (!stream_) return;
        end_=End::Closed;prepared_.reset();
        auto stream=std::move(stream_);stats_=stream->stats();
        stream->close();
    }
    void close_no_throw() noexcept {
        try { close(); } catch (...) { deferred_close_error_=std::current_exception(); }
    }
    QueryStats stats() const { return stats_; }
private:
    enum class End { Open, Exhausted, Closed };
    std::unique_ptr<NativeQueryStream> stream_;
    std::shared_ptr<duckdb::DataChunk> prepared_;
    std::exception_ptr failure_;
    // Iterator destruction cannot throw. The already registered Task callback
    // still owns this state and reports a deferred close failure at completion.
    std::exception_ptr deferred_close_error_;
    QueryStats stats_;
    End end_=End::Open;
};
NativeTaskIterator::NativeTaskIterator(std::shared_ptr<State> state,std::shared_ptr<TaskContext> context)
    : state_(std::move(state)),context_(std::move(context)) {}
std::shared_ptr<NativeTaskIterator> NativeTaskIterator::open(std::shared_ptr<DuckDBExecutor> executor,
    const DuckDBPlan &plan,std::shared_ptr<TaskContext> context) {
    if (!context) throw std::invalid_argument("native Task iterator requires its TaskContext");
    // The completion listener captures only State. State has no context back
    // reference, so Context -> resource and iterator -> Context form no cycle.
    auto state=context->create_resource_uninterruptibly([&] {
        return std::make_shared<State>(NativeQueryStream::open(std::move(executor),plan));
    });
    return std::shared_ptr<NativeTaskIterator>(new NativeTaskIterator(std::move(state),std::move(context)));
}
NativeTaskIterator::~NativeTaskIterator() { state_->close_no_throw(); }
bool NativeTaskIterator::has_next() {
    context_->kill_task_if_interrupted();
    return state_->has_next();
}
std::shared_ptr<duckdb::DataChunk> NativeTaskIterator::next() { return state_->next(); }
void NativeTaskIterator::close() { state_->close(); }
QueryStats NativeTaskIterator::stats() const { return state_->stats(); }
} // namespace cspark::task_backend
