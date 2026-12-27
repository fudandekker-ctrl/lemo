#include "lemo/common/wire_namespace.hpp"
#include "lemo/result/cursor.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/transport/endpoint.hpp"

namespace lemo {
ResultCursor::ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::string file, ResultDescriptor descriptor)
    : ResultCursor(std::move(instance), std::vector<std::string>{std::move(file)}, std::move(descriptor)) {}
ResultCursor::ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::vector<std::string> files, ResultDescriptor descriptor,
    AcquireFile acquire, ReleaseFile release, std::function<void()> cancel)
    : instance_(std::move(instance)),files_(std::move(files)),acquire_(std::move(acquire)),release_(std::move(release)),
      cancel_(std::move(cancel)),descriptor_(std::move(descriptor)) {
    wire_text::require(!files_.empty() && files_.size() <= 10000,"invalid result file count");
    (void)protobuf::to_wire(descriptor_);
}
ResultCursor::ResultCursor(ResultDescriptor descriptor, FetchBatch fetch, std::function<void()> close,
                           std::function<void()> cancel)
    : fetch_(std::move(fetch)),close_(std::move(close)),cancel_(std::move(cancel)),descriptor_(std::move(descriptor)) {
    (void)protobuf::to_wire(descriptor_);
}
ResultCursor::~ResultCursor() {
    // Destroy the stream before releasing its partition, just as explicit
    // Close does. Owner accounting survives a failed cleanup callback.
    try {close();} catch (...) {}
}
void ResultCursor::release_file() {
    if(active_file_ && release_)release_(*active_file_);
    active_file_.reset();
}
std::shared_ptr<const wire::ResultBatch> ResultCursor::fetch_batch_shared(uint64_t sequence) {
    std::lock_guard<std::mutex> guard(mutex_);
    if(stopping_)throw Cancelled();
    if(last_ && sequence==next_-1)return last_;
    wire_text::require(sequence==next_ && !ended_,"cursor sequence gap/stale/EOF");
    if(!failure_state_.empty())throw ResultFetchError(failure_state_,failure_);
    try {
        if(fetch_) {
            auto response=fetch_(sequence,CancellationContext{}.with(cancellation_.token()));
            wire_text::require(response && response->sequence()==sequence && response->columns()==descriptor_.schema.size(),"remote result batch identity differs");
            protobuf::validate_result_batch(*response,descriptor_.limits);
            if(stopping_)throw Cancelled();
            wire_text::require(next_!=UINT64_MAX,"cursor sequence exhausted");
            last_=std::move(response);++next_;ended_=last_->end();return last_;
        }
        auto response=std::make_shared<wire::ResultBatch>();
        response->set_sequence(sequence);response->set_columns(descriptor_.schema.size());
        // Bound sequence/column/EOF and the enclosing typed fetch response.
        // Each row size is computed once; there is no repeated batch copying.
        size_t bytes=64;
        while(static_cast<size_t>(response->rows_size())<descriptor_.limits.rows) {
            while(!pending_ && fragment_row_.empty() && file_index_<files_.size()) {
                if(stopping_)throw Cancelled();
                if(!stream_) {
                    const auto file=acquire_ ? acquire_(file_index_,[this] {if(stopping_)throw Cancelled();}) : files_[file_index_];
                    active_file_=file_index_;
                    std::atomic_store(&stream_,std::make_shared<ParquetResultStream>(instance_,file,descriptor_.schema,ResultStreamStart::Deferred));
                }
                if(stopping_) {stream_->request_stop();throw Cancelled();}
                if(auto row=stream_->next()) {
                    pending_=std::make_unique<wire::ResultRow>(protobuf::to_wire(*row));
                    pending_bytes_=pending_->ByteSizeLong()+8;
                }
                if(!pending_) {
                    std::atomic_store(&stream_,std::shared_ptr<ParquetResultStream>{});
                    release_file();
                    ++file_index_;
                }
            }
            if(!pending_ && fragment_row_.empty()) {response->set_end(true);break;}
            if(bytes+pending_bytes_>descriptor_.limits.bytes) {
                if (response->rows_size()) break;
                if (fragment_row_.empty()) {
                    wire_text::require(pending_->ByteSizeLong() <= max_result_row_bytes, "result row exceeds transfer limit");
                    fragment_row_ = pending_->SerializeAsString();
                    pending_.reset();
                }
                const auto count = std::min(fragment_row_.size() - fragment_offset_,
                                            size_t(descriptor_.limits.bytes - 80));
                response->set_row_size(fragment_row_.size());
                response->set_row_offset(fragment_offset_);
                response->set_row_fragment(fragment_row_.data() + fragment_offset_, count);
                fragment_offset_ += count;
                if (fragment_offset_ == fragment_row_.size()) {
                    std::string().swap(fragment_row_);
                    fragment_offset_ = pending_bytes_ = 0;
                    pending_.reset();
                }
                break;
            }
            bytes+=pending_bytes_;response->add_rows()->Swap(pending_.get());pending_.reset();
            pending_bytes_=0;
        }
        if(stopping_)throw Cancelled();
        wire_text::require(next_!=UINT64_MAX,"cursor sequence exhausted");
        last_=std::move(response);++next_;ended_=last_->end();
        if(ended_)std::atomic_store(&stream_,std::shared_ptr<ParquetResultStream>{});
        return last_;
    } catch(const std::exception &e) {
        failure_=std::string(e.what()).substr(0,4096);
        if(const auto typed=dynamic_cast<const ResultFetchError *>(&e))failure_state_=typed->sqlstate;
        else if(dynamic_cast<const Cancelled *>(&e))failure_state_="57014";
        else if(dynamic_cast<const NetworkError *>(&e))failure_state_="08006";
        else if(dynamic_cast<const std::bad_alloc *>(&e))failure_state_="53200";
        else if(dynamic_cast<const std::invalid_argument *>(&e))failure_state_="0A000";
        else failure_state_="XX000";
        if(stream_)stream_->request_stop();
        if(dynamic_cast<const Cancelled *>(&e))throw;
        throw ResultFetchError(failure_state_,failure_);
    }
}
void ResultCursor::close() {
    stopping_=true;cancellation_.cancel();if(cancel_)cancel_();
    auto stream=std::atomic_load(&stream_);if(stream)stream->request_stop();
    stream.reset(); // Do not retain an open partition while its owner returns quota.
    std::lock_guard<std::mutex> guard(mutex_);
    std::atomic_store(&stream_,std::shared_ptr<ParquetResultStream>{});pending_.reset();last_.reset();std::string().swap(fragment_row_);
    // Cleanup failure retains owner accounting; query-directory cleanup retries.
    try {release_file();} catch (...) {}
    if(!closed_ && close_)close_();
    closed_=true;
}
} // namespace lemo
