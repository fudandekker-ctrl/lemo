#include "cspark/master/result_cursor.hpp"
#include "cspark/common/wire_text.hpp"

namespace cspark {
ResultCursor::ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::string file, ResultDescriptor descriptor)
    : instance_(std::move(instance)),file_(std::move(file)),descriptor_(std::move(descriptor)) {
    encode_result_descriptor(descriptor_);
}
std::string ResultCursor::fetch(uint64_t sequence) {
    std::lock_guard<std::mutex> guard(mutex_);
    wire_text::require(!stopping_,"cursor closed");
    if(!last_.empty() && sequence==next_-1)return last_;
    wire_text::require(sequence==next_ && !ended_,"cursor sequence gap/stale/EOF");
    wire_text::require(failure_.empty(),failure_);
    try {
        if(!stream_)std::atomic_store(&stream_,std::make_shared<ParquetResultStream>(instance_,file_,descriptor_.schema));
        if(stopping_) {stream_->request_stop();throw Cancelled();}
        ResultBatch batch;batch.sequence=sequence;batch.columns=descriptor_.schema.size();
        // Reserve a conservative maximum framing length, including uint64 sequence
        // and row counts. Each encoded row is computed once; no quadratic copying.
        size_t bytes=128;
        while(batch.rows.size()<descriptor_.limits.rows) {
            if(!pending_)pending_=stream_->next();
            if(!pending_) {batch.end=true;break;}
            const auto size=encode_result_row(*pending_).size();
            if(bytes+size>descriptor_.limits.bytes) {
                wire_text::require(!batch.rows.empty(),"one result row exceeds negotiated batch bytes");break;
            }
            bytes+=size;batch.rows.push_back(std::move(*pending_));pending_.reset();
        }
        auto response=encode_result_batch(batch,descriptor_.limits);
        wire_text::require(next_!=UINT64_MAX,"cursor sequence exhausted");
        last_=std::move(response);++next_;ended_=batch.end;
        if(ended_)std::atomic_store(&stream_,std::shared_ptr<ParquetResultStream>{});
        return last_;
    } catch(const std::exception &e) {
        failure_=e.what();if(stream_)stream_->request_stop();throw;
    }
}
void ResultCursor::close() {
    stopping_=true;auto stream=std::atomic_load(&stream_);if(stream)stream->request_stop();
    std::lock_guard<std::mutex> guard(mutex_);
    std::atomic_store(&stream_,std::shared_ptr<ParquetResultStream>{});pending_.reset();last_.clear();closed_=true;
}
} // namespace cspark
