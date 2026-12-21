#pragma once
#include "lemo/common/async_log.hpp"
#include <mutex>
#include <string>

namespace lemo::test {
class WorkerLogCapture {
public:
    explicit WorkerLogCapture(std::ostream &stream = std::clog) : stream_(stream) {
        drain_logging();
        previous_ = stream_.rdbuf(&output_);
    }
    ~WorkerLogCapture() {
        drain_logging();
        stream_.rdbuf(previous_);
    }
    WorkerLogCapture(const WorkerLogCapture &) = delete;
    WorkerLogCapture &operator=(const WorkerLogCapture &) = delete;
    std::string text() {
        drain_logging();
        return output_.snapshot();
    }
private:
    class Buffer : public std::streambuf {
    public:
        std::string snapshot() {
            std::lock_guard<std::mutex> lock(mutex_);
            return text_;
        }
    protected:
        std::streamsize xsputn(const char *data, std::streamsize size) override {
            std::lock_guard<std::mutex> lock(mutex_);
            text_.append(data, static_cast<size_t>(size));
            return size;
        }
        int_type overflow(int_type value) override {
            if (traits_type::eq_int_type(value, traits_type::eof())) return traits_type::not_eof(value);
            std::lock_guard<std::mutex> lock(mutex_);
            text_.push_back(traits_type::to_char_type(value));
            return value;
        }
    private:
        std::mutex mutex_;
        std::string text_;
    } output_;
    std::ostream &stream_;
    std::streambuf *previous_ = nullptr;
};
} // namespace lemo::test
