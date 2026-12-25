#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include <iceberg/file_io.h>
#include <algorithm>
#include <atomic>
#include <list>
#include <mutex>
#include <utility>

namespace lemo::metadata::service_algorithms {
// Observe the bytes actually consumed by Iceberg. A separate read after planning
// could associate an old plan with the contents of a replacement file.
class PlanInputs final : public iceberg::FileIO {
    struct Capture {
        std::string uri;
        int64_t size;
        std::string bytes;
        std::atomic<bool> reopened{false};
        bool complete() const { return !reopened && size > 0 && bytes.size() == size_t(size); }
    };
    class Stream final : public iceberg::SeekableInputStream {
        std::unique_ptr<iceberg::SeekableInputStream> stream_;
        std::shared_ptr<Capture> file_;
        void append(std::span<const std::byte> data) {
            if (file_->size < 0) return;
            if (data.size() > size_t(file_->size) - file_->bytes.size()) {
                file_->size = -1;
                return;
            }
            if (!data.empty()) file_->bytes.append(reinterpret_cast<const char *>(data.data()), data.size());
        }
    public:
        Stream(std::unique_ptr<iceberg::SeekableInputStream> stream, std::shared_ptr<Capture> file)
            : stream_(std::move(stream)), file_(std::move(file)) {}
        iceberg::Result<int64_t> Position() const override { return stream_->Position(); }
        iceberg::Status Seek(int64_t position) override {
            file_->size = -1;
            return stream_->Seek(position);
        }
        iceberg::Result<int64_t> Read(std::span<std::byte> out) override {
            auto n = stream_->Read(out);
            if (!n || *n < 0 || size_t(*n) > out.size()) file_->size = -1;
            else append(out.first(*n));
            return n;
        }
        iceberg::Status ReadFully(int64_t position, std::span<std::byte> out) override {
            auto status = stream_->ReadFully(position, out);
            // ReadFully leaves the cursor unspecified. Only a single whole-file
            // read is eligible for reuse, never a mixture with sequential reads.
            if (!status || position != 0 || !file_->bytes.empty() || int64_t(out.size()) != file_->size)
                file_->size = -1;
            else append(out);
            return status;
        }
        iceberg::Status Close() override {
            auto status = stream_->Close();
            if (!status) file_->size = -1;
            return status;
        }
    };
    class Input final : public iceberg::InputFile {
        std::unique_ptr<iceberg::InputFile> input_;
        std::shared_ptr<Capture> file_;
        int64_t size_;
        std::atomic<bool> opened_{false};
    public:
        Input(std::unique_ptr<iceberg::InputFile> input, int64_t size, std::shared_ptr<Capture> file = {})
            : input_(std::move(input)), file_(std::move(file)), size_(size) {}
        std::string_view location() const override { return input_->location(); }
        iceberg::Result<int64_t> Size() const override { return size_; }
        iceberg::Result<std::unique_ptr<iceberg::SeekableInputStream>> Open() override {
            auto stream = input_->Open();
            if (!stream || !file_) return stream;
            if (opened_.exchange(true)) {
                file_->reopened = true;
                return stream;
            }
            return std::make_unique<Stream>(std::move(*stream), file_);
        }
    };
    friend class FilePlanCache;
    std::shared_ptr<iceberg::FileIO> source_;
    std::mutex mutex_;
    size_t available_ = 512 * 1024;
    std::vector<std::shared_ptr<Capture>> inputs_;

public:
    explicit PlanInputs(std::shared_ptr<iceberg::FileIO> io) : source_(std::move(io)) {}

    iceberg::Result<std::unique_ptr<iceberg::InputFile>> NewInputFile(std::string uri) override {
        auto input = source_->NewInputFile(uri);
        if (!input) return input;
        std::lock_guard lock(mutex_);
        if (!available_) return input;
        // Both TableMetadataUtil::Read and the Avro reader query the size.
        // Forward the first error, and never repeat this IO on budget bypass.
        const auto size = (*input)->Size();
        if (!size) return iceberg::unexpected(size.error());
        if (*size <= 0 || inputs_.size() >= 64 || uri.size() >= available_ ||
            uint64_t(*size) >= available_ - uri.size()) {
            available_ = 0;
            return std::make_unique<Input>(std::move(*input), *size);
        }
        available_ -= size_t(*size) + uri.size();
        auto file = std::make_shared<Capture>();
        file->uri = std::move(uri);
        file->size = *size;
        file->bytes.reserve(*size);
        inputs_.push_back(file);
        return std::make_unique<Input>(std::move(*input), *size, std::move(file));
    }
};

enum class FilePlanUse { Acquisition, NdvValidation };

// Each service owns a bounded LRU of completed plans. Never retain an IO,
// transaction, catalog or Iceberg object across requests.
class FilePlanCache {
    using Predicate = std::optional<std::pair<uint32_t, int64_t>>;
    struct Entry {
        std::string table_id;
        int64_t revision, snapshot;
        Predicate predicate;
        std::vector<std::pair<std::string, std::string>> inputs;
        std::vector<std::string> files;
        std::optional<uint64_t> selected_file_rows;
        std::vector<uint64_t> file_bytes;
        std::vector<MetadataColumnSummary> manifest_columns;
        bool matches(const MetadataRead &r, Predicate p) const {
            return table_id == r.table_id && revision == r.revision && snapshot == r.snapshot &&
                   predicate == p && inputs.front().first == r.metadata;
        }
    };
    std::mutex mutex_;
    std::list<std::shared_ptr<const Entry>> plans_;
    static Predicate predicate(std::optional<MetadataIntegerEquality> filter) {
        if (filter) return std::pair{filter->field_id, filter->value};
        return {};
    }
    static bool unchanged(iceberg::FileIO &io, const std::string &uri, const std::string &bytes) {
        auto input = io.NewInputFile(uri);
        if (!input) return false;
        auto size = (*input)->Size();
        if (!size || *size != int64_t(bytes.size())) return false;
        auto stream = (*input)->Open();
        if (!stream) return false;
        std::string current(bytes.size(), '\0');
        auto read = (*stream)->ReadFully(0, std::as_writable_bytes(std::span(current)));
        return (*stream)->Close() && read && current == bytes;
    }

public:
    bool reuse(PlanInputs &io, MetadataRead &r, std::optional<MetadataIntegerEquality> filter,
               FilePlanUse use = FilePlanUse::Acquisition) {
        if (!io.available_ || io.inputs_.size() != 1 || !io.inputs_[0]->complete() ||
            io.inputs_[0]->uri != r.metadata) return false;
        std::shared_ptr<const Entry> plan;
        {
            std::lock_guard lock(mutex_);
            auto it = std::find_if(plans_.begin(), plans_.end(), [&](auto &p) { return p->matches(r, predicate(filter)); });
            if (it == plans_.end()) return false;
            plan = *it;
            plans_.splice(plans_.begin(), plans_, it);
        }
        // Metadata is parsed on every acquisition. Validate its exact input
        // first, then the manifest list before any manifest it referenced.
        if (plan->inputs.front().second != io.inputs_[0]->bytes) return false;
        for (size_t i = 1; i < plan->inputs.size(); ++i) {
            const auto &[uri, bytes] = plan->inputs[i];
            if (!unchanged(*io.source_, uri, bytes)) return false;
        }
        r.files = plan->files;
        r.selected_file_rows = plan->selected_file_rows;
        r.file_bytes = plan->file_bytes;
        if (use == FilePlanUse::Acquisition) r.manifest_columns = plan->manifest_columns;
        else r.manifest_columns.clear();
        return true;
    }

    size_t remember(const PlanInputs &io, const MetadataRead &r, std::optional<MetadataIntegerEquality> filter) {
        // PlanFiles has joined all readers. Incomplete, oversized, nonsequential
        // or multiply opened inputs must never produce a reusable plan.
        if (!io.available_ || io.inputs_.size() < 2 || io.inputs_.front()->uri != r.metadata) return 0;
        size_t remaining = io.available_;
        if (r.table_id.size() > remaining) return 0;
        remaining -= r.table_id.size();
        if (r.file_bytes.size() > remaining / sizeof(uint64_t)) return 0;
        remaining -= r.file_bytes.size() * sizeof(uint64_t);
        for (auto &path : r.files) {
            if (remaining < sizeof(path) || path.size() > remaining - sizeof(path)) return 0;
            remaining -= path.size() + sizeof(path);
        }
        auto plan = std::make_shared<Entry>(Entry{r.table_id, r.revision, r.snapshot, predicate(filter), {}, {}, r.selected_file_rows, r.file_bytes, {}});
        if (r.manifest_columns.size() <= remaining / sizeof(MetadataColumnSummary))
            plan->manifest_columns = r.manifest_columns;
        const auto charged = plan->manifest_columns.capacity() * sizeof(MetadataColumnSummary);
        for (const auto &file : io.inputs_) {
            if (!file->complete()) return 0;
            plan->inputs.emplace_back(file->uri, file->bytes);
        }
        plan->files = r.files;
        std::lock_guard lock(mutex_);
        plans_.remove_if([&](auto &p) { return p->matches(r, plan->predicate); });
        plans_.push_front(std::move(plan));
        if (plans_.size() > 16) plans_.pop_back();
        return charged;
    }
};
} // namespace lemo::metadata::service_algorithms
