#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_execution.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/common/log_record.hpp"
#include <algorithm>
#include <condition_variable>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <sys/file.h>
#include <thread>

namespace lemo {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument(message);
}
bool terminal_rewrite(const std::string &state) {
    return state == "committed" || state == "conflict" || state == "aborted";
}
class RewriteSelectorLock {
public:
    explicit RewriteSelectorLock(const fs::path &path) {
        fd_ = open(path.c_str(),O_CREAT|O_RDWR|O_CLOEXEC|O_NOFOLLOW,0600);
        if (fd_ >= 0 && flock(fd_,LOCK_EX|LOCK_NB) == 0) return;
        if (fd_ >= 0) close(fd_);
        throw std::runtime_error("cannot acquire compaction selection ownership");
    }
    ~RewriteSelectorLock() { close(fd_); }
    RewriteSelectorLock(const RewriteSelectorLock &) = delete;
    RewriteSelectorLock &operator=(const RewriteSelectorLock &) = delete;
private:
    int fd_;
};
} // namespace
metadata::NdvDecision collect_managed_ndv(MetadataClient &client, const MetadataRead &read,
                                         const std::string &version, const metadata::NdvPolicy &policy,
                                         const NdvExecution &execute, const CancellationContext &cancel) {
    using metadata::NdvReason;
    if (!policy.enabled) return {NdvReason::Disabled};
    cancel();
    const auto decision = client.plan_ndv(read, version, policy, cancel);
    if (decision.reason != NdvReason::Collect) return decision;
    const auto field = std::find_if(read.schema.begin(), read.schema.end(),
        [&](const auto &column) { return column.id == decision.field_id; });
    require(field != read.schema.end() && field->type == LogicalType{LogicalTypeId::BigInt} &&
            read.selected_file_rows && *read.selected_file_rows && *read.selected_file_rows <= policy.max_rows &&
            !read.files.empty() && read.files.size() <= policy.max_files, "invalid NDV scan decision");
    cancel();
    const auto result = execute(fixed_metadata_source(read), static_cast<size_t>(field - read.schema.begin()), cancel);
    cancel();
    require(result.rows == *read.selected_file_rows && result.non_null <= result.rows &&
            result.estimate <= result.non_null && (result.estimate == 0) == (result.non_null == 0),
            "incomplete or inconsistent NDV aggregate");
    client.publish_ndv(read, version, field->id, result, cancel);
    return decision;
}

StatementPlan make_metadata_rewrite_statement(const std::string &source, const lemo::MetadataRewritePreview &preview) {
    const auto &base = preview.base;
    lemo::SourceBinding target{source,base.schema,
        lemo::SourceSnapshot{base.table_id,base.revision,base.metadata,base.snapshot}};
    lemo::StatementPlan rewrite{lemo::rewrite_files_query(target),std::move(target)};
    rewrite.rewrite_partition = preview.partition;
    for (const auto &file : preview.files) rewrite.rewrite_files.push_back(file.path);
    return rewrite;
}
struct MetadataRewriteSelector::Impl {
    Impl(MetadataMaintenanceOptions config, Discover discover, NextCheck next_check,
        const Endpoint &metadata, const fs::path &root)
        : config_(std::move(config)), discover_(std::move(discover)), next_check_(std::move(next_check)),
          metadata_(metadata), checked_directory_(fs::absolute(root / "auto-rewrite-checked").lexically_normal()),
          lock_(checked_directory_.parent_path() / "auto-rewrite-selector.lock") {}

    std::optional<Candidate> select() {
        const auto now = std::chrono::steady_clock::now();
        if (fallback_targets_.empty() && now >= next_discovery_ && sweep_turn_) {
            if (auto discovered = discover_(metadata_)) {
                fallback_targets_ = std::move(*discovered);
            } else {
                next_discovery_ = now + std::chrono::minutes(5);
            }
        }
        decltype(next_check_(metadata_)) queued;
        if (!sweep_turn_ || fallback_targets_.empty()) {
            try {
                queued = next_check_(metadata_);
            } catch (const MetadataError &error) {
                if (error.code != MetadataErrorCode::Unsupported) throw;
                // Older metadata deployments retain the original polling path.
                next_discovery_ = now;
            }
        }
        std::string source;
        MetadataTable table;
        // Give the periodic sweep a turn even under continuous writes.
        if (!fallback_targets_.empty() && (!queued || sweep_turn_)) {
            auto candidate = fallback_targets_.begin();
            source = candidate->first;
            table = candidate->second;
            fallback_targets_.erase(candidate);
            queued.reset();
        } else if (queued) {
            source = queued->first;
            table = queued->second.table;
        } else {
            sweep_turn_ = !sweep_turn_;
            return std::nullopt;
        }
        sweep_turn_ = !sweep_turn_;
        const auto current = metadata_.describe_table_v2(table,{},5000).table;
        if (already_checked(current)) {
            if (queued && current.table_id == queued->second.table_id &&
                current.metadata == queued->second.metadata)
                metadata_.finish_data_rewrite_check(queued->second);
            return std::nullopt;
        }
        auto preview = config_.partition
            ? metadata_.preview_rewrite(table,config_.partition,5000)
            : metadata_.preview_rewrite(table,std::nullopt,5000,config_.min_files,config_.target_bytes);
        if (preview.files.size() < (config_.partition ? config_.min_files : 2)) {
            const auto &base = preview.base;
            lemo::durable_metadata::write(checked_path(base.table, base.table_id),
                                          checked_snapshot(base.snapshot));
            if (queued && base.table_id == queued->second.table_id && base.metadata == queued->second.metadata)
                metadata_.finish_data_rewrite_check(queued->second);
            return std::nullopt;
        }
        return Candidate{std::move(source),std::move(preview)};
    }

private:
    fs::path checked_path(const MetadataTable &table, const std::string &table_id) const {
        std::ostringstream key;
        key << std::quoted(table.catalog) << ' ' << std::quoted(table_id);
        return checked_directory_ / lemo::fingerprint_bytes(key.str()).sha256;
    }
    std::string checked_snapshot(int64_t snapshot) const {
        std::ostringstream record;
        record << "LEMO_AUTO_REWRITE_CHECKED 1\n" << snapshot << ' ' << config_.min_files << ' '
               << config_.target_bytes << ' ';
        if (config_.partition) record << *config_.partition;
        else record << "automatic";
        record << '\n';
        return record.str();
    }
    bool already_checked(const MetadataTableInfo &table) const {
        try {
            return lemo::durable_metadata::read(checked_path(table.table, table.table_id)) ==
                   checked_snapshot(table.snapshot);
        } catch (const std::runtime_error &) {
            // Missing or damaged cache records can always be rebuilt by preview.
            return false;
        }
    }

    MetadataMaintenanceOptions config_;
    Discover discover_;
    NextCheck next_check_;
    MetadataClient metadata_;
    fs::path checked_directory_;
    RewriteSelectorLock lock_;
    std::chrono::steady_clock::time_point next_discovery_{};
    Targets fallback_targets_;
    bool sweep_turn_ = false;
};

MetadataRewriteSelector::MetadataRewriteSelector(MetadataMaintenanceOptions config, Discover discover,
    NextCheck next_check, const Endpoint &metadata, const fs::path &root)
    : impl_(std::make_unique<Impl>(std::move(config),std::move(discover),std::move(next_check),metadata,root)) {}
MetadataRewriteSelector::~MetadataRewriteSelector() = default;
std::optional<MetadataRewriteSelector::Candidate> MetadataRewriteSelector::select() { return impl_->select(); }

struct MetadataMaintenanceService::Impl {
public:
    Impl(MetadataMaintenanceOptions config, Select select, Resolve resolve, Sample sample,
        const lemo::Endpoint &metadata, lemo::ClusterQueryService &coordinator, const fs::path &root,
        std::shared_ptr<lemo::MetadataReadManager> reads)
        : config_(std::move(config)), select_(std::move(select)), resolve_(std::move(resolve)),
          sample_(std::move(sample)), metadata_(metadata), coordinator_(coordinator),
          journal_(fs::absolute(root / "auto-rewrite.pending").lexically_normal()), reads_(std::move(reads)),
          worker_([this] { run(); }) {}
    ~Impl() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        wake_.notify_one();
        worker_.join();
    }

private:
    void report(const char *event, const std::string &operation, const std::string &message) {
        lemo::capture_log([&] {
            lemo::LogRecord record("master","auto_rewrite","INFO",event);
            record.field("operation_id",operation).field("source",active_source_).field("message",message);
            lemo::emit_log(std::clog,std::move(record));
        });
    }
    void step() {
        if (!fs::exists(fs::symlink_status(journal_))) {
            const auto now = std::chrono::steady_clock::now();
            if (!config_.enabled || now < next_rewrite_ || !coordinator_.maintenance_available()) return;
            auto candidate = select_();
            if (!candidate) return;
            const auto &[source,preview] = *candidate;
            const auto table = resolve_(source);
            require(table.catalog == preview.base.table.catalog && table.ns == preview.base.table.ns &&
                    table.name == preview.base.table.name,"rewrite preview differs from its configured source");
            active_source_ = source;
            uint64_t bytes = 0;
            for (const auto &file : preview.files) bytes += file.bytes;
            next_rewrite_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(
                (bytes * 1000 + config_.bytes_per_second - 1) / config_.bytes_per_second);
            const auto rewrite = make_metadata_rewrite_statement(source,preview);
            lemo::validate_statement(rewrite);
            std::random_device random;
            std::ostringstream id;
            id << "auto-rewrite-";
            for (int i = 0; i < 4; ++i) id << std::hex << std::setw(8) << std::setfill('0') << random();
            std::ostringstream payload;
            payload << std::quoted(source) << ' ' << std::quoted(config_.principal) << ' '
                    << std::quoted(id.str()) << '\n';
            lemo::metadata_rewrite_preview(payload,preview);
            lemo::durable_metadata::write(journal_,payload.str());
            query_ = coordinator_.submit_maintenance_rewrite(id.str(),config_.principal,rewrite);
            report("auto_rewrite_submitted",id.str(),query_);
            return;
        }
        std::istringstream input(lemo::durable_metadata::read(journal_));
        std::string source,principal,operation;
        require(bool(input >> std::quoted(source) >> std::quoted(principal) >> std::quoted(operation)),
            "invalid automatic rewrite journal");
        const auto preview = lemo::metadata_rewrite_preview(input);
        input >> std::ws;
        const auto table = resolve_(source);
        require(input.eof() && preview.base.table.catalog == table.catalog &&
            preview.base.table.ns == table.ns && preview.base.table.name == table.name,
            "pending automatic rewrite belongs to a different table mapping");
        active_source_ = source;
        if (!query_.empty()) {
            if (coordinator_.maintenance_query_running(query_)) return;
            query_.clear();
        }
        auto result = metadata_.rewrite_operation(table,operation,false,5000);
        bool no_handoff = false;
        if (result.state == "preparing" || result.state == "unknown") {
            const std::string prefix = "auto-rewrite-";
            require(operation.size() == prefix.size()+32 && operation.rfind(prefix,0)==0 &&
                operation.find_first_not_of("0123456789abcdef",prefix.size())==operation.npos,
                "invalid recovered automatic rewrite identity");
            const auto job = journal_.parent_path() / "metadata-writes" / operation;
            no_handoff = result.state == "unknown" && !fs::exists(fs::symlink_status(job / "metadata-write.txt"));
            if (!no_handoff) {
                const auto write = lemo::read_metadata_write(job);
                std::vector<std::string> paths;
                for (const auto &candidate : preview.files) paths.push_back(candidate.path);
                require(write.operation == operation && write.table.catalog == table.catalog &&
                    write.table.ns == table.ns && write.table.name == table.name &&
                    write.table_id == preview.base.table_id && write.base_metadata == preview.base.metadata &&
                    write.rewrite_partition == preview.partition && write.rewrite_files == paths,
                    "recovered rewrite handoff differs from its pending record");
                if (reads_->query_drained(write.query))
                    result.state = metadata_.abort_unsealed_rewrite(write,5000);
            }
        }
        if (result.state == "ready" || result.state == "committing")
            result = metadata_.rewrite_operation(table,operation,true,10000);
        if (no_handoff || terminal_rewrite(result.state)) {
            lemo::durable_metadata::erase(journal_);
            query_.clear();
            last_message_.clear();
            report("auto_rewrite_finished",operation,no_handoff ? "not_submitted" : result.state);
        } else if (result.state != last_message_) {
            last_message_ = result.state;
            report("auto_rewrite_waiting",operation,result.state);
        }
    }
    void run() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!wake_.wait_for(lock,std::chrono::milliseconds(config_.interval_ms),[&] { return stopping_; })) {
            lock.unlock();
            try {
                if (sample_) sample_(metadata_);
                step();
                last_error_.clear();
            } catch (const std::exception &error) {
                if (last_error_ != error.what()) {
                    last_error_ = error.what();
                    report("auto_rewrite_retry",{},last_error_);
                }
            }
            lock.lock();
        }
    }

    MetadataMaintenanceOptions config_;
    Select select_;
    Resolve resolve_;
    Sample sample_;
    lemo::MetadataClient metadata_;
    lemo::ClusterQueryService &coordinator_;
    fs::path journal_;
    std::shared_ptr<lemo::MetadataReadManager> reads_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stopping_ = false;
    std::string active_source_, query_, last_message_, last_error_;
    std::chrono::steady_clock::time_point next_rewrite_{};
    std::thread worker_;
};

MetadataMaintenanceService::MetadataMaintenanceService(MetadataMaintenanceOptions config,
    Select select, Resolve resolve, Sample sample, const Endpoint &metadata, ClusterQueryService &coordinator,
    const std::filesystem::path &root, std::shared_ptr<MetadataReadManager> reads)
    : impl_(std::make_unique<Impl>(std::move(config), std::move(select), std::move(resolve), std::move(sample),
          metadata, coordinator, root, std::move(reads))) {}
MetadataMaintenanceService::~MetadataMaintenanceService() = default;
} // namespace lemo
