#pragma once
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <ostream>
#include <iomanip>
#include <vector>

namespace cspark {
// Query-local, serialized by the scheduler state lock. Diagnostic only: no
// recovery authority, SQL text, paths, or unbounded metric label values.
class AqeTelemetry {
public:
    enum Phase { Activation, ShuffleBuild, PendingCheck, TrackerUpdate, MaterializationValidate,
        ExpectedBuild, ContractEncodeCompare, MaterializationInstall, TrackerInstall,
        ShuffleInstall, OutputPlanInstall, LifecycleUpdate, CoordinatorInstall,
        Record, RecordProofs, RecordWriterInit, RecordAppend, RecordCurrentCheck, RecordCandidate,
        RecordPlanEncode, RecordCandidateCheck, RecordBaseDigest, RecordPayloadEncode,
        RecordPreviousDigest, RecordRevisionEncode, RecordSnapshotDecode, RecordPayloadDigest,
        RecordWrite, RecordPublish, RecordInstall, Count };
    static const char *name(Phase p) noexcept {
        static const char *names[] = {"activation", "shuffle_build", "pending_check", "tracker_update",
            "materialization_validate", "expected_build", "contract_compare", "materialization_install",
            "tracker_install", "shuffle_install", "output_plan_install", "lifecycle_update", "coordinator_install",
            "record", "record_proofs", "record_writer_init", "record_append", "record_current_check", "record_candidate",
            "record_plan_encode", "record_candidate_check", "record_base_digest", "record_payload_encode",
            "record_previous_digest", "record_revision_encode", "record_snapshot_decode", "record_payload_digest",
            "record_write", "record_publish", "record_install"};
        return names[p];
    }
    struct Metric { uint64_t calls = 0, errors = 0, ns = 0; std::array<uint64_t, 7> buckets{}; };
    struct Span { Phase phase; uint64_t id, parent, begin, end, revision; uint32_t stage; bool error; };
    explicit AqeTelemetry(bool enabled = configured(), size_t limit = 10000) noexcept
        : enabled_(enabled), limit_(limit) {}
    static bool configured() noexcept {
        const auto value = std::getenv("CSPARK_AQE_TELEMETRY");
        return value && value[0] == '1' && value[1] == '\0';
    }
    bool enabled() const noexcept { return enabled_; }
    void context(uint32_t stage, uint64_t revision) noexcept { stage_ = stage; revision_ = revision; }
    class Scope {
    public:
        Scope(AqeTelemetry *owner, Phase phase) noexcept : owner_(owner && owner->enabled_ ? owner : nullptr),
            phase_(phase), exceptions_(std::uncaught_exceptions()) {
            if (owner_) { begin_ = owner_->now(); id_ = ++owner_->sequence_; parent_ = owner_->active_; owner_->active_ = id_; }
        }
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
        ~Scope() noexcept { stop(); }
        void stop() noexcept {
            if (!owner_) return;
            auto &o = *owner_; const auto end = o.now(); const bool error = std::uncaught_exceptions() > exceptions_;
            auto &m = o.metrics_[phase_]; ++m.calls; m.errors += error; m.ns += end-begin_;
            static constexpr uint64_t bounds[] = {100000,1000000,5000000,10000000,50000000,100000000};
            size_t bucket = 0; while (bucket < 6 && end-begin_ > bounds[bucket]) ++bucket;
            ++m.buckets[bucket];
            try { if (o.spans_.size() < o.limit_) o.spans_.push_back({phase_,id_,parent_,begin_,end,o.revision_,o.stage_,error});
                else ++o.dropped_; } catch (...) { ++o.dropped_; }
            o.active_ = parent_; owner_ = nullptr;
        }
    private:
        AqeTelemetry *owner_; Phase phase_; int exceptions_; uint64_t begin_ = 0, id_ = 0, parent_ = 0;
    };
    const std::array<Metric, Count> &metrics() const noexcept { return metrics_; }
    uint64_t dropped() const noexcept { return dropped_; }
    void write_trace(std::ostream &out) const {
        out << "{\"version\":1,\"clock\":\"query_local_steady\",\"dropped_spans\":" << dropped_ << ",\"traceEvents\":[";
        bool first = true;
        for (const auto &s : spans_) {
            if (!first) out << ',';
            first = false;
            out << "{\"name\":\"" << name(s.phase) << "\",\"cat\":\"aqe\",\"ph\":\"X\",\"pid\":1,\"tid\":1,\"ts\":"
                << s.begin/1000.0 << ",\"dur\":" << (s.end-s.begin)/1000.0 << ",\"args\":{\"span_id\":" << s.id
                << ",\"parent_span_id\":" << s.parent << ",\"revision\":" << s.revision << ",\"stage\":" << s.stage
                << ",\"begin_ns\":" << s.begin << ",\"end_ns\":" << s.end << ",\"error\":" << (s.error ? "true" : "false") << "}}";
        }
        out << "]}\n";
    }
    void write_metrics(std::ostream &out) const {
        out << std::setprecision(17);
        out << "# TYPE cspark_aqe_phase_seconds histogram\n# TYPE cspark_aqe_phase_errors_total counter\n";
        static const char *bounds[] = {"0.0001","0.001","0.005","0.01","0.05","0.1","+Inf"};
        for (unsigned i = 0; i < Count; ++i) {
            const auto &m = metrics_[i]; uint64_t cumulative = 0;
            for (size_t b = 0; b < 7; ++b) { cumulative += m.buckets[b];
                out << "cspark_aqe_phase_seconds_bucket{phase=\"" << name(Phase(i)) << "\",le=\"" << bounds[b] << "\"} " << cumulative << '\n'; }
            out << "cspark_aqe_phase_seconds_count{phase=\"" << name(Phase(i)) << "\"} " << m.calls << '\n'
                << "cspark_aqe_phase_seconds_sum{phase=\"" << name(Phase(i)) << "\"} " << m.ns/1e9 << '\n'
                << "cspark_aqe_phase_errors_total{phase=\"" << name(Phase(i)) << "\"} " << m.errors << '\n';
        }
        out << "# TYPE cspark_aqe_trace_dropped_total counter\ncspark_aqe_trace_dropped_total " << dropped_ << '\n';
    }
private:
    uint64_t now() const noexcept { return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-origin_).count(); }
    bool enabled_; size_t limit_; uint32_t stage_ = 0; uint64_t revision_ = 0, sequence_ = 0, active_ = 0, dropped_ = 0;
    std::chrono::steady_clock::time_point origin_ = std::chrono::steady_clock::now();
    std::array<Metric, Count> metrics_{}; std::vector<Span> spans_;
};
} // namespace cspark
