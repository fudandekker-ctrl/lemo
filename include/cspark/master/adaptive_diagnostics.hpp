#pragma once
#include <array>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <optional>
#include <ostream>
#include <vector>
#include <string>
#include <iomanip>

namespace cspark {
enum class AdaptiveRule { None, Skew, Broadcast, Coalesce };
enum class AdaptiveCandidateResult { Disabled, NoCandidate, SparseRejected, Selected, NotReached, NotApplicable };
struct AdaptiveDecisionDiagnostic {
    uint32_t stage = 0;
    bool paired = false;
    std::string coalesce_reason;
    // Fixed policy order. A null transform result does not expose which of its
    // internal shape/resource checks rejected it; do not invent that reason.
    std::array<AdaptiveCandidateResult,3> candidates{{AdaptiveCandidateResult::NotReached,AdaptiveCandidateResult::NotReached,AdaptiveCandidateResult::NotReached}};
};
enum class AdaptivePhase { Eligibility, Candidate, Preparation, ProofValidation, Record,
    CurrentValidation, CandidateValidation, ChainValidation, Publication, WriterInstall,
    Activation, OutputInstall, StageInstall, CoordinatorInstall, InputSnapshot, Count };
enum class AdaptiveOutcome { Started, Completed, Failed, Disabled, RecoveryBypass, TableBypass,
    AlreadyChecked, UnsupportedShape, MissingMaterialization, NoCandidate, SparseRejected,
    Selected, NotReached, NotApplicable, BudgetRejected, Stopped, Observed, Count };
// Query-local observer, serialized by the existing scheduler state lock.
// Bounded best-effort records; never consulted for selection, fencing or replay.
class AdaptiveDiagnostics {
public:
    struct Event { uint32_t stage; uint64_t revision; AdaptivePhase phase; AdaptiveOutcome outcome; AdaptiveRule rule; std::optional<uint32_t> source_stage; uint64_t generation=0, blocks=0; std::string reason; };
    explicit AdaptiveDiagnostics(bool enabled=true,size_t limit=1024) noexcept:enabled_(enabled),limit_(limit) {}
    static bool configured() noexcept {const auto *v=std::getenv("CSPARK_AQE_DIAGNOSTICS");return !v || v[0]!='0' || v[1]!='\0';}
    bool enabled() const noexcept {return enabled_;}
    void context(uint32_t stage,uint64_t revision) noexcept {stage_=stage;revision_=revision;}
    void record(AdaptivePhase phase,AdaptiveOutcome outcome,AdaptiveRule rule=AdaptiveRule::None, std::optional<uint32_t> source_stage={},uint64_t generation=0,uint64_t blocks=0,const char *reason=nullptr) noexcept {
        if(!enabled_)return;
        ++counts_[size_t(phase)][size_t(outcome)];
        try {if(events_.size()<limit_)events_.push_back({stage_,revision_,phase,outcome,rule,source_stage,generation,blocks,reason?reason:""});else ++omitted_;}
        catch(...) {++omitted_;}
    }
    class Scope {
    public:
        Scope(AdaptiveDiagnostics *owner,AdaptivePhase phase) noexcept:owner_(owner),phase_(phase),exceptions_(std::uncaught_exceptions()) {
            if(owner_){stage_=owner_->stage_;revision_=owner_->revision_;owner_->record(phase_,AdaptiveOutcome::Started);}
        }
        ~Scope() noexcept {
            if(owner_)emit(std::uncaught_exceptions()>exceptions_?AdaptiveOutcome::Failed:AdaptiveOutcome::Stopped);
        }
        Scope(const Scope &)=delete;Scope &operator=(const Scope &)=delete;
        void complete() noexcept {if(owner_){emit(AdaptiveOutcome::Completed);owner_=nullptr;}}
    private:
        void emit(AdaptiveOutcome outcome) noexcept {
            const auto stage=owner_->stage_;const auto revision=owner_->revision_;
            owner_->context(stage_,revision_);owner_->record(phase_,outcome);owner_->context(stage,revision);
        }
        AdaptiveDiagnostics *owner_;AdaptivePhase phase_;int exceptions_;uint32_t stage_=0;uint64_t revision_=0;
    };
    const std::vector<Event> &events() const noexcept {return events_;}
    uint64_t count(AdaptivePhase phase,AdaptiveOutcome outcome) const noexcept {return counts_[size_t(phase)][size_t(outcome)];}
    uint64_t omitted() const noexcept {return omitted_;}
    static const char *phase_name(AdaptivePhase p) noexcept {
        static const char *names[]={"eligibility","candidate","preparation","proof-validation","record","current-validation","candidate-validation","chain-validation","publication","writer-install","activation","output-install","stage-install","coordinator-install","input-snapshot"};return names[size_t(p)];
    }
    static const char *outcome_name(AdaptiveOutcome o) noexcept {
        static const char *names[]={"started","completed","failed","disabled","recovery-bypass","table-bypass","already-checked","unsupported-shape","missing-materialization","no-candidate","sparse-rejected","selected","not-reached","not-applicable","budget-rejected","stopped","observed"};return names[size_t(o)];
    }
    static const char *rule_name(AdaptiveRule r) noexcept {static const char *names[]={"none","skew","broadcast","coalesce"};return names[size_t(r)];}
    void write(std::ostream &out) const {
        out<<"{\"version\":1,\"advisory\":true,\"omitted\":"<<omitted_<<",\"events\":[";bool first=true;
        for(const auto &e:events_) {
            if(!first)out<<',';first=false;
            out<<"{\"stage\":"<<e.stage<<",\"revision\":"<<e.revision<<",\"phase\":\""<<phase_name(e.phase)<<"\",\"outcome\":\""<<outcome_name(e.outcome)<<"\",\"rule\":\""<<rule_name(e.rule)<<"\",\"source_stage\":";
            if(e.source_stage)out<<*e.source_stage;else out<<"null";
            out<<",\"generation\":"<<e.generation<<",\"blocks\":"<<e.blocks<<",\"reason\":"<<std::quoted(e.reason)<<"}";
        }
        out<<"],\"counts\":[";first=true;
        for(size_t p=0;p<size_t(AdaptivePhase::Count);++p)for(size_t o=0;o<size_t(AdaptiveOutcome::Count);++o)if(counts_[p][o]) {
            if(!first)out<<',';first=false;
            out<<"{\"phase\":\""<<phase_name(AdaptivePhase(p))<<"\",\"outcome\":\""<<outcome_name(AdaptiveOutcome(o))<<"\",\"count\":"<<counts_[p][o]<<"}";
        }
        out<<"]}\n";
    }
private:
    bool enabled_;size_t limit_;uint32_t stage_=0;uint64_t revision_=0,omitted_=0;
    std::array<std::array<uint64_t,size_t(AdaptiveOutcome::Count)>,size_t(AdaptivePhase::Count)> counts_{};
    std::vector<Event> events_;
};
} // namespace cspark
