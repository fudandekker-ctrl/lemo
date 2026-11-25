// Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/catalyst/connector/write/writer_commit_message.hpp"
#include <map>
namespace lemo::execution::datasources {
class WriteJobDescription;
struct FileWriteJobContext {
    std::map<std::string,std::string> configuration;
};
struct FileNameSpec { std::string prefix, suffix; };
// Candidate facts only. CommitJob must validate these against the ORIGINAL
// OutputTracker-selected Attempts; it cannot choose outputs or commit a snapshot itself.
struct TaskCommitMessage {
    std::string write_job_uuid;
    std::optional<NativeExecutionIdentity> native_identity;
    // Stable reference/digest of the original candidate facts. The existing
    // TaskServices/OutputTracker owner resolves and verifies them; this module
    // neither carries/decodes the EP Task manifest nor maintains another index.
    std::string candidate_reference, candidate_digest;
};
class FileCommitProtocol : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileCommitProtocol>;
    virtual void setup_job(QueryExecutionSession::Ptr, const FileWriteJobContext &) const = 0;
    // Delegate final publication exactly once to the existing independent
    // metadata/transaction authority after original selected-candidate checks.
    // A job submission adapter must not have published that metadata earlier.
    virtual void commit_job(QueryExecutionSession::Ptr, const FileWriteJobContext &,
        const std::vector<TaskCommitMessage> &) const = 0;
    virtual void abort_job(QueryExecutionSession::Ptr, const FileWriteJobContext &) const = 0;
    // Source default hook observes success only; selection stays with OutputTracker.
    virtual void on_task_commit(const TaskCommitMessage &) const {}
protected:
    explicit FileCommitProtocol(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::FileWriteJobContext> {
    static execution::datasources::FileWriteJobContext prepare(execution::datasources::FileWriteJobContext value) {
        return {decltype(value.configuration)(value.configuration.begin(),value.configuration.end())};
    }
    static void validate(const execution::datasources::FileWriteJobContext &) noexcept {}
};
}
