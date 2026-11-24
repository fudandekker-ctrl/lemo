#pragma once
#include <memory>
#include <string>
#include <vector>
namespace duckdb { class Connection; }
namespace cspark {
class DuckDBExecutor;
class SparkContext;
class TaskContext;
// A real compilation connection with an exclusively owned session/catalog
// scope. Services must supply the query's actual binding environment.
class NativeRDDCompileSession {
public:
    virtual ~NativeRDDCompileSession() = default;
    virtual duckdb::Connection &connection() = 0;
};
// Every returned location remains valid for this typed lease's whole lifetime.
// A provider may locate only the supplied selected URIs, never resolve latest,
// resplit, substitute another snapshot, or discover additional input files.
class NativeRDDInputLease {
public:
    virtual ~NativeRDDInputLease() = default;
    virtual std::string resolve_selected_uri(const std::string &) = 0;
};
// Services/leases must not retain a TaskContext strongly: Context completion
// listeners retain input lifetime, so a Task back-reference would form a cycle.
class NativeRDDPlanningServices {
public:
    virtual ~NativeRDDPlanningServices() = default;
    virtual std::shared_ptr<SparkContext> spark_context() const = 0;
    virtual std::unique_ptr<NativeRDDCompileSession> open_compile_session() const = 0;
};
// Only task-local computation installs these services. Master EP compilation
// needs the planning base, never a dummy executor/lease provider.
class NativeRDDTaskServices : public NativeRDDPlanningServices {
public:
    // Unique ownership makes each compute attempt's executor independent.
    // TaskContext is borrowed only for this call; retain weak/token cancellation
    // associations, never a strong Context in services/executor/lease callbacks.
    virtual std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const = 0;
    // selected_uris is borrowed for the call; the returned lease owns all
    // required locator values/resources until native stream closure.
    virtual std::unique_ptr<NativeRDDInputLease> open_input_lease(
        const std::vector<std::string> &selected_uris, std::shared_ptr<DuckDBExecutor>) const = 0;
};
} // namespace cspark
