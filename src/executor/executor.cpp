#include "cspark/executor/executor.hpp"
#include "cspark/duckdb/builtin_identity.hpp"
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/parallel/task_scheduler.hpp>

#include <filesystem>
#include <thread>

namespace cspark {
namespace {
struct Statement {
    duckdb_prepared_statement value = nullptr;
    ~Statement() { duckdb_destroy_prepare(&value); }
};
struct Pending {
    duckdb_pending_result value = nullptr;
    ~Pending() { duckdb_destroy_pending(&value); }
};
struct Result {
    duckdb_result value{};
    ~Result() { duckdb_destroy_result(&value); }
};
struct Chunk {
    duckdb_data_chunk value = nullptr;
    ~Chunk() { duckdb_destroy_data_chunk(&value); }
};
struct Connection {
    duckdb_connection value = nullptr;
    ~Connection() { duckdb_disconnect(&value); }
};
std::string error(const char *message) {
    return message ? message : "unknown DuckDB error";
}
} // namespace

std::string sql_string(const std::string &value) {
    if (value.find('\0') != std::string::npos) {
        throw std::invalid_argument("SQL strings cannot contain NUL");
    }
    std::string result = "'";
    for (char c : value) {
        result += c;
        if (c == '\'') result += '\'';
    }
    return result + "'";
}

void ExecutorResources::validate() const {
    if (!threads || threads > static_cast<uint64_t>(INT32_MAX))
        throw std::invalid_argument("DuckDB threads must be in 1..INT32_MAX");
    if (!memory_bytes || memory_bytes > static_cast<uint64_t>(INT64_MAX))
        throw std::invalid_argument("DuckDB memory bytes must be in 1..INT64_MAX");
    if (max_temp_bytes && *max_temp_bytes > static_cast<uint64_t>(INT64_MAX))
        throw std::invalid_argument("DuckDB maximum temporary bytes must be in 0..INT64_MAX");
}

DuckDBExecutor::DuckDBExecutor(const std::string &temp_directory)
    : DuckDBExecutor(temp_directory, ExecutorResources{}) {}

DuckDBInstance::DuckDBInstance(const std::string &temp_directory, const ExecutorResources &resources)
    : resources_(resources) {
    resources.validate();
    std::filesystem::create_directories(temp_directory);
    duckdb_config config = nullptr;
    if (duckdb_create_config(&config) == DuckDBError) {
        throw std::runtime_error("cannot create DuckDB configuration");
    }
    auto configure = [&](const char *key, const char *value) {
        return duckdb_set_config(config, key, value) == DuckDBSuccess;
    };
    const auto threads = std::to_string(resources.threads);
    const auto memory = std::to_string(resources.memory_bytes) + "B";
    const auto max_temp = resources.max_temp_bytes ? std::to_string(*resources.max_temp_bytes) + "B" : "";
    const bool configured = configure("threads", threads.c_str()) && configure("memory_limit", memory.c_str()) &&
                            configure("temp_directory", temp_directory.c_str()) &&
                            (!resources.max_temp_bytes || configure("max_temp_directory_size", max_temp.c_str())) &&
                            configure("scheduler_process_partial", resources.process_partial ? "true" : "false") &&
                            configure("allow_unsigned_extensions", "false");
    char *message = nullptr;
    const auto status = configured ? duckdb_open_ext(nullptr, &database_, config, &message) : DuckDBError;
    duckdb_destroy_config(&config);
    if (status == DuckDBError) {
        const auto detail = error(message);
        duckdb_free(message);
        if (database_) duckdb_close(&database_);
        throw std::runtime_error("opening DuckDB: " + detail);
    }
    duckdb_free(message);
    try {
        if(!builtin_identities_ready()) {
            Connection connection;
            if(duckdb_connect(database_,&connection.value)==DuckDBError)
                throw std::runtime_error("cannot connect to capture fixed builtin identities");
            initialize_builtin_identities(*reinterpret_cast<duckdb::Connection *>(connection.value));
        }
    } catch(...) {duckdb_close(&database_);throw;}
    if (resources.max_temp_bytes) {
        // In v1.4.3 open-time configuration reports this value but does not apply
        // it to the buffer manager. SET on the live instance calls SetSwapLimit.
        // Complete this before making the instance available to task connections.
        try {
            Connection connection;
            if (duckdb_connect(database_, &connection.value) == DuckDBError)
                throw std::runtime_error("cannot connect to configure DuckDB spill limit");
            Result result;
            const auto sql = "SET max_temp_directory_size=" + sql_string(max_temp);
            if (duckdb_query(connection.value, sql.c_str(), &result.value) == DuckDBError)
                throw std::runtime_error("configuring DuckDB spill limit: " + error(duckdb_result_error(&result.value)));
        } catch (...) {
            duckdb_close(&database_);
            throw;
        }
    }
    try {
        Connection connection;
        if (duckdb_connect(database_, &connection.value) == DuckDBError)
            throw std::runtime_error("cannot connect to initialize shared memory accounting");
        auto &native = *reinterpret_cast<duckdb::Connection *>(connection.value);
        // ClientContext's manager is connection-owned in DuckDB 2.0.0.
        // Use the database-owned manager beyond this connection lifetime.
        buffer_manager_ = &duckdb::BufferManager::GetBufferManager(*native.context->db);
    } catch (...) { duckdb_close(&database_); throw; }
}
DuckDBInstance::~DuckDBInstance() { duckdb_close(&database_); }

uint64_t DuckDBInstance::memory_used() const { return buffer_manager_->GetUsedMemory(); }

ExecutorResources DuckDBInstance::resources() const {
    std::lock_guard<std::mutex> lock(configuration_mutex_);
    return resources_;
}
void DuckDBInstance::configure(const ExecutorResources &target) {
    target.validate();
    std::lock_guard<std::mutex> lock(configuration_mutex_);
    Connection connection;
    if (duckdb_connect(database_, &connection.value) == DuckDBError) throw std::runtime_error("cannot connect to update resources");
    auto set = [&](const std::string &name, const std::string &value) {
        Result result;
        if (duckdb_query(connection.value, ("SET " + name + "=" + value).c_str(), &result.value) == DuckDBError)
            throw std::runtime_error("updating " + name + ": " + error(duckdb_result_error(&result.value)));
    };
    // Each successful SET is reflected immediately; this is not a multi-setting transaction.
    // Memory SET writes DBConfig before attempting eviction. Restore its config on failure.
    if (target.memory_bytes != resources_.memory_bytes) {
        const auto previous = resources_.memory_bytes;
        try { set("memory_limit", sql_string(std::to_string(target.memory_bytes) + "B")); }
        catch (...) {
            auto failure = std::current_exception();
            set("memory_limit", sql_string(std::to_string(previous) + "B"));
            std::rethrow_exception(failure);
        }
        auto &native = *reinterpret_cast<duckdb::Connection *>(connection.value);
        resources_.memory_bytes = duckdb::BufferManager::GetBufferManager(*native.context).GetMaxMemory();
        if (resources_.memory_bytes != target.memory_bytes) throw std::runtime_error("memory limit did not converge");
    }
    if (spill_configuration_uncertain_ || target.max_temp_bytes != resources_.max_temp_bytes) {
        const auto previous = resources_.max_temp_bytes;
        const auto apply_spill = [&](const std::optional<uint64_t> &limit) {
            if (limit) set("max_temp_directory_size", sql_string(std::to_string(*limit) + "B"));
            else {
                Result result;
                if (duckdb_query(connection.value, "RESET max_temp_directory_size", &result.value) == DuckDBError)
                    throw std::runtime_error(error(duckdb_result_error(&result.value)));
            }
            auto &native = *reinterpret_cast<duckdb::Connection *>(connection.value);
            const auto configured = duckdb::DBConfig::GetConfig(*native.context).options.maximum_swap_space;
            const auto expected = limit ? *limit : duckdb::DConstants::INVALID_INDEX;
            if (configured != expected) throw std::runtime_error("spill configuration did not converge");
            // The actual limit exists only after the temporary directory is used.
            const auto actual = duckdb::BufferManager::GetBufferManager(*native.context).GetMaxSwap();
            if (limit && actual.IsValid() && actual.GetIndex() != *limit)
                throw std::runtime_error("spill limit did not converge");
        };
        spill_configuration_uncertain_ = true;
        try {
            apply_spill(target.max_temp_bytes);
        } catch (...) {
            const auto failure = std::current_exception();
            // RESET in pinned 2.0.0 clears DBConfig before attempting SetSwapLimit.
            // Force restoration even when the cached budget still equals previous.
            // Leave uncertainty set if this throws so outer rollback cannot skip it.
            apply_spill(previous);
            spill_configuration_uncertain_ = false;
            std::rethrow_exception(failure);
        }
        resources_.max_temp_bytes = target.max_temp_bytes;
        spill_configuration_uncertain_ = false;
    }
    if (target.process_partial != resources_.process_partial) {
        set("scheduler_process_partial", target.process_partial ? "true" : "false");
        resources_.process_partial = target.process_partial;
    }
    if (target.threads != resources_.threads) {
        set("threads", std::to_string(target.threads));
        auto &native = *reinterpret_cast<duckdb::Connection *>(connection.value);
        resources_.threads = duckdb::TaskScheduler::GetScheduler(*native.context).NumberOfThreads();
        if (resources_.threads != target.threads) throw std::runtime_error("thread count did not converge");
    }
}

DuckDBExecutor::DuckDBExecutor(const std::string &temp_directory, const ExecutorResources &resources)
    : DuckDBExecutor(std::make_shared<DuckDBInstance>(temp_directory, resources)) {}

DuckDBExecutor::DuckDBExecutor(std::shared_ptr<DuckDBInstance> instance) : instance_(std::move(instance)) {
    if (!instance_) throw std::invalid_argument("missing DuckDB instance");
    if (duckdb_connect(instance_->database_, &connection_) == DuckDBError)
        throw std::runtime_error("cannot connect to DuckDB");
    try {
        auto &native = *reinterpret_cast<duckdb::Connection *>(connection_);
        duckdb::HTTPTransportManager::SetInterruptFlag(*native.context, stopped_);
    } catch (...) {
        duckdb_disconnect(&connection_);
        throw;
    }
}

void DuckDBExecutor::initialize_shared(const std::string &key, const std::function<void()> &initialize) {
    std::lock_guard<std::mutex> lock(instance_->configuration_mutex_);
    if (instance_->initialized_.count(key)) return;
    initialize(); instance_->initialized_.insert(key);
}

duckdb::FileSystem &DuckDBExecutor::register_file_system(const std::string &key,
    std::unique_ptr<duckdb::FileSystem> filesystem) {
    std::lock_guard<std::mutex> lock(instance_->configuration_mutex_);
    const auto found = instance_->file_systems_.find(key);
    if (found != instance_->file_systems_.end()) return *found->second;
    // Allocate bookkeeping before transferring ownership to DuckDB.
    const auto entry = instance_->file_systems_.emplace(key, filesystem.get());
    try {
        auto &connection = *reinterpret_cast<duckdb::Connection *>(connection_);
        duckdb::unique_ptr<duckdb::FileSystem> native(filesystem.release());
        duckdb::FileSystem::GetFileSystem(*connection.context).RegisterSubSystem(std::move(native));
    } catch (...) { instance_->file_systems_.erase(entry.first); throw; }
    return *entry.first->second;
}

void DuckDBExecutor::detach_task_database(const std::string &alias) {
    DuckDBExecutor cleanup(instance_);
    cleanup.query("DETACH " + sql_identifier(alias));
}

QueryStats DuckDBExecutor::query(const std::string &sql,
                                const std::function<bool(duckdb_data_chunk)> &consume) {
    if (active_.exchange(true)) throw std::logic_error("executor already has an active query");
    struct ActiveGuard {
        std::atomic<bool> &active;
        ~ActiveGuard() { active.store(false); }
    } guard{active_};
    cancelled_.store(false);
    auto check_cancel = [&] {
        if (cancelled_.load() || stopped_->load()) throw Cancelled();
    };
    auto fail = [&](const char *message, DuckDBQueryPhase phase,
                    std::optional<duckdb_error_type> type = std::nullopt) {
        check_cancel();
        throw DuckDBQueryError(error(message), phase, type);
    };
    check_cancel();
    Statement statement;
    if (duckdb_prepare(connection_, sql.c_str(), &statement.value) == DuckDBError) {
        fail(duckdb_prepare_error(statement.value), DuckDBQueryPhase::Prepare);
    }
    check_cancel();
    Pending pending;
    if (duckdb_pending_prepared_streaming(statement.value, &pending.value) == DuckDBError) {
        fail(duckdb_pending_error(pending.value), DuckDBQueryPhase::Pending);
    }
    while (true) {
        check_cancel();
        const auto state = duckdb_pending_execute_task(pending.value);
        if (state == DUCKDB_PENDING_ERROR) fail(duckdb_pending_error(pending.value), DuckDBQueryPhase::Pending);
        if (state == DUCKDB_PENDING_RESULT_READY) break;
        std::this_thread::yield();
    }
    check_cancel();
    Result result;
    if (duckdb_execute_pending(pending.value, &result.value) == DuckDBError) {
        fail(duckdb_result_error(&result.value), DuckDBQueryPhase::Execute, duckdb_result_error_type(&result.value));
    }
    QueryStats stats;
    while (true) {
        check_cancel();
        Chunk chunk{duckdb_fetch_chunk(result.value)};
        if (!chunk.value) {
            const char *message = duckdb_result_error(&result.value);
            if (message) fail(message, DuckDBQueryPhase::Fetch, duckdb_result_error_type(&result.value));
            break;
        }
        const auto size = duckdb_data_chunk_get_size(chunk.value);
        if (!size) break;
        stats.rows += size;
        ++stats.batches;
        if (consume && !consume(chunk.value)) {
            request_cancel();
            throw Cancelled();
        }
    }
    check_cancel();
    return stats;
}

void DuckDBExecutor::request_cancel() {
    cancelled_.store(true);
    duckdb_interrupt(connection_);
}

void DuckDBExecutor::request_stop() {
    stopped_->store(true);
    request_cancel();
    std::lock_guard<std::mutex> lock(stop_mutex_);
    if (stop_handler_) stop_handler_();
}

void DuckDBExecutor::check_stopped() const {
    if (stopped_->load()) throw Cancelled();
}

void DuckDBExecutor::set_stop_handler(std::function<void()> handler) {
    std::lock_guard<std::mutex> lock(stop_mutex_);
    stop_handler_ = std::move(handler);
    if (stopped_->load() && stop_handler_) stop_handler_();
}

std::string DuckDBExecutor::version() { return duckdb_library_version(); }
} // namespace cspark
