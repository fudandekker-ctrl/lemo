#pragma once
#include "cspark/master/coordinator.hpp"
#include "cspark/transaction/append.hpp"

namespace cspark {
struct InsertRecoveryContext {
    std::string query_id;
    Endpoint catalog;
    std::string table_id;
    LocalAppendRequest request;
    std::string storage;
    std::string s3_prefix;
};
// Save before any Catalog begin/reservation or Worker dispatch. Does not commit a table.
void save_insert_context(const std::filesystem::path &job, const InsertRecoveryContext &context,
                         const ExecutionPlan &plan);
InsertRecoveryContext read_insert_context(const std::filesystem::path &job, const std::string &query,
                                         const ExecutionPlan &plan);
// Reconstruct original S3 reservation/confirmation callbacks. Recovery requires an
// existing Prepared request and exact replay of its immutable Catalog payload.
TablePublicationCallbacks insert_publication_callbacks(const InsertRecoveryContext &context,
    const ExecutionPlan &plan, bool recovery = true, bool allow_committed = false);
// Completes a published remote handoff under the query lease; exact append replay
// reconciles unknown commit outcomes. No tasks are submitted. After confirmed
// commit, selected Worker copies are released best-effort; failures remain pending.
CatalogSnapshot commit_recovered_insert(const std::filesystem::path &job, const std::string &query);
} // namespace cspark
