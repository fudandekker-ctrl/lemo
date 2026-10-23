#include "cspark/transaction/internal.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/transport/server.hpp"
#include <atomic>
#include <fstream>
#include <iostream>
#include <thread>
#include <unistd.h>
using namespace cspark;
namespace fs = std::filesystem;
namespace {
void check(bool ok, const char *s) { if (!ok) throw std::runtime_error(s); }
template<class F> void rejects(F f, const char *s) {
    bool rejected = false;
    try { f(); } catch (const std::exception &) { rejected = true; }
    check(rejected, s);
}
Schema schema() { return {{11, "id", {}, false}, {29, "amount", {}, true}}; }
void parquet(const fs::path &p, const std::string &select) {
    DuckDBExecutor executor((p.parent_path() / "fixture-spill").string());
    executor.query("COPY (" + select + ") TO " + sql_string(p.string()) + " (FORMAT PARQUET)");
}
InternalWrite write(const std::string &op, const CatalogSnapshot &base, const fs::path &file,
                    uint64_t rows, InternalWriteMode mode = InternalWriteMode::Append) {
    return {op, "query-" + op, mode, base,
            {{{"query-" + op, 3, 0, 2}, {file.string(), rows, fingerprint_local_file(file)}}}};
}
}
int main() {
    auto root = fs::temp_directory_path() / ("cspark-internal-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        CatalogStore store(root / "catalog.sqlite");
        NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server",
            [&](const std::string &s) { return handle_catalog_request(store, s); });
        server.start();
        CatalogClient client(server.endpoint());
        const auto warehouse = root / "warehouse";
        InternalTransaction tx(client, warehouse);
        InternalWrite create{"create-orders", "create-orders", InternalWriteMode::Create,
                             {"internal-orders", "orders", 0, "", schema()}, {}};
        tx.prepare(create);
        auto s1 = tx.commit(create.operation);
        check(s1.revision == 1 && tx.status(create.operation) == WriteState::Committed, "create not committed");
        check(InternalTableFormat{}.plan(s1, LocalFileIO{}).table.empty_source, "new table is not empty");
        rejects([&] { tx.abort(create.operation); }, "committed write aborted");
        rejects([&] { tx.reclaim(create.operation); }, "committed write reclaimed");
        auto changed = create; changed.base.name = "other";
        rejects([&] { tx.prepare(changed); }, "operation identity reused with another table");
        const auto file = root / "input.parquet";
        parquet(file, "SELECT 1::BIGINT id, 10::BIGINT amount UNION ALL SELECT 2::BIGINT,NULL::BIGINT");
        auto append = write("append-one", s1, file, 2);
        tx.prepare(append); tx.seal(append.operation);
        check(client.load("orders").revision == 1, "sealed files became visible before commit");
        fs::remove(file);
        // Recovery needs the durable sealed copy, never the original Task source.
        InternalTransaction restarted(client, warehouse);
        auto s2 = restarted.commit(append.operation);
        check(s2.revision == 2, "sealed write recovery failed");
        tx.prepare(append); // Exact replay after source loss remains legal.
        check(tx.commit(append.operation).revision == 2, "append replay advanced head");
        auto changed_files = append; changed_files.selected[0].identity.attempt_id++;
        rejects([&] { tx.prepare(changed_files); }, "changed Attempt replay accepted");
        auto plan = InternalTableFormat{}.plan(s2, LocalFileIO{});
        check(plan.table.schema == schema() && plan.table.statistics->rows == 2 && plan.table.files.size() == 1,
              "fixed snapshot schema/statistics mismatch");
        const auto input2 = root / "input2.parquet";
        parquet(input2, "SELECT 3::BIGINT id, 30::BIGINT amount");
        auto a = write("concurrent-a", s2, input2, 1);
        auto b = write("concurrent-b", s2, input2, 1, InternalWriteMode::Overwrite);
        tx.prepare(a); tx.prepare(b); tx.seal(a.operation); tx.seal(b.operation);
        std::atomic<int> successes{0}, conflicts{0};
        std::exception_ptr error_a, error_b;
        auto race = [&](const std::string &op, std::exception_ptr &error) {
            try { CatalogClient c(server.endpoint()); InternalTransaction t(c, warehouse); t.commit(op); ++successes; }
            catch (const CatalogConflict &) { ++conflicts; }
            catch (...) { error = std::current_exception(); }
        };
        std::thread first([&] { race(a.operation, error_a); });
        std::thread second([&] { race(b.operation, error_b); });
        first.join(); second.join();
        if (error_a) std::rethrow_exception(error_a);
        if (error_b) std::rethrow_exception(error_b);
        check(successes == 1 && conflicts == 1 && client.load("orders").revision == 3,
              "concurrent stale writes did not have one CAS winner");
        const auto loser = *tx.status(a.operation) == WriteState::Committed ? b.operation : a.operation;
        tx.abort(loser);
        check(tx.reclaim(loser) == 2 && tx.reclaim(loser) == 0, "aborted object reclamation not idempotent");
        rejects([&] { tx.commit(loser); }, "aborted operation resurrected");
        // Historical table versions and committed file sets survive overwrite and reclamation.
        const auto old = InternalTableFormat{}.plan(client.load("orders", 2), LocalFileIO{});
        check(old.table.files == plan.table.files && fs::exists(old.table.files[0]), "old snapshot changed");
        check(tx.commit(append.operation).revision == 2 && client.load("orders").revision == 3,
              "old receipt depends on current head");
        auto stale = write("unregistered-stale", s1, input2, 1);
        rejects([&] { tx.prepare(stale); }, "stale begin accepted");
        check(!tx.status(stale.operation), "status registered a stale transaction");
        tx.abort(stale.operation);
        check(tx.status(stale.operation) == WriteState::Aborted && tx.reclaim(stale.operation) == 0,
              "journal-only abort did not fence the operation");
        rejects([&] { tx.prepare(stale); }, "journal-only aborted identity resurrected");
        CatalogCommit wrong_abort{create.operation, "foreign-table", "orders", 0, s1.metadata_uri, schema()};
        rejects([&] { client.abort_write(wrong_abort); }, "full-request abort accepted another identity");
        auto base = client.load("orders");
        auto duplicate = write("duplicate", base, input2, 1);
        duplicate.selected.push_back(duplicate.selected[0]);
        duplicate.selected[1].identity.attempt_id++;
        rejects([&] { tx.prepare(duplicate); }, "mixed Attempts of one Task accepted");
        auto bad_query = write("bad-query", base, input2, 1);
        bad_query.selected[0].identity.query_id = "other-query";
        rejects([&] { tx.prepare(bad_query); }, "foreign Query accepted");
        auto wrong_rows = write("wrong-rows", base, input2, 2);
        tx.prepare(wrong_rows);
        rejects([&] { tx.seal(wrong_rows.operation); }, "incorrect row count accepted");
        auto wrong_schema = root / "wrong-schema.parquet";
        parquet(wrong_schema, "SELECT 1::INTEGER id, 2::BIGINT amount");
        auto mismatch = write("wrong-schema", base, wrong_schema, 1);
        tx.prepare(mismatch);
        rejects([&] { tx.seal(mismatch.operation); }, "implicit type coercion accepted");
        auto null_file = root / "null.parquet";
        parquet(null_file, "SELECT NULL::BIGINT id, 2::BIGINT amount");
        auto nulls = write("invalid-null", base, null_file, 1);
        tx.prepare(nulls);
        rejects([&] { tx.seal(nulls.operation); }, "required-column NULL accepted");
        auto damaged = write("changed-content", base, input2, 1);
        tx.prepare(damaged);
        { std::ofstream out(input2, std::ios::app); out << "changed"; }
        rejects([&] { tx.seal(damaged.operation); }, "changed source bytes accepted");
        auto missing = write("missing-source", base, null_file, 1);
        tx.prepare(missing); fs::remove(null_file);
        rejects([&] { tx.commit(missing.operation); }, "partial write silently restarted");
        tx.abort(missing.operation);
        auto zero = root / "zero.parquet";
        parquet(zero, "SELECT 1::BIGINT id, 1::BIGINT amount WHERE false");
        auto empty = write("empty-overwrite", base, zero, 0, InternalWriteMode::Overwrite);
        tx.prepare(empty); auto s4 = tx.commit(empty.operation);
        check(InternalTableFormat{}.plan(s4, LocalFileIO{}).table.statistics->rows == 0, "empty overwrite not empty");
        // Decimal precision, nullable values and dates remain in the internal schema and Parquet bytes.
        Schema types{{1,"d",{TypeKind::Decimal,38,6},true}, {2,"event_date",{TypeKind::Date},true}};
        InternalWrite typed{"create-types","create-types",InternalWriteMode::Create,
                            {"internal-types","types",0,"",types},{}};
        tx.prepare(typed); const auto t1 = tx.commit(typed.operation);
        auto decimal = root / "decimal.parquet";
        parquet(decimal, "SELECT 12345678901234567890123456789012.123456::DECIMAL(38,6) d, DATE '2026-10-23' event_date "
                         "UNION ALL SELECT NULL::DECIMAL(38,6),NULL::DATE");
        auto decimals = write("decimal-append", t1, decimal, 2);
        const auto decimal2 = root / "decimal2.parquet";
        fs::copy_file(decimal, decimal2);
        auto second_decimal = decimals.selected[0];
        second_decimal.identity.task_id = 1; second_decimal.file.path = decimal2.string();
        decimals.selected.push_back(second_decimal);
        tx.prepare(decimals); auto t2 = tx.commit(decimals.operation);
        const auto typed_scan = InternalTableFormat{}.plan(t2, LocalFileIO{});
        check(typed_scan.table.files.size() == 2 && typed_scan.table.statistics->rows == 4,
              "multiple selected terminal Tasks lost");
        DuckDBExecutor reader((root / "typed-read-spill").string());
        bool precise = false, nullable = false;
        reader.query("SELECT CAST(d AS VARCHAR) FROM read_parquet(" + sql_string(typed_scan.table.files[0].string()) + ")",
            [&](duckdb_data_chunk chunk) {
                const auto v = duckdb_data_chunk_get_vector(chunk, 0);
                const auto validity = duckdb_vector_get_validity(v);
                auto values = static_cast<duckdb_string_t *>(duckdb_vector_get_data(v));
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    if (validity && !duckdb_validity_row_is_valid(validity, row)) { nullable = true; continue; }
                    precise |= std::string(duckdb_string_t_data(&values[row]), duckdb_string_t_length(values[row])) ==
                               "12345678901234567890123456789012.123456";
                }
                return true;
            });
        check(precise && nullable, "DECIMAL precision/NULL changed in persisted Parquet");
        check(InternalTableFormat{}.plan(t2, LocalFileIO{}).table.schema == types, "DECIMAL/DATE schema lost");
        auto text = encode_internal_snapshot(decode_internal_snapshot(LocalFileIO{}.read_metadata(t2.metadata_uri)));
        for (const auto &bad : {text + "trailing", std::string("CSPARK_INTERNAL_TABLE 2\n"),
                               std::string("CSPARK_INTERNAL_TABLE 1\n\"x\" \"y\" \"z\" \"\" -1")})
            rejects([&] { decode_internal_snapshot(bad); }, "malformed metadata accepted");
        auto wrong_identity = t2; wrong_identity.table_id = "another-table";
        rejects([&] { InternalTableFormat{}.plan(wrong_identity, LocalFileIO{}); }, "metadata identity mismatch accepted");
        server.stop(); server.join();
        fs::remove_all(root);
        std::cout << "PASS internal Parquet transactions, conflict, recovery and validation\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << "\nartifacts=" << root << '\n'; return 1;
    }
}
