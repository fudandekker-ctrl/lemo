#include "cspark/transaction/internal.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/transport/server.hpp"
#include <atomic>
#include <chrono>
#include <fstream>
#include <iostream>
#include <sstream>
#include <iomanip>
#include <set>
#include <map>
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
// Real transaction/Catalog and filesystem interleavings. Removing the source
// directory models QueryService release; this does not execute QueryService.
void preseal_interleavings(CatalogClient &client, const fs::path &warehouse, const fs::path &root) {
    for (const bool partial : {false, true}) for (const bool cleanup : {false, true}) {
        const auto op = std::string("preseal-") + (partial ? "partial-" : "prepared-") + (cleanup ? "cleaned" : "retained");
        const auto sources = root / op / "query";
        fs::create_directories(sources);
        const auto first = sources / "first.parquet", second = sources / "second.parquet";
        parquet(first, "SELECT 81::BIGINT id, 810::BIGINT amount");
        parquet(second, "SELECT 82::BIGINT id, 820::BIGINT amount");
        const auto base = client.load("orders");
        auto request = write(op, base, first, 1);
        request.selected.push_back({{request.query, 3, 1, 2},
            {second.string(), 1, fingerprint_local_file(second)}});
        {
            InternalTransaction initial(client, warehouse);
            initial.prepare(request);
            check(initial.status(op) == WriteState::Prepared, "prepare lost durable operation");
            check(!fs::exists(warehouse / "operations" / op / "data-0.parquet"), "prepare unexpectedly took source ownership");
            if (partial) {
                fs::rename(second, root / op / "unavailable.parquet");
                rejects([&] { initial.seal(op); }, "seal accepted unavailable second source");
                const auto owned = warehouse / "operations" / op / "data-0.parquet";
                check(fs::is_regular_file(owned) &&
                    fingerprint_local_file(owned).sha256 == request.selected[0].file.fingerprint.sha256,
                    "partial seal did not retain first durable copy");
                check(!fs::exists(warehouse / "operations" / op / "data-1.parquet"), "partial seal published missing second file");
                if (!cleanup) {
                    fs::rename(root / op / "unavailable.parquet", second);
                    fs::remove(first); // Retry must use the already published copy.
                }
            }
        }
        check(client.load("orders").revision == base.revision, "prepare or partial seal advanced table head");
        if (cleanup) {
            fs::remove_all(sources);
            fs::remove(root / op / "unavailable.parquet");
        }
        // Reconstruct the transaction object from durable operation state.
        InternalTransaction recovered(client, warehouse);
        if (cleanup) {
            rejects([&] { recovered.commit(op); }, "source cleanup silently reconstructed missing data");
            check(recovered.status(op) == WriteState::Prepared && !client.committed(op) &&
                client.load("orders").revision == base.revision, "failed resume changed authoritative state");
            rejects([&] { recovered.reclaim(op); }, "unconfirmed operation allowed reclamation");
            recovered.abort(op);
            check(recovered.status(op) == WriteState::Aborted, "abort did not fence failed resume");
            check(recovered.reclaim(op) == (partial ? 1u : 0u) && recovered.reclaim(op) == 0,
                "aborted partial data reclamation lost ownership or idempotence");
            rejects([&] { recovered.commit(op); }, "aborted missing-source operation resurrected");
        } else {
            const auto committed = recovered.commit(op);
            check(committed.revision == base.revision + 1 && recovered.status(op) == WriteState::Committed,
                "retained-source resume failed");
            fs::remove_all(sources);
            check(recovered.commit(op).revision == committed.revision, "receipt replay depended on source lifetime");
            rejects([&] { recovered.reclaim(op); }, "committed recovered data reclaimed");
        }
        std::cerr << "PRESEAL " << op << " partial=" << partial << " cleanup=" << cleanup
            << " outcome=" << (cleanup ? "resume-rejected-aborted-reclaimed" : "committed-replayed") << '\n';
    }
}
void abandonment_cleanup(CatalogClient &client, const fs::path &warehouse, const fs::path &root, Endpoint endpoint) {
    const auto wait = [](const auto &predicate) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(8);
        while (!predicate()) {
            check(std::chrono::steady_clock::now() < until, "asynchronous abandonment did not finish");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    InternalTransaction tx(client, warehouse);
    const auto source = root / "cleanup-input.parquet";
    parquet(source, "SELECT 91::BIGINT id, 910::BIGINT amount");
    const auto base = client.load("orders");
    const auto failed = [&](const std::string &operation) {
        auto request = write(operation, base, source, 1);
        const auto missing = root / (operation + "-missing.parquet");
        fs::copy_file(source, missing);
        request.selected.push_back({{request.query,3,1,0},{missing.string(),1,fingerprint_local_file(missing)}});
        fs::remove(missing);
        rejects([&] { tx.prepare_for_commit(request); }, "pre-commit source failure accepted");
        check(fs::exists(warehouse/"operations"/operation/"abandon.txt") && tx.status(operation)==WriteState::Prepared,
            "failed publication did not persist abandonment before returning");
        return warehouse/"operations"/operation;
    };
    // No worker exists when the failure happens: startup must recover the marker.
    const auto retry = failed("async-retry"), peer = failed("async-peer");
    const auto owned = retry/"data-0.parquet", backup = root/"cleanup-owned-backup.parquet";
    fs::copy_file(owned,backup);
    fs::permissions(owned,fs::perms::owner_write,fs::perm_options::add);
    {std::ofstream output(owned,std::ios::app);output.exceptions(std::ios::badbit|std::ios::failbit);output<<"changed";} // Real reclaim validation failure.
    {
        InternalTransactionCleanup cleanup(endpoint,warehouse);
        wait([&] {return tx.status("async-retry")==WriteState::Aborted && !fs::exists(peer/"abandon.txt");});
        check(fs::exists(retry/"abandon.txt") && fs::exists(owned),"failed reclaim lost retry responsibility");
        const auto restored=retry/"restore.tmp";
        fs::copy_file(backup,restored);
        fs::rename(restored,owned); // No missing-file window visible to the background reclaimer.
        // No wake: periodic retry must finish after the filesystem recovers.
        wait([&] {return !fs::exists(retry/"abandon.txt");});
        check(!fs::exists(owned) && !fs::exists(peer/"data-0.parquet"),"confirmed abandonment left owned data");
    }
    // Identity mismatch must not abandon a previously accepted request.
    auto original=write("async-identity",base,source,1);tx.prepare(original);
    auto different=original;different.query="different";different.selected[0].identity.query_id=different.query;
    rejects([&]{tx.prepare_for_commit(different);},"changed identity accepted");
    check(!fs::exists(warehouse/"operations"/original.operation/"abandon.txt") && tx.status(original.operation)==WriteState::Prepared,
        "identity rejection abandoned original operation");
    tx.abort(original.operation);
    // Once commit begins, transport failure is unknown and cannot request abandonment.
    auto pending=write("async-unknown",base,source,1);tx.prepare_for_commit(pending);
    CatalogStore unreachable_store(root/"offline.sqlite");
    NetworkServer offline({"127.0.0.1",0},"127.0.0.1",root/"offline");
    CatalogRpcService offline_rpc(offline,unreachable_store);offline.start();const auto offline_endpoint=offline.endpoint();
    offline.stop();offline.join();
    CatalogClient unavailable(offline_endpoint,100);InternalTransaction unknown(unavailable,warehouse);
    bool network_unknown=false;
    try {unknown.commit(pending.operation);}catch(const NetworkError &){network_unknown=true;}
    check(network_unknown && !fs::exists(warehouse/"operations"/pending.operation/"abandon.txt"),"unknown commit requested abandonment");
    {
        InternalTransactionCleanup restarted(endpoint,warehouse);restarted.wake();
        std::this_thread::sleep_for(std::chrono::milliseconds(1100));
        check(tx.status(pending.operation)==WriteState::Prepared && fs::exists(warehouse/"operations"/pending.operation/"data-0.parquet"),
            "background scan abandoned unmarked unknown commit");
    }
    const auto committed=tx.commit(pending.operation);
    fs::remove(source);
    check(tx.commit(pending.operation).revision==committed.revision,"unknown commit could not replay original identity");
    auto stale=write("async-prepare-stale",base,backup,1,InternalWriteMode::Overwrite);
    rejects([&]{tx.prepare_for_commit(stale);},"stale prepare accepted");
    const auto stale_dir=warehouse/"operations"/stale.operation;
    check(fs::exists(stale_dir/"abandon.txt"),"post-journal prepare failure lost abandonment");
    // Model a persisted request racing a successful commit: the receipt wins.
    const auto committed_dir=warehouse/"operations"/pending.operation;
    {std::ofstream marker(committed_dir/"abandon.txt");marker.exceptions(std::ios::badbit|std::ios::failbit);marker<<"CSPARK_ABANDON 1\n";}
    {
        InternalTransactionCleanup cleanup(endpoint,warehouse);cleanup.wake();
        wait([&]{return !fs::exists(stale_dir/"abandon.txt") && !fs::exists(committed_dir/"abandon.txt");});
        check(tx.status(stale.operation)==WriteState::Aborted && !fs::exists(stale_dir/"data-0.parquet"),
            "failed prepare did not finish abandonment");
        check(tx.status(pending.operation)==WriteState::Committed && fs::exists(committed_dir/"data-0.parquet") &&
            tx.commit(pending.operation).revision==committed.revision,"cleanup crossed committed receipt fence");
    }
    std::cerr<<"ABANDON startup, retry, peer progress, prepare failure, identity guard and unknown/committed fences passed\n";

}
}
int main() {
    auto root = fs::temp_directory_path() / ("cspark-internal-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        root = fs::canonical(root);
        CatalogStore store(root / "catalog.sqlite");
        NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
        CatalogRpcService catalog_rpc(server,store);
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
        // Overwrite must conflict if an append has already advanced its base.
        tx.commit(a.operation);
        rejects([&] { tx.commit(b.operation); }, "stale overwrite was rebased");
        tx.abort(b.operation);
        check(tx.reclaim(b.operation) == 3 && tx.reclaim(b.operation) == 0, "aborted object reclamation not idempotent");
        rejects([&] { tx.commit(b.operation); }, "aborted operation resurrected");
        // Historical table versions and committed file sets survive overwrite and reclamation.
        const auto old = InternalTableFormat{}.plan(client.load("orders", 2), LocalFileIO{});
        check(old.table.files == plan.table.files && fs::exists(old.table.files[0]), "old snapshot changed");
        check(tx.commit(append.operation).revision == 2 && client.load("orders").revision == 3,
              "old receipt depends on current head");
        auto stale = write("unregistered-stale", s1, input2, 1, InternalWriteMode::Overwrite);
        rejects([&] { tx.prepare(stale); }, "stale begin accepted");
        check(!tx.status(stale.operation), "status registered a stale transaction");
        tx.abort(stale.operation);
        check(tx.status(stale.operation) == WriteState::Aborted && tx.reclaim(stale.operation) == 0,
              "journal-only abort did not fence the operation");
        rejects([&] { tx.prepare(stale); }, "journal-only aborted identity resurrected");
        CatalogCommit wrong_abort{create.operation, "foreign-table", "orders", 0, s1.metadata_uri, schema()};
        rejects([&] { client.abort_write(wrong_abort); }, "full-request abort accepted another identity");
        // Two sealed appends from one base both publish, including recovery
        // after their original Task output is gone. They retain separate copies.
        auto race_base = client.load("orders");
        auto left = write("append-race-left", race_base, input2, 1);
        auto right = write("append-race-right", race_base, input2, 1);
        tx.prepare(left); tx.seal(left.operation); tx.prepare(right); tx.seal(right.operation);
        const auto saved_input = root / "saved-input.parquet";
        fs::rename(input2, saved_input);
        std::atomic<int> successes{0}; std::exception_ptr error_a, error_b;
        auto race = [&](const std::string &op, std::exception_ptr &error) {
            try { CatalogClient c(server.endpoint()); InternalTransaction t(c, warehouse); t.commit(op); ++successes; }
            catch (...) { error = std::current_exception(); }
        };
        std::thread first([&] { race(left.operation, error_a); });
        std::thread second([&] { race(right.operation, error_b); });
        first.join(); second.join();
        if (error_a) std::rethrow_exception(error_a);
        if (error_b) std::rethrow_exception(error_b);
        const auto left_snapshot = decode_internal_snapshot(LocalFileIO{}.read_metadata(client.committed(left.operation)->metadata_uri));
        const auto right_snapshot = decode_internal_snapshot(LocalFileIO{}.read_metadata(client.committed(right.operation)->metadata_uri));
        check(left_snapshot.version == 2 && right_snapshot.version == 2, "new append did not use manifests");
        const auto left_manifest = warehouse / "operations" / left.operation / "manifest-0.txt";
        const auto right_manifest = warehouse / "operations" / right.operation / "manifest-0.txt";
        const auto left_hash = fingerprint_local_file(left_manifest), right_hash = fingerprint_local_file(right_manifest);
        const auto hierarchical = client.snapshot_reference_index(race_base.table_id, race_base.revision + 2);
        check(hierarchical && hierarchical->groups.size() == 4 && hierarchical->roots.size() == 6,
              "snapshot copied data leaves instead of attaching manifest groups");
        const auto head = client.load("orders");
        check(successes == 2 && head.revision == race_base.revision + 2, "concurrent append lost a commit");
        // The fixture has four one-file manifests. Check the bounded index
        // against their independent on-disk receipts, without a flat lookup.
        const auto left_receipt = *client.committed(left.operation);
        const auto right_receipt = *client.committed(right.operation);
        const auto parent = left_receipt.revision < right_receipt.revision ? left_receipt.metadata_uri : right_receipt.metadata_uri;
        std::set<std::string> expected_roots{head.metadata_uri, parent}, expected_data;
        std::map<std::string, FileFingerprint> expected_groups;
        for (const auto &op : {append.operation, a.operation, left.operation, right.operation}) {
            const auto dir = warehouse / "operations" / op;
            const auto manifest = dir / "manifest-0.txt";
            expected_roots.insert(manifest.string());
            expected_groups.emplace(manifest.string(), fingerprint_local_file(manifest));
            expected_data.insert((dir / "data-0.parquet").string());
        }
        check(hierarchical->roots == std::vector<std::string>(expected_roots.begin(), expected_roots.end()),
              "committed reference roots omitted or substituted metadata, parent or manifest");
        for (const auto &group : hierarchical->groups) {
            const auto expected = expected_groups.find(group.uri);
            check(expected != expected_groups.end() && group.bytes == static_cast<int64_t>(expected->second.bytes) &&
                group.sha256 == expected->second.sha256, "committed manifest descriptor differs");
            expected_groups.erase(expected);
        }
        check(expected_groups.empty(), "committed reference index omitted a manifest");
        const auto all = InternalTableFormat{}.plan(head, LocalFileIO{});
        check(all.table.statistics->rows == 5 && all.table.files.size() == 4, "concurrent append lost or duplicated data");
        check(std::set<std::string>(all.table.files.begin(), all.table.files.end()) == expected_data,
              "committed manifests omitted or substituted data files");
        for (const auto &op : {left.operation, right.operation}) {
            const auto receipt = *client.committed(op);
            InternalTransaction recovered(client, warehouse);
            check(recovered.commit(op).metadata_uri == receipt.metadata_uri && client.load("orders").revision == head.revision,
                  "rebased receipt replay appended twice");
            check(recovered.status(op) == WriteState::Committed, "rebased status lost identity");
            rejects([&] { recovered.abort(op); }, "rebased committed write aborted");
            rejects([&] { recovered.reclaim(op); }, "rebased committed data reclaimed");
        }
        check(fingerprint_local_file(left_manifest).sha256 == left_hash.sha256 &&
              fingerprint_local_file(right_manifest).sha256 == right_hash.sha256, "replay rewrote append manifests");
        fs::rename(saved_input, input2);
        auto stale_append = write("late-registration", s1, input2, 1);
        tx.prepare(stale_append);
        check(tx.commit(stale_append.operation).revision == head.revision + 1, "stale append registration not refreshed");
        // A pre-existing overwrite can win; the append applies only its own
        // files to that new head and never resurrects the overwritten contents.
        auto overwrite_base = client.load("orders");
        auto trailing_append = write("after-overwrite", overwrite_base, input2, 1);
        auto overwrite = write("overwrite-winner", overwrite_base, input2, 1, InternalWriteMode::Overwrite);
        tx.prepare(trailing_append); tx.seal(trailing_append.operation);
        tx.prepare(overwrite); tx.commit(overwrite.operation);
        const auto after_overwrite = tx.commit(trailing_append.operation);
        check(InternalTableFormat{}.plan(after_overwrite, LocalFileIO{}).table.statistics->rows == 2,
              "append resurrected overwritten data");
        // Simulate restart with a durable successor, first before its Catalog
        // transition and then after an unconsumed transition response.
        for (int recovery_case : {0, 1, 2}) {
            const bool transition_applied = recovery_case == 1;
            const std::string op = recovery_case == 2 ? "abort-pending-rebase" :
                                   transition_applied ? "lost-rebase-response" : "pending-rebase";
            auto base_round = client.load("orders");
            auto pending = write(op, base_round, input2, 1);
            tx.prepare(pending); tx.seal(op);
            const auto previous = *client.write_request(op);
            auto winner = write(op + "-winner", base_round, input2, 1);
            tx.prepare(winner); const auto new_base = tx.commit(winner.operation);
            auto original = decode_internal_snapshot(LocalFileIO{}.read_metadata(previous.metadata_uri));
            auto candidate = decode_internal_snapshot(LocalFileIO{}.read_metadata(new_base.metadata_uri));
            candidate.operation = op; candidate.parent_metadata = new_base.metadata_uri;
            candidate.revision = new_base.revision + 1;
            candidate.manifests.push_back(original.manifests.back());
            const auto dir = warehouse / "operations" / op;
            { std::ofstream out(dir / "retry-1.txt"); out << encode_internal_snapshot(candidate); }
            CatalogCommit next{op, new_base.table_id, new_base.name, new_base.revision,
                               (dir / "snapshot-retry-1.txt").string(), new_base.schema};
            if (transition_applied) {
                client.rebase_write(previous, next); // Discard reply, then reconstruct the transaction object.
                check(!client.reference_index(op), "rebase retained obsolete seal");
                check(client.rebase_write(previous, next) == WriteState::Prepared, "transition replay not idempotent");
                rejects([&] { client.commit(previous); }, "old candidate crossed rebase fence");
            }
            const auto before_status = *client.write_request(op);
            InternalTransaction recovered(client, warehouse);
            check(recovered.status(op) == WriteState::Prepared &&
                  client.write_request(op)->metadata_uri == before_status.metadata_uri, "status advanced pending round");
            if (recovery_case == 2) {
                recovered.abort(op);
                check(client.write_request(op)->metadata_uri == previous.metadata_uri &&
                      recovered.status(op) == WriteState::Aborted, "abort advanced pending candidate");
                check(recovered.reclaim(op) == 3 && recovered.reclaim(op) == 0, "pending abort reclamation changed");
                rejects([&] { recovered.commit(op); }, "pending candidate resurrected aborted write");
                rejects([&] { client.rebase_write(previous, next); }, "rebase crossed abort fence");
                continue;
            }
            const auto committed = recovered.commit(op);
            check(committed.metadata_uri == next.metadata_uri && committed.revision == new_base.revision + 1,
                  "pending or applied transition did not recover");
            check(recovered.commit(op).revision == committed.revision, "recovered candidate replay advanced head");
            rejects([&] { client.rebase_write(next, previous); }, "committed transition rolled back");
        }
        preseal_interleavings(client, warehouse, root);
        abandonment_cleanup(client, warehouse, root, server.endpoint());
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
        // Checksums, summaries and union uniqueness are validated before planning.
        auto metadata = decode_internal_snapshot(LocalFileIO{}.read_metadata(t2.metadata_uri));
        check(metadata.version == 2 && metadata.files.empty() && metadata.manifests.size() == 1,
              "snapshot still embeds the full data list");
        const auto manifest_path = metadata.manifests[0].path;
        const auto manifest_text = LocalFileIO{}.read_metadata(manifest_path);
        auto manifest = decode_internal_manifest(manifest_text);
        check(manifest.files.size() == 2 && manifest.table_id == t2.table_id, "manifest lost selected tasks");
        auto wrong_summary = metadata; ++wrong_summary.manifests[0].rows;
        rejects([&] { internal_snapshot_files(wrong_summary, LocalFileIO{}); }, "incorrect manifest summary accepted");
        auto wrong_checksum = metadata; wrong_checksum.manifests[0].fingerprint.sha256[0] = 'z';
        rejects([&] { internal_snapshot_files(wrong_checksum, LocalFileIO{}); }, "manifest checksum mismatch accepted");
        auto repeated = metadata; auto copy_ref = repeated.manifests.front();
        const auto copy_path = root / "duplicate-manifest.txt"; fs::copy_file(manifest_path, copy_path);
        copy_ref.path = copy_path.string(); repeated.manifests.push_back(copy_ref);
        rejects([&] { internal_snapshot_files(repeated, LocalFileIO{}); }, "same data in two manifests accepted");
        fs::rename(manifest_path, manifest_path + ".saved");
        rejects([&] { InternalTableFormat{}.plan(t2, LocalFileIO{}); }, "missing manifest became empty table");
        fs::rename(manifest_path + ".saved", manifest_path);
        // Legacy v1 metadata remains readable and is reused as an immutable bridge.
        InternalSnapshot legacy{ "legacy-table", "legacy", "legacy-create", "", 1, types,
                                 {{decimal.string(), 2, fingerprint_local_file(decimal)}}, 1, {} };
        const auto legacy_path = (warehouse / "operations" / "legacy.txt").string();
        { std::ofstream out(legacy_path); out << encode_internal_snapshot(legacy); }
        const CatalogCommit legacy_request{"legacy-create", legacy.table_id, legacy.name, 0, legacy_path, types};
        // Earlier explicit reclaim enabled indexed commits: register complete legacy references.
        client.begin_write(legacy_request); client.reserve_files(legacy_request.request_id, {legacy_path});
        const auto legacy_digest = fingerprint_local_file(legacy_path);
        client.record_published_file(legacy_request.request_id, {legacy_path, static_cast<int64_t>(legacy_digest.bytes), legacy_digest.sha256});
        client.seal_references(legacy_request.request_id, {legacy_path, decimal.string()});
        const auto legacy_base = client.commit(legacy_request);
        check(InternalTableFormat{}.plan(legacy_base, LocalFileIO{}).table.files.size() == 1, "legacy metadata unreadable");
        // Persist the exact old v1 write journal and seal its owned file first.
        auto old_write = write("legacy-prepared", legacy_base, decimal2, 2);
        const auto old_dir = warehouse / "operations" / old_write.operation; fs::create_directory(old_dir);
        auto old_candidate = legacy; old_candidate.operation = old_write.operation;
        old_candidate.parent_metadata = legacy_path; old_candidate.revision = 2;
        auto old_file = old_write.selected[0].file; old_file.path = (old_dir / "data-0.parquet").string();
        old_candidate.files.push_back(old_file);
        {
            std::ofstream out(old_dir / "operation.txt");
            out << "CSPARK_INTERNAL_WRITE 1 1 " << std::quoted(old_write.query) << '\n'
                << std::quoted(encode_internal_snapshot(old_candidate)) << "\n1\n3 0 2 "
                << std::quoted(decimal2.string()) << " 2 " << old_file.fingerprint.bytes << ' '
                << std::quoted(old_file.fingerprint.sha256) << '\n';
        }
        tx.seal(old_write.operation);
        auto migrate = write("legacy-append", legacy_base, decimal, 2);
        tx.prepare(migrate);
        std::istringstream journal(LocalFileIO{}.read_metadata((warehouse / "operations" / migrate.operation / "operation.txt").string()));
        std::string magic, query, candidate_text; int journal_version, mode;
        journal >> magic >> journal_version >> mode >> std::quoted(query) >> std::quoted(candidate_text);
        const auto migrated = decode_internal_snapshot(candidate_text);
        check(migrated.version == 2 && migrated.manifests.size() == 2 && migrated.manifests[0].legacy_snapshot &&
              migrated.manifests[0].path == legacy_path && fingerprint_local_file(legacy_path).sha256 == legacy_digest.sha256,
              "v1 bridge rewrote old metadata");
        const auto migrated_head = tx.commit(migrate.operation);
        check(InternalTableFormat{}.plan(migrated_head, LocalFileIO{}).table.statistics->rows == 4,
              "legacy manifest bridge lost data");
        const auto old_resumed = tx.commit(old_write.operation);
        check(old_resumed.revision == migrated_head.revision + 1 &&
              decode_internal_snapshot(LocalFileIO{}.read_metadata(old_resumed.metadata_uri)).version == 1 &&
              InternalTableFormat{}.plan(old_resumed, LocalFileIO{}).table.statistics->rows == 6,
              "v1 prepared journal could not rebase onto v2 head");
        tx.prepare(old_write); // Exact original journal remains replayable after upgrade.
        check(tx.commit(old_write.operation).revision == old_resumed.revision, "v1 journal replay advanced head");
        // Chunk boundaries can be checked at prepare without generating hundreds of Parquet files.
        auto sharded = write("manifest-shards", t2, decimal, 2); sharded.selected.clear();
        for (uint32_t i = 0; i < 513; ++i) {
            auto item = decimals.selected[0]; item.identity.query_id = sharded.query; item.identity.task_id = i;
            item.file.path = (root / ("unpublished-" + std::to_string(i) + ".parquet")).string();
            sharded.selected.push_back(item);
        }
        tx.prepare(sharded);
        std::istringstream shard_journal(LocalFileIO{}.read_metadata((warehouse / "operations" / sharded.operation / "operation.txt").string()));
        shard_journal >> magic >> journal_version >> mode >> std::quoted(query) >> std::quoted(candidate_text);
        const auto shards = decode_internal_snapshot(candidate_text);
        check(shards.files.empty() && shards.manifests.size() == 3 && shards.manifests[1].files == 512 &&
              shards.manifests[2].files == 1 && shards.manifests[0] == metadata.manifests[0],
              "manifest chunking or inherited reference reuse changed");
        tx.abort(sharded.operation);
        check(tx.reclaim(sharded.operation) == 0, "prepare-only manifest was treated as published");
        // Simulate a T04 v2 operation sealed with a flat index before upgrade.
        auto flat_v2 = write("flat-v2-upgrade", t2, decimal2, 2); tx.prepare(flat_v2);
        const auto flat_dir = warehouse / "operations" / flat_v2.operation;
        std::istringstream flat_journal(LocalFileIO{}.read_metadata((flat_dir / "operation.txt").string()));
        flat_journal >> magic >> journal_version >> mode >> std::quoted(query) >> std::quoted(candidate_text);
        const auto flat_candidate = decode_internal_snapshot(candidate_text);
        const auto flat_request = *client.write_request(flat_v2.operation);
        const auto own_manifest = flat_candidate.manifests.back();
        auto flat_file = flat_v2.selected[0].file; flat_file.path = (flat_dir / "data-0.parquet").string();
        client.reserve_files(flat_v2.operation, {flat_file.path, own_manifest.path, flat_request.metadata_uri});
        publish_local_file(decimal2, flat_file.path);
        { std::ofstream out(own_manifest.path); out << encode_internal_manifest({t2.table_id, {flat_file}}); }
        { std::ofstream out(flat_request.metadata_uri); out << candidate_text; }
        for (const auto &uri : {flat_file.path, own_manifest.path, flat_request.metadata_uri}) {
            const auto fp = fingerprint_local_file(uri);
            client.record_published_file(flat_v2.operation, {uri, static_cast<int64_t>(fp.bytes), fp.sha256});
        }
        std::set<std::string> flat_refs{flat_request.metadata_uri, t2.metadata_uri};
        for (const auto &m : flat_candidate.manifests) flat_refs.insert(m.path);
        for (const auto &f : internal_snapshot_files(flat_candidate, LocalFileIO{})) flat_refs.insert(f.path);
        client.seal_references(flat_v2.operation, {flat_refs.begin(), flat_refs.end()});
        const auto flat_committed = tx.commit(flat_v2.operation);
        check(client.snapshot_reference_index(t2.table_id, flat_committed.revision)->groups.empty() &&
              InternalTableFormat{}.plan(flat_committed, LocalFileIO{}).table.statistics->rows == 6,
              "old sealed v2 transaction changed index or lost data during recovery");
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
