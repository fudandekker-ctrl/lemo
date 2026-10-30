#include "registered_cluster_fixture.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/adaptive.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "cspark/table/table.hpp"
#include <charconv>
#include <iostream>
#include <map>
// Component/reference harness for existing PG test assertions. This executable
// is built only for tests and is not a production query-submission interface.
int main(int argc, char **argv) {
    try {
        if (argc < 2) throw std::invalid_argument("missing native fixture mode");
        const bool explain = std::string(argv[1]) == "explain";
        if (!explain && std::string(argv[1]) != "sql") throw std::invalid_argument("unknown native fixture mode");
        const int start = explain ? 2 : 3;
        if (argc < start || (argc - start) % 2) throw std::invalid_argument("invalid fixture options");
        std::filesystem::path saved; std::string sql;
        std::map<std::string, std::vector<std::filesystem::path>> files;
        std::vector<cspark::Endpoint> workers;
        uint32_t partitions = 2;
        cspark::JoinStrategy strategy = cspark::JoinStrategy::Auto;
        cspark::ScanPlanningOptions scan;
        cspark::NativeOptimizerOptions optimizer;
        cspark::NetworkOptions execution;
        execution.native_adaptive_inspector = cspark::inspect_native_adaptive_join;
        const auto number = [](const std::string &value) {
            uint64_t n = 0; const auto p = std::from_chars(value.data(), value.data() + value.size(), n);
            if (p.ec != std::errc{} || p.ptr != value.data() + value.size()) throw std::invalid_argument("invalid fixture number");
            return n;
        };
        for (int i = start; i < argc; i += 2) {
            const std::string key(argv[i]), value(argv[i + 1]);
            if (key == "--native-query") saved = value;
            else if (key == "--sql") sql = value;
            else if (key == "--table") {
                const auto at = value.find('=');
                if (at == std::string::npos) throw std::invalid_argument("fixture table requires NAME=FILE");
                files[value.substr(0, at)].push_back(std::filesystem::absolute(value.substr(at + 1)));
            } else if (key == "--worker") workers.push_back(cspark::Endpoint::parse(value));
            else if (key == "--partitions") {
                const auto n = number(value); if (!n || n > 10000) throw std::invalid_argument("fixture partition limit");
                partitions = static_cast<uint32_t>(n);
            } else if (key == "--join-strategy") {
                if (value != "auto" && value != "shuffle" && value != "broadcast-right") throw std::invalid_argument("fixture join strategy");
                strategy = value == "shuffle" ? cspark::JoinStrategy::Shuffle : value == "broadcast-right" ? cspark::JoinStrategy::BroadcastRight : cspark::JoinStrategy::Auto;
            } else if (key == "--native-optimizer-rule" || key == "--aqe-rule") {
                const auto at = value.find('=');
                if (at == std::string::npos || (value.substr(at + 1) != "on" && value.substr(at + 1) != "off")) throw std::invalid_argument("fixture rule requires NAME=on|off");
                if (key == "--aqe-rule") cspark::set_adaptive_rule(execution.aqe_rules, value.substr(0, at), value.substr(at + 1) == "on");
                else cspark::set_native_optimizer_rule(optimizer, value.substr(0, at), value.substr(at + 1) == "on");
            } else if (key == "--aqe") {
                if (value != "on" && value != "off") throw std::invalid_argument("fixture AQE value");
                execution.aqe_enabled = value == "on";
            } else if (key == "--scan-max-bytes") scan.max_partition_bytes = number(value);
            else if (key == "--scan-open-cost-bytes") scan.open_cost_bytes = number(value);
            else if (key == "--scan-min-partitions") {
                const auto n = number(value); if (n > 10000) throw std::invalid_argument("fixture scan partition limit");
                scan.minimum_partitions = static_cast<uint32_t>(n);
            } else if (key == "--advertise-host") execution.advertise_host = value;
            else if (key == "--optimizer-rule" || key == "--projection-normalization") throw std::invalid_argument("legacy optimizer rules are not supported for native planning");
            else throw std::invalid_argument("unknown native fixture option: " + key);
        }
        if (saved.empty() == sql.empty()) throw std::invalid_argument("fixture requires exactly one query input");
        cspark::TableCatalog tables;
        for (const auto &[name, inputs] : files) tables.emplace(name, cspark::discover_parquet_table(inputs));
        const auto query = saved.empty() ? cspark::bind_sql(sql, tables) : cspark::read_native_query(saved);
        const auto plan = cspark::compile_native_entry(query, tables, partitions, cspark::native_entry_options(strategy, scan, optimizer));
        std::cout << cspark::encode_native_query(query) << '\n' << cspark::describe_plan(plan);
        if (!explain) {
            if (workers.empty()) throw std::invalid_argument("native component fixture requires test Workers");
            cspark::test::RegisteredCoordinator coordinator(argv[2], workers, execution);
            std::cout << coordinator.execute(plan) << '\n';
        }
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
