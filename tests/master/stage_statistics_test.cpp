#include "cspark/master/planning.hpp"
#include "cspark/master/stage_statistics.hpp"
#include <functional>
#include <iostream>
#include <limits>
#include <stdexcept>
using namespace cspark;
void check(bool ok) { if (!ok) throw std::runtime_error("statistics assertion failed"); }
void rejects(const std::function<void()> &f) {
    bool rejected = false; try { f(); } catch (const std::exception &) { rejected = true; } check(rejected);
}
int main() {
    try {
        const auto plan = legacy::aggregate_plan({"a", "b"}, 2);
        const std::string digest(64, 'a');
        std::vector<ResultManifest> selected{
            {{"q",0,0,2}, TaskOperation::PartialSum, {{0,"a0",0,10},{1,"a1",3,20}}},
            {{"q",0,1,1}, TaskOperation::PartialSum, {{0,"b0",0,15},{1,"b1",4,25}}}};
        auto summarize = [&](const auto &outputs) { return summarize_stage(plan,"q",digest,0,outputs); };
        const auto result = summarize(selected);
        check(result.partitions.at(0).rows == 0 && result.partitions.at(0).stored_bytes == 25);
        check(result.partitions.at(1).rows == 7 && result.partitions.at(1).stored_bytes == 45);
        check(encode_stage_statistics(result) == encode_stage_statistics(summarize(selected)));
        auto bad = selected; bad.pop_back(); rejects([&] { summarize(bad); });
        bad = selected; bad[1].identity = bad[0].identity; rejects([&] { summarize(bad); });
        bad[1].identity.attempt_id++; rejects([&] { summarize(bad); });
        for (int which = 0; which < 3; ++which) {
            bad = selected;
            if (which == 0) bad[0].identity.query_id = "wrong";
            if (which == 1) bad[0].identity.stage_id = 1;
            if (which == 2) bad[0].identity.task_id = 999;
            rejects([&] { summarize(bad); });
        }
        bad = selected; bad[0].outputs.pop_back(); rejects([&] { summarize(bad); });
        bad = selected; bad[0].outputs[1].partition = 0; rejects([&] { summarize(bad); });
        bad = selected; bad[0].outputs[1].path = "a0"; rejects([&] { summarize(bad); });
        bad = selected; bad[0].outputs[0].rows = std::numeric_limits<uint64_t>::max();
        bad[1].outputs[0].rows = 1; rejects([&] { summarize(bad); });
        bad = selected; bad[0].outputs[0].bytes = std::numeric_limits<uint64_t>::max();
        rejects([&] { summarize(bad); });
        bad = selected; bad[0].operation = TaskOperation::PartitionRows; rejects([&] { summarize(bad); });
        rejects([&] { summarize_stage(plan,"q","invalid",0,selected); });
        auto scan = legacy::scan_plan({"a"}, 2);
        ResultManifest scan_output{{"q",0,0,0},scan.stages[0].operation,{{0,"scan0",0,32},{1,"scan1",0,32}}};
        check(summarize_stage(scan,"q",digest,0,{scan_output}).partitions.at(0).rows == 0);
        scan.stages[0].operation = TaskOperation::WriteTable; scan_output.operation = TaskOperation::WriteTable;
        rejects([&] { summarize_stage(scan,"q",digest,0,{scan_output}); });
        std::cout << "PASS selected statistics validation, explicit empty partitions, deterministic aggregation and overflow\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
