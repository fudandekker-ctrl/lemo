#pragma once
#include "cspark/protocol/task.hpp"
#include <stdexcept>

namespace cspark::test {
// Frozen pre-retirement receipt: Task v4, LocalPlan v52, VALUES (7, 9).
// Keep historical bytes independent of current plan constructors/defaults.
inline TaskSpec historical_publication_task_fixture() {
    static const std::string wire = R"CSPARK_HISTORY(CSPARK_TASK 4
query "publish"
stage 0
task 0
attempt 0
operation local_plan
table_output 0
table_schema 2
column 1 "user_id" 0 0 0 1
column 2 "amount" 0 0 0 1
output_directory "/ignored"
local_plan "CSPARK_LOCAL_PLAN 52
inputs 0
nodes 1
node 0 33 0 0
schema 2
field 1 \"user_id\" 0 0 0 1
field 2 \"amount\" 0 0 0 1
predicate 0
expressions 2
expression 1 0 0 0 0 0 0 \"\" 7 0
expression 1 0 0 0 0 0 0 \"\" 9 0
aggregates 0
grouping 0
grouping 0
rankings 0
rows_frame 0
window_exclusion 0
offset_windows 0
window_values 0
sort 0
limit 0 0 0
outputs 1
output 0 0 1
"
input_ports 0
output_ports 1
port 0 0 1 0 0
inputs 0
)CSPARK_HISTORY";
    auto task = decode_task_spec(wire);
    if (encode_task_spec(task) != wire)
        throw std::invalid_argument("historical publication Task encoding changed");
    return task;
}
} // namespace cspark::test
