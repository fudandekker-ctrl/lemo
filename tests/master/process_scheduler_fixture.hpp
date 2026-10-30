#pragma once

#include "cspark/master/scheduling.hpp"

#include <optional>
#include <vector>

namespace cspark::test {

// Test-only child-process harness for task failure injection; not a runtime scheduler.
class ProcessSchedulerFixture {
public:
    // max_attempts includes the first execution; no timeout or upstream recomputation.
    explicit ProcessSchedulerFixture(std::filesystem::path executable, uint32_t max_attempts = 3);
    std::vector<ResultManifest> run(const std::vector<TaskSpec> &specs);
    const std::vector<TaskReport> &reports() const { return reports_; }

private:
    std::filesystem::path executable_;
    uint32_t max_attempts_;
    std::vector<TaskReport> reports_;
};

} // namespace cspark::test
