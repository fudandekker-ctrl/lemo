#pragma once
#include "cspark/sql/internal/sql_conf.hpp"
namespace cspark::test {
// Test-process host and actual SQLConf, not a planner configuration replica.
inline auto initialize_planner_conf() {
    namespace sql = cspark::sql::internal;
    class Host final : public sql::SQLConfRuntime {
    public:
        bool is_scheduler_event_loop_thread() const override { return false; }
        bool is_testing() const override { return true; }
    };
    sql::SQLConf::set_runtime(std::make_shared<Host>());
    auto conf = std::make_shared<sql::SQLConf>();
    sql::SQLConf::set_sql_conf_getter([conf] { return conf; });
    return conf;
}
}
