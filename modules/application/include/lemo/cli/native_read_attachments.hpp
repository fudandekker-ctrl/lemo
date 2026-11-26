#pragma once
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
namespace lemo {
using NativeReadConnectionAttachment = NativePlanningConnection;
using NativeReadSQLConfAttachment = catalyst::NativeSQLConfLease;
} // namespace lemo
