#pragma once
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/planning_sql_conf.hpp"
namespace cspark {
using NativeReadConnectionAttachment = NativePlanningConnection;
using NativeReadSQLConfAttachment = catalyst::NativeSQLConfLease;
} // namespace cspark
