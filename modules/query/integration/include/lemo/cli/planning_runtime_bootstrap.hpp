#pragma once
#include "lemo/configuration/config_provider.hpp"

namespace lemo {
// Process bootstrap, before the first SQLConf companion access. The native host
// supplies the actual property source and scheduler-thread observation; no implicit empty/JVM property provider
// or default Session is invented. CLI main uses exact process-environment keys.
// Embedded planning consumers must call this explicitly before SQLConf use.
void install_native_planning_sql_conf_runtime(
    internal::config::SystemProvider, bool (&scheduler_thread)() noexcept);

} // namespace lemo
