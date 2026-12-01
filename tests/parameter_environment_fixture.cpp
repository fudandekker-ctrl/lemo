#include "lemo/common/environment.hpp"
#include "lemo/common/query_trace.h"
#include <iostream>
#include <algorithm>
#include <vector>

int main() {
    lemo_query_trace_exchange(-1);
    // Exercise every registered spelling independently, then cross-name conflicts.
    for (const auto &entry : lemo_environment_names) {
        std::vector<std::string> names;
        for (const auto *suffix : {entry.name, entry.old_name})
            for (const auto *prefix : {"LEMO_"}) {
                const auto name = std::string(prefix) + suffix;
                if (std::find(names.begin(), names.end(), name) == names.end()) names.push_back(name);
            }
        for (const auto &name : names) unsetenv(name.c_str());
        const std::string setting = std::string("LEMO_") + entry.name;
        for (const auto &name : names) {
            const auto *value = *entry.style ? (std::string(entry.style)=="word" ? "true" : "1") : "123";
            setenv(name.c_str(), value, 1);
            const auto *read = lemo::get_environment(setting.c_str());
            if (!read || std::string(read)!=value) throw std::runtime_error("alias not readable: " + name);
            unsetenv(name.c_str());
        }
        if (names.size() == 1) continue;
        setenv(names.front().c_str(), *entry.style ? "true" : "123", 1);
        setenv(names.back().c_str(), *entry.style ? (std::string(entry.style)=="word" ? "false" : "0") : "456", 1);
        bool rejected=false;
        try { (void)lemo::get_environment(setting.c_str()); } catch (const std::invalid_argument &) { rejected=true; }
        // Presence-style legacy "0" is enabled and agrees with canonical true.
        if (!rejected && std::string(entry.style)!="presence") throw std::runtime_error("conflict accepted: " + setting);
        for (const auto &name : names) unsetenv(name.c_str());
    }
    setenv("LEMO_METADATA_IO_TRACE_ENABLED","false",1);
    if (lemo::get_environment("LEMO_METADATA_IO_TRACE")) throw std::runtime_error("false enabled presence trace");
    setenv("LEMO_METADATA_IO_TRACE","0",1);
    bool rejected=false;
    try { (void)lemo::get_environment("LEMO_METADATA_IO_TRACE"); } catch (const std::invalid_argument &) { rejected=true; }
    if (!rejected) throw std::runtime_error("legacy presence conflict accepted");
    unsetenv("LEMO_METADATA_IO_TRACE_ENABLED");unsetenv("LEMO_METADATA_IO_TRACE");
    setenv("LEMO_QUERY_TRACE_ENABLED","true",1);
    if (!lemo_query_trace_enabled()) throw std::runtime_error("C trace adapter omitted canonical setting");
    setenv("LEMO_QUERY_TRACE_ENABLED","false",1);
    if (lemo_query_trace_enabled()) throw std::runtime_error("C trace adapter ignored false");
    setenv("LEMO_QUERY_TRACE","true",1); // Legacy: only the exact value 1 enabled tracing.
    if (lemo_query_trace_enabled()) throw std::runtime_error("legacy trace changed semantics");
    if (std::string(lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"))!="0")
        throw std::runtime_error("equivalent disabled trace settings conflict");
    std::cout << "environment aliases and boolean semantics passed\n";
}
