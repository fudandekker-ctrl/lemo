#include "lemo/common/environment.hpp"
#include "lemo/common/query_trace.h"
#include <iostream>

int main() {
    lemo_query_trace_exchange(-1);
    for (const auto &entry : lemo_environment_names) {
        const auto canonical = std::string("LEMO_") + entry.name;
        const auto retired = std::string("LEMO_") + entry.old_name;
        unsetenv(canonical.c_str()); unsetenv(retired.c_str());
    }
    for (const auto &entry : lemo_environment_names) {
        const auto canonical = std::string("LEMO_") + entry.name;
        const auto retired = std::string("LEMO_") + entry.old_name;
        const char *value = *entry.style ? (std::string(entry.style) == "word" ? "true" : "1") : "123";
        setenv(canonical.c_str(), value, 1);
        const auto *read = lemo::get_environment(canonical.c_str());
        if (!read || std::string(read) != value) throw std::runtime_error("canonical setting unreadable: " + canonical);
        if (retired != canonical) {
            // Retired settings are rejected even when a canonical value is present.
            setenv(retired.c_str(), value, 1);
            bool rejected = false;
            try { (void)lemo::get_environment(canonical.c_str()); }
            catch (const std::invalid_argument &error) {
                rejected = std::string(error.what()).find("use " + canonical) != std::string::npos;
            }
            if (!rejected) throw std::runtime_error("retired setting accepted: " + retired);
            unsetenv(retired.c_str());
        }
        if (*entry.style) {
            setenv(canonical.c_str(), "invalid", 1);
            bool rejected = false;
            try { (void)lemo::get_environment(canonical.c_str()); }
            catch (const std::invalid_argument &) { rejected = true; }
            if (!rejected) throw std::runtime_error("invalid canonical boolean accepted");
        }
        unsetenv(canonical.c_str());
    }
    setenv("LEMO_METADATA_IO_TRACE_ENABLED", "false", 1);
    if (lemo::get_environment("LEMO_METADATA_IO_TRACE_ENABLED")) throw std::runtime_error("false enabled presence trace");
    unsetenv("LEMO_METADATA_IO_TRACE_ENABLED");
    setenv("LEMO_QUERY_TRACE_ENABLED", "true", 1);
    if (!lemo_query_trace_enabled()) throw std::runtime_error("C trace adapter omitted canonical setting");
    setenv("LEMO_QUERY_TRACE_ENABLED", "false", 1);
    if (lemo_query_trace_enabled()) throw std::runtime_error("C trace adapter ignored false");
    setenv("LEMO_QUERY_TRACE", "1", 1);
    if (lemo_query_trace_enabled()) throw std::runtime_error("C trace adapter accepted retired setting");
    unsetenv("LEMO_QUERY_TRACE"); unsetenv("LEMO_QUERY_TRACE_ENABLED");
    std::cout << "canonical environment settings and retired-name rejection passed\n";
}
