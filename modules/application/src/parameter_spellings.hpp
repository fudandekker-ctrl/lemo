#pragma once
#include "lemo/common/parameter_names.h"
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

namespace lemo::application_detail {
// Normalize names at the boundary; policy/defaults remain in the existing parser.
class ParameterSpellings {
public:
    explicit ParameterSpellings(std::string role) : role_(std::move(role)) {}
    std::string parse(const std::string &name) {
        for (const auto &entry : lemo::cli_parameter_names) {
            if (role_ != entry.role || (name != entry.name && name != entry.old_name)) continue;
            const std::string old(entry.old_name);
            const bool repeated = old == "--frontend-role" || old == "--shared-table" ||
                old == "--object-table" || old == "--catalog-table" || old == "--internal-table" ||
                old == "--managed-namespace" || old == "--native-optimizer-rule" || old == "--aqe-rule";
            if (!repeated && !seen_.insert(old).second)
                throw std::invalid_argument("duplicate parameter (including deprecated alias): " + std::string(entry.name));
            return entry.name;
        }
        return name;
    }
private:
    std::string role_;
    std::set<std::string> seen_;
};

}
