#pragma once
#include "lemo/common/parameter_names.h"
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

namespace lemo::application_detail {
// Validate canonical names at the boundary; policy/defaults remain with the parser.
class ParameterSpellings {
public:
    explicit ParameterSpellings(std::string role) : role_(std::move(role)) {}
    std::string parse(const std::string &name) {
        if(role_=="master" && (name=="--master-shared-table" || name=="--master-object-table" ||
                name=="--shared-table" || name=="--object-table"))
            throw std::invalid_argument("direct table file registration is retired; initialize tables through metastore");
        for (const auto &entry : lemo::cli_parameter_names) {
            if (role_ != entry.role || (name != entry.name && name != entry.old_name)) continue;
            if (name != entry.name)
                throw std::invalid_argument("retired parameter " + name + "; use " + entry.name);
            const std::string canonical(entry.name);
            const bool repeated = canonical == "--master-frontend-role" || canonical == "--master-catalog-table" || canonical == "--master-internal-table" ||
                canonical == "--master-managed-namespace" || canonical == "--query-optimizer-rule" || canonical == "--query-aqe-rule";
            if (!repeated && !seen_.insert(canonical).second)
                throw std::invalid_argument("duplicate parameter: " + std::string(entry.name));
            return entry.name;
        }
        return name;
    }
private:
    std::string role_;
    std::set<std::string> seen_;
};

}
