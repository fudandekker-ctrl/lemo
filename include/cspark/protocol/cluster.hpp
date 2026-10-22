#pragma once
#include <string>

namespace cspark {
inline std::string cluster_request(const std::string &body) { return "CSPARK_CLUSTER 1 " + body; }
} // namespace cspark
