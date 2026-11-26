// Fixed Spark 4.0.1 UserDefinedFunction/SQLFunction property JSON boundary.
#pragma once
#include <map>
#include <string>
#include <vector>
namespace lemo::catalyst {
using FunctionProperties = std::map<std::string, std::string>;
std::string function_properties_json(const FunctionProperties &);
FunctionProperties function_properties_from_json(const std::string &);
std::string function_names_json(const std::vector<std::string> &);
std::string function_multipart_names_json(const std::vector<std::vector<std::string>> &);
std::vector<std::string> function_names_from_json(const std::string &);
std::vector<std::vector<std::string>> function_multipart_names_from_json(const std::string &);
} // namespace lemo::catalyst
