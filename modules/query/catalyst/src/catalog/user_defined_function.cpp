// Apache Spark 4.0.1 UserDefinedFunction.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/catalog/user_defined_function.hpp"
#include "lemo/catalyst/catalog/sql_function.hpp"
#include "lemo/catalyst/catalog/catalog_function.hpp"
#include "lemo/catalyst/catalog/function_properties.hpp"
#include "lemo/catalyst/parser/parser_interface.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
bool CatalogFunction::is_user_defined_function() const { return UserDefinedFunction::is_user_defined_function(class_name); }
bool UserDefinedFunction::is_user_defined_function(const std::string &name) { return SQLFunction::is_sql_function(name); }
PlanSchema UserDefinedFunction::parse_routine_param(const std::string &text, ParserInterface &parser) {
    auto result = parser.parse_routine_param(text);
    parser.validate_routine_schema(result);
    return result;
}
PlanSchema UserDefinedFunction::parse_table_schema(const std::string &text, ParserInterface &parser) {
    auto result = parser.parse_table_schema(text);
    parser.validate_routine_schema(result);
    return result;
}
AnnotatedType UserDefinedFunction::parse_data_type(const std::string &text, ParserInterface &parser) {
    auto result = parser.parse_data_type(text);
    parser.validate_routine_type(result);
    return result;
}
std::vector<FunctionResource> UserDefinedFunction::properties_to_function_resources(
        const std::map<std::string,std::string> &properties, const FunctionIdentifier &name) {
    const auto blob = function_resource_utf16(function_properties_json(properties));
    constexpr size_t threshold = 4000 - 3;
    std::vector<FunctionResource> resources;
    for (size_t offset = 0, index = 0; offset < blob.size(); offset += threshold, ++index) {
        auto part = std::to_string(index);
        if (part.size() > 3) {
            std::string quoted = "`";
            for (char c : name.func_name) { quoted += c; if (c == '`') quoted += c; }
            throw AnalysisException("USER_DEFINED_FUNCTIONS.ROUTINE_PROPERTY_TOO_LARGE", "",
                {{"name", quoted + '`'}}, CurrentOrigin::get(), "routine properties exceed resource index range");
        }
        part.insert(0, 3 - part.size(), '0');
        resources.push_back({FunctionResourceType::FILE, function_resource_utf16(part) + blob.substr(offset, threshold)});
    }
    return resources;
}
std::shared_ptr<const UserDefinedFunction> UserDefinedFunction::from_catalog_function(
        const CatalogFunction &function, ParserInterface &parser) {
    if (!SQLFunction::is_sql_function(function.class_name))
        throw CatalystInternalError("Unsupported function type " + function.class_name, CurrentOrigin::get());
    return std::make_shared<const SQLFunction>(SQLFunction::from_catalog_function(function, parser));
}
std::map<std::string,std::string> UserDefinedFunction::properties_to_sql_configs(const std::map<std::string,std::string> &properties) {
    std::map<std::string,std::string> result;
    for (const auto &[key, value] : properties)
        if (key.compare(0, 10, "sqlConfig.") == 0) result[key.substr(10)] = value;
    return result;
}
} // namespace lemo::catalyst
