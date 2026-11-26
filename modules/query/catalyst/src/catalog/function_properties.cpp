// Spark 4.0.1 UDF string-map JSON adapter; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/catalog/function_properties.hpp"
#include "lemo/catalyst/trees/tree_node.hpp"
#include "yyjson.hpp"
#include <memory>
#include <stdexcept>
namespace lemo::catalyst {
std::string function_properties_json(const FunctionProperties &properties) {
    std::string result = "{";
    bool first = true;
    for (const auto &[key, value] : properties) {
        if (!first) result += ',';
        result += AnyTreeNode::quote_json(key) + ':' + AnyTreeNode::quote_json(value);
        first = false;
    }
    return result + '}';
}
FunctionProperties function_properties_from_json(const std::string &json) {
    using namespace duckdb_yyjson;
    std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> document(
        yyjson_read_opts(const_cast<char *>(json.data()), json.size(), 0, nullptr, nullptr), yyjson_doc_free);
    if (!document || !yyjson_is_obj(yyjson_doc_get_root(document.get())))
        throw std::invalid_argument("catalog function properties require a JSON object");
    FunctionProperties result;
    auto iterator = yyjson_obj_iter_with(yyjson_doc_get_root(document.get()));
    while (auto key = yyjson_obj_iter_next(&iterator)) {
        const auto value = yyjson_obj_iter_get_val(key);
        if (!yyjson_is_str(value)) throw std::invalid_argument("catalog function property value is not a string");
        result[std::string(yyjson_get_str(key), yyjson_get_len(key))] =
            std::string(yyjson_get_str(value), yyjson_get_len(value));
    }
    return result;
}
std::string function_names_json(const std::vector<std::string> &names) {
    std::string result = "[";
    for (size_t i = 0; i < names.size(); ++i) { if (i) result += ','; result += AnyTreeNode::quote_json(names[i]); }
    return result + ']';
}
std::string function_multipart_names_json(const std::vector<std::vector<std::string>> &names) {
    std::string result = "[";
    for (size_t i = 0; i < names.size(); ++i) { if (i) result += ','; result += function_names_json(names[i]); }
    return result + ']';
}
namespace {
using namespace duckdb_yyjson;
using NameDocument = std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)>;
NameDocument read_name_document(const std::string &json) {
    NameDocument result(yyjson_read_opts(const_cast<char *>(json.data()), json.size(), 0, nullptr, nullptr), yyjson_doc_free);
    if (!result) throw std::invalid_argument("invalid catalog name JSON");
    return result;
}
std::vector<std::string> read_name_array(yyjson_val *array) {
    if (!yyjson_is_arr(array)) throw std::invalid_argument("catalog names require a JSON array");
    std::vector<std::string> result;
    for (size_t i = 0; i < yyjson_arr_size(array); ++i) {
        const auto name = yyjson_arr_get(array, i);
        if (!yyjson_is_str(name)) throw std::invalid_argument("catalog name is not a JSON string");
        result.emplace_back(yyjson_get_str(name), yyjson_get_len(name));
    }
    return result;
}
}
std::vector<std::string> function_names_from_json(const std::string &json) {
    const auto document = read_name_document(json);
    return read_name_array(yyjson_doc_get_root(document.get()));
}
std::vector<std::vector<std::string>> function_multipart_names_from_json(const std::string &json) {
    const auto document = read_name_document(json);
    const auto array = yyjson_doc_get_root(document.get());
    if (!yyjson_is_arr(array)) throw std::invalid_argument("catalog multipart names require a JSON array");
    std::vector<std::vector<std::string>> result;
    for (size_t i = 0; i < yyjson_arr_size(array); ++i) result.push_back(read_name_array(yyjson_arr_get(array, i)));
    return result;
}
} // namespace lemo::catalyst
