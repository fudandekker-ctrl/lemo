// Spark 4.0.1 v2Commands.scala:1422-1464, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/catalyst/plans/logical/cache_table.hpp"
namespace lemo::catalyst {
namespace {
size_t combine(size_t a,size_t b) { return a ^ (b + size_t(0x9e3779b9) + (a << 6) + (a >> 2)); }
size_t strings_hash(const std::vector<std::string> &values) {
    size_t hash=0;for (const auto &value:values) hash=combine(hash,std::hash<std::string>{}(value));return hash;
}
size_t options_hash(const std::map<std::string,std::string> &options) {
    size_t hash=0;
    for (const auto &item:options) hash=combine(combine(hash,std::hash<std::string>{}(item.first)),std::hash<std::string>{}(item.second));
    return hash;
}
std::string strings_json(const std::vector<std::string> &values) {
    std::string json="[";
    for (const auto &value:values) { if (json.size()>1) json+=',';json+=AnyTreeNode::quote_json(value); }
    return json+']';
}
std::string options_json(const std::map<std::string,std::string> &options) {
    std::string json="{";
    for (const auto &item:options) {
        if (json.size()>1) json+=',';
        json+=AnyTreeNode::quote_json(item.first)+':'+AnyTreeNode::quote_json(item.second);
    }
    return json+'}';
}
void no_expressions(const LogicalPlan::Expressions &expressions) {
    if (!expressions.empty()) throw std::invalid_argument("cache logical command has no ordinary expressions");
}
LogicalPlan::Ptr child_for_copy(const LogicalPlan::Children &children,bool analyzed,LogicalPlan::Ptr saved) {
    if (analyzed) {
        // Source withNewChildrenInternal is never invoked after analysis. The
        // C++ clone path does invoke zero-child copy: preserve the hidden plan,
        // just as the existing UncacheTable adaptation does.
        if (!children.empty()) throw std::invalid_argument("analyzed cache command hides ordinary children");
        return saved;
    }
    if (children.size()!=1 || !children.front()) throw std::invalid_argument("cache command requires one actual child to analyze");
    return children.front();
}
}
CacheTable::GCArgs CacheTable::prepare(PlanningOwnerAccess &access,Ptr table,std::vector<std::string> identifier,
        bool lazy,Options options,bool analyzed) {
    if (!table) throw std::invalid_argument("CacheTable requires its actual logical table");
    return {capture_origin(),{StoredTable{access.member(table)},std::move(identifier),lazy,std::move(options),analyzed}};
}
LogicalPlan::Ptr CacheTable::mark_as_analyzed(const AnalysisContext &) const {
    auto access=CurrentAccess::get();
    return NodeFactory<CacheTable>::make(access,table(),multipart_identifier(),is_lazy(),options(),true);
}
std::string CacheTable::arg_string(int32_t) const {
    return strings_json(multipart_identifier())+", "+(is_lazy()?"true":"false")+", "+options_json(options())+", "+(is_analyzed()?"true":"false");
}
LogicalPlan::JsonFields CacheTable::json_fields() const {
    return {{"table",table()->to_json()},{"multipartIdentifier",strings_json(multipart_identifier())},
        {"isLazy",is_lazy()?"true":"false"},{"options",options_json(options())},{"isAnalyzed",is_analyzed()?"true":"false"}};
}
LogicalPlan::Ptr CacheTable::copy_with_children(Children children) const {
    const auto next=child_for_copy(children,is_analyzed(),table());auto access=CurrentAccess::get();
    return NodeFactory<CacheTable>::make(access,next,multipart_identifier(),is_lazy(),options(),is_analyzed());
}
LogicalPlan::Ptr CacheTable::copy_with_expressions(Expressions expressions) const {
    no_expressions(expressions); const auto current=children();
    return copy_with_children(Children(current.begin(),current.end()));
}
bool CacheTable::same_parameters(const LogicalPlan &plan) const {
    const auto &other=static_cast<const CacheTable &>(plan);
    return multipart_identifier()==other.multipart_identifier() && is_lazy()==other.is_lazy() && options()==other.options() &&
        is_analyzed()==other.is_analyzed() && (!is_analyzed() || table()->fast_equals(*other.table()));
}
size_t CacheTable::parameter_hash() const {
    auto hash=combine(combine(strings_hash(multipart_identifier()),size_t(is_lazy())),combine(options_hash(options()),size_t(is_analyzed())));
    return is_analyzed()?combine(hash,table()->hash_code()):hash;
}
CacheTableAsSelect::GCArgs CacheTableAsSelect::prepare(PlanningOwnerAccess &access,std::string name,Ptr plan,
        std::string text,bool lazy,Options options,bool analyzed,std::vector<std::string> functions) {
    if (!plan) throw std::invalid_argument("CacheTableAsSelect requires its actual query plan");
    return {capture_origin(),{std::move(name),StoredPlan{access.member(plan)},std::move(text),lazy,std::move(options),analyzed,std::move(functions)}};
}
std::string CacheTableAsSelect::arg_string(int32_t) const {
    return quote_json(temp_view_name())+", "+quote_json(original_text())+", "+(is_lazy()?"true":"false")+", "+
        options_json(options())+", "+(is_analyzed()?"true":"false")+", "+strings_json(referred_temp_functions());
}
LogicalPlan::JsonFields CacheTableAsSelect::json_fields() const {
    return {{"tempViewName",quote_json(temp_view_name())},{"plan",plan()->to_json()},{"originalText",quote_json(original_text())},
        {"isLazy",is_lazy()?"true":"false"},{"options",options_json(options())},{"isAnalyzed",is_analyzed()?"true":"false"},
        {"referredTempFunctions",strings_json(referred_temp_functions())}};
}
LogicalPlan::Ptr CacheTableAsSelect::copy_with_children(Children children) const {
    const auto next=child_for_copy(children,is_analyzed(),plan());auto access=CurrentAccess::get();
    return NodeFactory<CacheTableAsSelect>::make(access,temp_view_name(),next,original_text(),is_lazy(),options(),is_analyzed(),referred_temp_functions());
}
LogicalPlan::Ptr CacheTableAsSelect::copy_with_expressions(Expressions expressions) const {
    no_expressions(expressions); const auto current=children();
    return copy_with_children(Children(current.begin(),current.end()));
}
bool CacheTableAsSelect::same_parameters(const LogicalPlan &logical) const {
    const auto &other=static_cast<const CacheTableAsSelect &>(logical);
    return temp_view_name()==other.temp_view_name() && original_text()==other.original_text() && is_lazy()==other.is_lazy() &&
        options()==other.options() && is_analyzed()==other.is_analyzed() && referred_temp_functions()==other.referred_temp_functions() &&
        (!is_analyzed() || plan()->fast_equals(*other.plan()));
}
size_t CacheTableAsSelect::parameter_hash() const {
    auto hash=combine(combine(std::hash<std::string>{}(temp_view_name()),std::hash<std::string>{}(original_text())),
        combine(combine(size_t(is_lazy()),options_hash(options())),combine(size_t(is_analyzed()),strings_hash(referred_temp_functions()))));
    return is_analyzed()?combine(hash,plan()->hash_code()):hash;
}
}
