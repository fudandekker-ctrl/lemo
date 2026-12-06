// Apache Spark 4.0.1 CacheTableExec.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/datasources/v2/cache_table_exec.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/rdd/thread_interruption.hpp"
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
namespace {
CacheTableCommandHost::Ptr host_for(QueryExecutionSession::Ptr session) {
    if (!session) throw std::invalid_argument("cache table command requires its actual Session");
    auto host = session->cache_table_command_host();
    if (!host) throw UnsupportedQueryExecutionPath("actual cache table command Session/catalog/action host unavailable");
    return host;
}
CacheManager::Ptr manager_for(QueryExecutionSession::Ptr session) {
    auto manager = session->cache_manager();
    if (!manager) throw UnsupportedQueryExecutionPath("actual shared Session CacheManager unavailable");
    return manager;
}
CollectedPlanResult::Ptr empty_result(CacheTableCommandHost::Ptr host) {
    auto result = host->empty_result();
    if (!result || result->row_count() != 0 || !result->types().empty())
        throw std::logic_error("cache table command requires the real empty native command result");
    return result;
}
// The existing native option map defines its supported Locale.ROOT domain.
// Do not silently run process-locale toupper over non-ASCII storage names.
std::string upper_storage_name(std::string text) {
    for (auto &ch : text) {
        if (static_cast<unsigned char>(ch) > 127)
            throw c::UnsupportedMetadataOperation("Locale.ROOT non-ASCII storage level folding");
        if (ch >= 'a' && ch <= 'z') ch = char(ch - 'a' + 'A');
    }
    return text;
}
std::string quoted_identifier(const std::vector<std::string> &parts) {
    std::string result;
    for (const auto &part : parts) {
        if (!result.empty()) result += '.';
        result += '`';
        for (char ch : part) { result += ch; if (ch == '`') result += ch; }
        result += '`';
    }
    return result;
}
template<class Cleanup> void try_log_non_fatal(CacheTableCommandHost::Ptr host, Cleanup cleanup) {
    try { cleanup(); }
    catch (const lemo::Cancelled &) { throw; }
    catch (const util::EventLoopInterrupted &) { throw; }
    catch (const std::bad_alloc &) { throw; }
    catch (const std::exception &) { host->log_cleanup_failure(std::current_exception()); }
    // Non-standard throws (including source ControlThrowable) are fatal and
    // propagate. A non-fatal cleanup failure never replaces the action error.
}
void require_leaf(const SparkPlan::Children &children) {
    if (!children.empty()) throw std::invalid_argument("cache command is a physical leaf");
}
void require_no_expressions(const SparkPlan::Expressions &expressions) {
    if (!expressions.empty()) throw std::invalid_argument("cache command has no physical expressions");
}
size_t combine(size_t a, size_t b) { return a ^ (b + size_t(0x9e3779b9) + (a << 6) + (a >> 2)); }
size_t strings_hash(const std::vector<std::string> &values) {
    size_t result = 0; for (const auto &value : values) result = combine(result,std::hash<std::string>{}(value)); return result;
}
size_t options_hash(const BaseCacheTableExec::Options &options) {
    size_t result = 0;
    for (const auto &item : options) result = combine(combine(result,std::hash<std::string>{}(item.first)),std::hash<std::string>{}(item.second));
    return result;
}
}
CacheTableCommandHost::Ptr BaseCacheTableExec::command_host() const { return host_for(session()); }
CollectedPlanResult::Ptr BaseCacheTableExec::run() const {
    const auto host = command_host();
    const auto result = empty_result(host);
    cache_table(host);
    return result;
}
void BaseCacheTableExec::cache_table(CacheTableCommandHost::Ptr host) const {
    const c::CaseInsensitiveStringMap normalized_options(options());
    const auto requested = normalized_options.get("storagelevel");
    const auto level = requested ? storage::StorageLevel::from_string(upper_storage_name(*requested)) :
        host->default_cache_storage_level(session());
    if (!level) throw std::logic_error("cache command default storage level provider returned no actual configuration");
    Options invalid;
    for (const auto &option : options()) {
        if (!c::CaseInsensitiveStringMap(Options{{option.first,option.second}}).contains_key("storagelevel")) invalid.insert(option);
    }
    if (!invalid.empty()) host->warn_invalid_options(invalid);
    const auto plan = plan_to_cache();
    if (!plan) throw std::logic_error("cache command returned no logical plan to cache");
    const auto query = session()->execute_plan(plan,CommandExecutionMode::All);
    if (!query || query->session() != session())
        throw std::logic_error("Dataset.ofRows cache command lost its actual Session QueryExecution");
    if (!query->is_lazy_analysis()) query->assert_analyzed();
    const auto manager = manager_for(session());
    // CacheManager.scala Dataset overload consumes this same analyzed and
    // normalized pair. It must not normalize a precomputed key a second time.
    manager->cache_query_normalized(session(),query->analyzed(),query->normalized(),relation_name(),level);
    if (!is_lazy()) {
        try { (void)host->count(session(),query); }
        catch (const lemo::Cancelled &) { throw; }
        catch (const util::EventLoopInterrupted &) { throw; }
        catch (const std::bad_alloc &) { throw; }
        catch (const std::exception &) {
            const auto error = std::current_exception();
            try_log_non_fatal(host,[&] { manager->uncache_query(session(),plan_to_cache(),false); });
            std::rethrow_exception(error);
        }
    }
}
CacheTableExec::GCArgs CacheTableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        LogicalPtr relation, std::vector<std::string> identifier, bool lazy, Options options) {
    if (!relation) throw std::invalid_argument("CacheTableExec requires its actual logical relation");
    return {prepare_base(access,session),{access.member(relation),std::move(identifier),lazy,std::move(options)}};
}
std::string CacheTableExec::relation_name() const { return quoted_identifier(multipart_identifier()); }
SparkPlan::Ptr CacheTableExec::copy_with_children(Children children) const {
    require_leaf(children); auto access = c::CurrentAccess::get();
    return c::NodeFactory<CacheTableExec>::make(access,session(),relation(),multipart_identifier(),is_lazy(),options());
}
SparkPlan::Ptr CacheTableExec::copy_with_expressions(Expressions expressions) const { require_no_expressions(expressions); return copy_with_children({}); }
bool CacheTableExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CacheTableExec &>(plan);
    return session() == other.session() && relation()->fast_equals(*other.relation()) && multipart_identifier() == other.multipart_identifier() &&
        is_lazy() == other.is_lazy() && options() == other.options();
}
size_t CacheTableExec::parameter_hash() const { return combine(combine(relation()->hash_code(),strings_hash(multipart_identifier())),combine(size_t(is_lazy()),options_hash(options()))); }
CacheTableAsSelectExec::GCArgs CacheTableAsSelectExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        std::string name, LogicalPtr query, std::string text, bool lazy, Options options, std::vector<std::string> functions) {
    if (!query) throw std::invalid_argument("CacheTableAsSelectExec requires its actual analyzed query");
    return {prepare_base(access,session),{std::move(name),access.member(query),std::move(text),lazy,std::move(options),std::move(functions)}};
}
BaseCacheTableExec::LogicalPtr CacheTableAsSelectExec::plan_to_cache() const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<c::UnresolvedRelation>::make(access,std::vector<std::string>{temp_view_name()});
}
CollectedPlanResult::Ptr CacheTableAsSelectExec::run() const {
    const auto host = command_host();
    const auto result = empty_result(host);
    host->create_local_temp_view(session(),CacheTableTempView{c::TableIdentifier(temp_view_name()),query(),original_text(),referred_temp_functions()});
    try { cache_table(host); }
    catch (const lemo::Cancelled &) { throw; }
    catch (const util::EventLoopInterrupted &) { throw; }
    catch (const std::bad_alloc &) { throw; }
    catch (const std::exception &) {
        const auto error = std::current_exception();
        try_log_non_fatal(host,[&] {
            const auto identifier = c::Identifier::of({},temp_view_name());
            host->drop_local_temp_view(session(),*identifier);
        });
        std::rethrow_exception(error);
    }
    return result;
}
SparkPlan::Ptr CacheTableAsSelectExec::copy_with_children(Children children) const {
    require_leaf(children); auto access = c::CurrentAccess::get();
    return c::NodeFactory<CacheTableAsSelectExec>::make(access,session(),temp_view_name(),query(),original_text(),is_lazy(),options(),referred_temp_functions());
}
SparkPlan::Ptr CacheTableAsSelectExec::copy_with_expressions(Expressions expressions) const { require_no_expressions(expressions); return copy_with_children({}); }
bool CacheTableAsSelectExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CacheTableAsSelectExec &>(plan);
    return session() == other.session() && temp_view_name() == other.temp_view_name() && query()->fast_equals(*other.query()) &&
        original_text() == other.original_text() && is_lazy() == other.is_lazy() && options() == other.options() && referred_temp_functions() == other.referred_temp_functions();
}
size_t CacheTableAsSelectExec::parameter_hash() const {
    return combine(combine(std::hash<std::string>{}(temp_view_name()),query()->hash_code()),
        combine(combine(std::hash<std::string>{}(original_text()),size_t(is_lazy())),combine(options_hash(options()),strings_hash(referred_temp_functions()))));
}
UncacheTableExec::GCArgs UncacheTableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        c::LogicalPlan::Ptr relation, bool cascade) {
    if (!relation) throw std::invalid_argument("UncacheTableExec requires its actual logical relation");
    return {capture_origin(),prepare_children(access,{}),prepare_session(access,session),{access.member(relation),cascade}};
}
CollectedPlanResult::Ptr UncacheTableExec::run() const {
    const auto result = empty_result(host_for(session()));
    manager_for(session())->uncache_query(session(),relation(),cascade());
    return result;
}
SparkPlan::Ptr UncacheTableExec::copy_with_children(Children children) const {
    require_leaf(children); auto access = c::CurrentAccess::get();
    return c::NodeFactory<UncacheTableExec>::make(access,session(),relation(),cascade());
}
SparkPlan::Ptr UncacheTableExec::copy_with_expressions(Expressions expressions) const { require_no_expressions(expressions); return copy_with_children({}); }
bool UncacheTableExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const UncacheTableExec &>(plan);
    return session() == other.session() && relation()->fast_equals(*other.relation()) && cascade() == other.cascade();
}
size_t UncacheTableExec::parameter_hash() const { return combine(relation()->hash_code(),size_t(cascade())); }
}
