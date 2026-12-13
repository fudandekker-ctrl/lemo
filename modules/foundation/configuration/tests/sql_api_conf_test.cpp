#include "gtest_runner.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include "lemo/sql/internal/sql_api_conf_helper.hpp"
#include "lemo/sql/internal/read_only_sql_conf.hpp"
#include "lemo/catalyst/internal/legacy_behavior_policy.hpp"
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <type_traits>
namespace {
using namespace lemo::sql::internal;
namespace c = lemo::internal::config;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error(std::string("missing rejection: ") + text);
}
class Runtime final : public SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override {
        const auto previous = testing_probes_.fetch_add(1);
        // Spark SQLConf.scala captures createWithDefault(Utils.isTesting) once
        // while loading its companion. Ordinary SQLConf.get must not repeat it.
        if (previous != 0 || !bootstrapping_.load())
            throw std::logic_error("ordinary getter must not read testing");
        return false;
    }
    void finish_bootstrap() {
        bootstrapping_.store(false);
        check(testing_probes_.load() == 1, "SQLConf companion captures testing exactly once during bootstrap");
    }
    void check_no_later_testing() const {
        check(!bootstrapping_.load() && testing_probes_.load() == 1,
            "ordinary SQL/API getters do not observe testing after companion bootstrap");
    }
private:
    mutable std::atomic<int> testing_probes_{0};
    std::atomic<bool> bootstrapping_{true};
};
bool expected_ansi() { auto *value = std::getenv("SPARK_ANSI_SQL_MODE"); return !value || std::string(value) != "false"; }
void independent_default() {
    auto before = (*SqlApiConfHelper::get_conf_getter())();
    check(dynamic_cast<const DefaultSqlApiConf *>(before.get()) && !before->ansi_enabled() &&
        before->max_to_string_fields() == 50, "helper independent default is not SQLConf fallback");
    check(!before->case_sensitive_analysis() && !before->set_ops_precedence_enforced() &&
        !before->exponent_literal_as_decimal_enabled() && !before->enforce_reserved_keywords() &&
        !before->double_quoted_identifiers() && !before->allow_negative_scale_of_decimal_enabled() &&
        !before->char_varchar_as_string() && !before->preserve_char_varchar_type_info() &&
        !before->datetime_java8_api_enabled() && !before->legacy_allow_untyped_scala_udfs() &&
        before->dataframe_query_context_enabled() && before->stack_traces_in_dataframe_context() == 1 &&
        before->legacy_time_parser_policy() == LegacyBehaviorPolicy::CORRECTED, "fixed DefaultSqlApiConf values");
    rejects([&] { before->timestamp_type(); }, "native SQL API default TIMESTAMP_LTZ");
    rejects([&] { before->session_local_time_zone(); }, "native SQL API default time zone");
}
void iteration_getters() {
    // Spark 4.0.1 (29434ea766b0fc3c3bf6eaadb43a8f931133649e),
    // SQLConf.scala:243-248,339-344,5758,5762: independent internal int
    // entries, default 100, no checkValue, and direct getConf getters.
    const auto &fields = SQLConfModule::get();
    check(fields.analyzer_max_iterations->key == "spark.sql.analyzer.maxIterations" &&
        fields.optimizer_max_iterations->key == "spark.sql.optimizer.maxIterations" &&
        fields.analyzer_max_iterations != fields.optimizer_max_iterations,
        "iteration getters have independent source keys");
    check(SQLConf::get_config_entry(fields.analyzer_max_iterations->key) == fields.analyzer_max_iterations &&
        SQLConf::get_config_entry(fields.optimizer_max_iterations->key) == fields.optimizer_max_iterations,
        "iteration fields retain registered typed entry identities");
    check(!fields.analyzer_max_iterations->is_public && fields.analyzer_max_iterations->version == "3.0.0" &&
        !fields.optimizer_max_iterations->is_public && fields.optimizer_max_iterations->version == "2.0.0",
        "iteration entry metadata matches source declarations");
    static_assert(std::is_same_v<decltype(std::declval<const SQLConf &>().analyzer_max_iterations()), int32_t>);
    static_assert(std::is_same_v<decltype(std::declval<const SQLConf &>().optimizer_max_iterations()), int32_t>);
    auto conf = std::make_shared<SQLConf>();
    check(conf->analyzer_max_iterations() == 100 && conf->optimizer_max_iterations() == 100,
        "both iteration getters use source default 100");
    SQLConf::with_existing_conf(conf, [&] {
        conf->set_conf_string(fields.analyzer_max_iterations->key, "7");
        check(SQLConf::get()->analyzer_max_iterations() == 7 && SQLConf::get()->optimizer_max_iterations() == 100,
            "analyzer setting does not change optimizer getter");
        conf->set_conf_string(fields.optimizer_max_iterations->key, "13");
        check(SQLConf::get()->analyzer_max_iterations() == 7 && SQLConf::get()->optimizer_max_iterations() == 13,
            "optimizer setting does not change analyzer getter");
        conf->set_conf_string(fields.analyzer_max_iterations->key, "0");
        conf->set_conf_string(fields.optimizer_max_iterations->key, "-2");
        check(SQLConf::get()->analyzer_max_iterations() == 0 && SQLConf::get()->optimizer_max_iterations() == -2,
            "iteration getters dynamically accept zero and negative source values");
        conf->set_conf_string(fields.analyzer_max_iterations->key, "-3");
        conf->set_conf_string(fields.optimizer_max_iterations->key, "0");
        check(SQLConf::get()->analyzer_max_iterations() == -3 && SQLConf::get()->optimizer_max_iterations() == 0,
            "neither iteration entry imposes a positive-value check");
        rejects([&] { conf->set_conf_string(fields.analyzer_max_iterations->key, "invalid-int"); }, "should be int");
        rejects([&] { conf->set_conf_string(fields.optimizer_max_iterations->key, "1.5"); }, "should be int");
        check(SQLConf::get()->analyzer_max_iterations() == -3 && SQLConf::get()->optimizer_max_iterations() == 0,
            "invalid integer writes preserve both previous iteration settings");
        conf->unset_conf(*fields.analyzer_max_iterations);
        check(SQLConf::get()->analyzer_max_iterations() == 100 && SQLConf::get()->optimizer_max_iterations() == 0,
            "unsetting analyzer restores only its default");
        conf->unset_conf(*fields.optimizer_max_iterations);
        check(SQLConf::get()->analyzer_max_iterations() == 100 && SQLConf::get()->optimizer_max_iterations() == 100,
            "unsetting optimizer restores its default");
    });
}
void optimizer_exclusion_getter() {
    // Spark 4.0.1 (29434ea766b0fc3c3bf6eaadb43a8f931133649e),
    // SQLConf.scala:330-337,5760: public optional string, no transform,
    // and a direct getConf getter. CSV interpretation belongs to Optimizer.
    const auto &entry = SQLConfModule::get().optimizer_excluded_rules;
    check(entry->key == "spark.sql.optimizer.excludedRules" &&
        entry->version == "2.4.0" && entry->is_public,
        "optimizer exclusions retain source key, version and public metadata");
    check(SQLConf::get_config_entry(entry->key) == entry &&
        c::ConfigEntryNode::find_entry(entry->key) == entry,
        "optimizer exclusion getter uses the registered optional entry identity");
    static_assert(std::is_same_v<decltype(std::declval<const SQLConf &>().optimizer_excluded_rules()),
        std::optional<std::string>>);
    auto first = std::make_shared<SQLConf>(), second = std::make_shared<SQLConf>();
    check(!first->optimizer_excluded_rules() && !second->optimizer_excluded_rules(),
        "unset optimizer exclusions default to None for independent configurations");
    SQLConf::with_existing_conf(first, [&] {
        first->set_conf_string(entry->key, "");
        const auto empty = SQLConf::get()->optimizer_excluded_rules();
        check(empty.has_value() && empty->empty(),
            "configured empty optimizer exclusions are Some(empty), not None");
        const std::string raw = " RuleA,RuleB,, RuleA, ";
        first->set_conf_string(entry->key, raw);
        check(SQLConf::get()->optimizer_excluded_rules() == std::optional<std::string>(raw),
            "optimizer exclusion getter preserves whitespace, duplicates and empty CSV items");
        SQLConf::with_existing_conf(second, [&] {
            check(!SQLConf::get()->optimizer_excluded_rules(),
                "optimizer exclusions do not leak into an independent active configuration");
            second->set_conf_string(entry->key, "RuleC");
            check(SQLConf::get()->optimizer_excluded_rules() == std::optional<std::string>("RuleC"),
                "independent configuration observes its own optimizer exclusion update");
        });
        check(SQLConf::get()->optimizer_excluded_rules() == std::optional<std::string>(raw),
            "restoring active configuration restores its exclusion value");
        first->set_conf_string(entry->key, "RuleD");
        check(SQLConf::get()->optimizer_excluded_rules() == std::optional<std::string>("RuleD") &&
            second->optimizer_excluded_rules() == std::optional<std::string>("RuleC"),
            "optimizer exclusion getter observes updates without changing independent settings");
        first->unset_conf(*entry);
        check(!SQLConf::get()->optimizer_excluded_rules() &&
            second->optimizer_excluded_rules() == std::optional<std::string>("RuleC"),
            "unsetting optimizer exclusions restores None only for the affected configuration");
    });
    second->unset_conf(*entry);
    check(!second->optimizer_excluded_rules(), "independent optimizer exclusions also restore None after unset");
}
void values_and_bridge() {
    independent_default();
    auto runtime = std::make_shared<Runtime>();
    SQLConf::set_runtime(runtime);
    auto api = SqlApiConf::get();
    runtime->finish_bootstrap();
    auto sql = SQLConf::get();
    iteration_getters();
    optimizer_exclusion_getter();
    check(api.get() == static_cast<const SqlApiConf *>(sql.get()) && api->ansi_enabled() == expected_ansi() &&
        api->max_to_string_fields() == 25, "API object bootstrap dynamically enters SQLConf, retaining its own defaults");
    static_assert(std::is_same_v<lemo::catalyst::LegacyBehaviorPolicy, LegacyBehaviorPolicy>);
    const auto &fields = SQLConfModule::get();
    check(fields.case_sensitive_analysis == SQLConf::get_config_entry(SqlApiConfHelper::CASE_SENSITIVE_KEY), "module fields are actual SQL/global registered identities");
    check(c::ConfigEntryNode::find_entry(fields.timestamp_type->key) == fields.timestamp_type &&
        fields.timestamp_type->version == "3.4.0" && fields.timestamp_type->is_public &&
        !fields.case_sensitive_analysis->is_public && fields.case_sensitive_analysis->version == "1.4.0", "source metadata retained");
    auto first = std::make_shared<SQLConf>(), second = std::make_shared<SQLConf>();
    first->set_conf_string(SqlApiConf::ANSI_ENABLED_KEY, "false");
    first->set_conf_string(fields.enforce_reserved_keywords->key, "true");
    first->set_conf_string(fields.double_quoted_identifiers->key, "true");
    second->set_conf_string(SqlApiConf::ANSI_ENABLED_KEY, "true");
    second->set_conf_string(SqlApiConf::CASE_SENSITIVE_KEY, "true");
    SQLConf::with_existing_conf(first, [&] {
        check(SqlApiConf::get().get() == first.get() && !SqlApiConf::get()->enforce_reserved_keywords() &&
            !SqlApiConf::get()->double_quoted_identifiers(), "API uses existing identity and ANSI short circuit");
        first->set_conf_string(SqlApiConf::ANSI_ENABLED_KEY, "true");
        check(SqlApiConf::get()->enforce_reserved_keywords() && SqlApiConf::get()->double_quoted_identifiers(), "API getter observes updated values, not cached flags");
        SQLConf::with_existing_conf(second, [&] { check(SqlApiConf::get().get() == second.get() && SqlApiConf::get()->case_sensitive_analysis(), "nested API getter resolves current conf"); });
        check(SqlApiConf::get().get() == first.get(), "nested API restores outer identity");
    });
    first->set_conf_string(fields.enforce_reserved_keywords->key, "false");
    first->set_conf_string(fields.double_quoted_identifiers->key, "true");
    check(!first->enforce_reserved_keywords() && first->double_quoted_identifiers(), "combined getters retain separate child keys");
    first->set_conf_string(fields.enforce_reserved_keywords->key, "true");
    first->set_conf_string(fields.double_quoted_identifiers->key, "false");
    check(first->enforce_reserved_keywords() && !first->double_quoted_identifiers(), "inverse child-key combination");
    using BoolGetter = bool (SqlApiConf::*)() const;
    const std::vector<std::pair<std::shared_ptr<c::ConfigEntry<bool>>, BoolGetter>> flags{
        {fields.case_sensitive_analysis, &SqlApiConf::case_sensitive_analysis},
        {fields.set_ops_precedence_enforced, &SqlApiConf::set_ops_precedence_enforced},
        {fields.exponent_literal_as_decimal_enabled, &SqlApiConf::exponent_literal_as_decimal_enabled},
        {fields.allow_negative_scale_of_decimal_enabled, &SqlApiConf::allow_negative_scale_of_decimal_enabled},
        {fields.char_varchar_as_string, &SqlApiConf::char_varchar_as_string},
        {fields.preserve_char_varchar_type_info, &SqlApiConf::preserve_char_varchar_type_info},
        {fields.datetime_java8_api_enabled, &SqlApiConf::datetime_java8_api_enabled},
        {fields.dataframe_query_context_enabled, &SqlApiConf::dataframe_query_context_enabled},
        {fields.legacy_allow_untyped_scala_udfs, &SqlApiConf::legacy_allow_untyped_scala_udfs}};
    for (const auto &flag : flags) for (bool value : {false, true}) {
        first->set_conf_string(flag.first->key, value ? "true" : "false");
        check((first.get()->*flag.second)() == value, "each API flag consumes its own typed entry");
    }
    first->set_conf_string(fields.max_to_string_fields->key, "-3");
    check(first->max_to_string_fields() == -3, "source max fields has no positive restriction");
    rejects([&] { first->set_conf_string(fields.stack_traces_in_dataframe_context->key, "0"); }, "must be positive");
    check(first->stack_traces_in_dataframe_context() == 1, "invalid trace count does not replace default");
    first->set_conf_string(fields.stack_traces_in_dataframe_context->key, "2");
    check(first->stack_traces_in_dataframe_context() == 2, "source positive trace count");
    for (const auto &value : std::vector<std::pair<std::string, LegacyBehaviorPolicy>>{{"legacy", LegacyBehaviorPolicy::LEGACY}, {"corrected", LegacyBehaviorPolicy::CORRECTED}, {"exception", LegacyBehaviorPolicy::EXCEPTION}}) {
        first->set_conf_string(fields.legacy_time_parser_policy->key, value.first);
        check(first->legacy_time_parser_policy() == value.second && first->get_conf_string(fields.legacy_time_parser_policy->key) == value.first,
            "typed ROOT transform and raw setting read remain separate");
    }
    rejects([&] { first->set_conf_string(fields.legacy_time_parser_policy->key, "legacy "); }, "should be one of");
    first->set_conf_string(fields.timestamp_type->key, "timestamp_ntz");
    check(first->get_conf(*fields.timestamp_type) == "TIMESTAMP_NTZ", "source timestamp spelling transform");
    rejects([&] { first->timestamp_type(); }, "TIMESTAMP_NTZ");
    rejects([&] { first->set_conf_string(fields.timestamp_type->key, " timestamp_ntz "); }, "should be one of");
    rejects([&] { first->set_conf_string(fields.timestamp_type->key, "t\xc4\xb1mestamp_ntz"); }, "Unicode ROOT");
    rejects([&] { first->session_local_time_zone(); }, "native default time zone");
    rejects([&] { first->set_conf_string(fields.session_local_time_zone->key, "UTC"); }, "native time zone validation");
    auto properties = std::make_shared<lemo::LocalProperties>();
    properties->set_property(SqlApiConf::ANSI_ENABLED_KEY, "false");
    properties->set_property(fields.enforce_reserved_keywords->key, "invalid-bool");
    auto task = std::make_shared<lemo::TaskContextImpl>(1, 0, 0, 0, 0, 1, nullptr, properties, nullptr, nullptr, 1);
    lemo::TaskContext::set_task_context(task.get());
    check(dynamic_cast<const ReadOnlySQLConf *>(SqlApiConf::get().get()) && !SqlApiConf::get()->enforce_reserved_keywords(), "task API uses ReadOnlySQLConf and skips invalid child under ANSI=false");
    properties->set_property(SqlApiConf::ANSI_ENABLED_KEY, "true");
    rejects([] { SqlApiConf::get()->enforce_reserved_keywords(); }, "should be boolean");
    lemo::TaskContext::unset();
    auto independent = DefaultSqlApiConf::get();
    SqlApiConfHelper::set_conf_getter([independent] { return independent; });
    check(SqlApiConf::get() == independent, "API bootstrap does not overwrite later getter replacements");
    SqlApiConfHelper::set_conf_getter([] { return SQLConf::get(); });
    auto release = std::shared_ptr<int>(new int(0), [](int *value) {
        delete value; SqlApiConfHelper::set_conf_getter([] { return SQLConf::get(); });
    });
    SqlApiConfHelper::set_conf_getter([release, independent] { return independent; }); release.reset();
    SqlApiConfHelper::set_conf_getter([] { return SQLConf::get(); });
    check(SqlApiConf::get().get() == SQLConf::get().get(), "releasing old getter captures may reenter publication safely");
    runtime->check_no_later_testing();
}
void concurrent_first_use() {
    auto runtime = std::make_shared<Runtime>();
    SQLConf::set_runtime(runtime);
    std::atomic<int> passed{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) threads.emplace_back([&, i] {
        try {
            SqlApiConf::Ptr api;
            if (i % 2) { auto sql = SQLConf::get(); api = SqlApiConf::get(); check(api.get() == sql.get(), "SQL-first/API identity"); }
            else { api = SqlApiConf::get(); check(api.get() == SQLConf::get().get(), "API-first/SQL identity"); }
            check(api->ansi_enabled() == expected_ansi() && api->max_to_string_fields() == 25 &&
                SQLConfModule::get().case_sensitive_analysis == SQLConf::get_config_entry(SqlApiConf::CASE_SENSITIVE_KEY),
                "concurrent module bootstrap publishes one real entry set");
            ++passed;
        } catch (...) {}
    });
    for (auto &thread : threads) thread.join();
    runtime->finish_bootstrap();
    check(passed == 8, "mixed SQL/API first initialization has no deadlock or partial publication");
    check(SqlApiConf::get().get() == SQLConf::get().get(), "ordinary getter remains usable after concurrent bootstrap");
    runtime->check_no_later_testing();
}
void reentrant_bootstrap() {
    auto runtime = std::make_shared<Runtime>();
    SQLConf::set_runtime(runtime);
    auto observed = std::make_shared<int>(0);
    auto capture = std::shared_ptr<int>(new int(0), [observed](int *value) {
        delete value;
        try { if (SqlApiConf::get()->max_to_string_fields() == 25) ++*observed; }
        catch (...) { *observed = -1; }
    });
    auto fallback = DefaultSqlApiConf::get();
    SqlApiConfHelper::set_conf_getter([capture, fallback] { return fallback; });
    capture.reset();
    check(SqlApiConf::get()->max_to_string_fields() == 25 && *observed == 1,
        "replaced getter destruction reenters only after core bootstrap, with no API guard cycle");
    runtime->finish_bootstrap();
    check(SqlApiConf::get().get() == SQLConf::get().get(), "ordinary getter remains usable after reentrant bootstrap");
    runtime->check_no_later_testing();
}
void sticky_module_failure() {
    // Deliberately collide via the common registry before SQLConf has loaded.
    auto stolen = c::ConfigBuilder::create("spark.sql.debug.maxToStringFields")->int_conf().create_with_default(99);
    std::exception_ptr first;
    try { SQLConf value; } catch (...) { first = std::current_exception(); }
    check(bool(first), "module collision must fail");
    auto prefix = c::ConfigEntryNode::find_entry(SqlApiConf::CASE_SENSITIVE_KEY);
    check(prefix && c::ConfigEntryNode::find_entry(stolen->key) == stolen, "failed module retains already registered prefix and original conflicting object");
    for (int i = 0; i < 2; ++i) {
        std::exception_ptr repeated;
        try { SQLConf value; } catch (...) { repeated = std::current_exception(); }
        check(repeated == first && c::ConfigEntryNode::find_entry(SqlApiConf::CASE_SENSITIVE_KEY) == prefix,
            "failed module is sticky, not retried against partial registration");
    }
    std::exception_ptr api_error;
    try { SqlApiConf::get(); } catch (...) { api_error = std::current_exception(); }
    check(api_error == first, "failed linked core is not hidden behind independent API defaults");
}
}
TEST(SqlApiConf, ValuesAndBridge) {
    values_and_bridge();
}

TEST(SqlApiConf, ReentrantBootstrap) {
    reentrant_bootstrap();
}

TEST(SqlApiConf, ConcurrentFirstUse) {
    concurrent_first_use();
}

TEST(SqlApiConf, StickyModuleFailure) {
    sticky_module_failure();
}

TEST(SqlApiConf, SqlFirstBootstrap) {
    auto runtime = std::make_shared<Runtime>();
    SQLConf::set_runtime(runtime);
    auto sql = SQLConf::get();
    runtime->finish_bootstrap();
    check(SqlApiConf::get().get() == sql.get(), "SQL-first bootstrap installs API dynamic getter");
    runtime->check_no_later_testing();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 1 && testing::GTEST_FLAG(filter) != "*") {
        return RUN_ALL_TESTS();
    }
    const std::string mode = argc > 1 ? argv[1] : "values";
    if (mode == "reentrant") {
        testing::GTEST_FLAG(filter) = "SqlApiConf.ReentrantBootstrap";
    } else if (mode == "concurrent") {
        testing::GTEST_FLAG(filter) = "SqlApiConf.ConcurrentFirstUse";
    } else if (mode == "failure") {
        testing::GTEST_FLAG(filter) = "SqlApiConf.StickyModuleFailure";
    } else if (mode == "sql-first") {
        testing::GTEST_FLAG(filter) = "SqlApiConf.SqlFirstBootstrap";
    } else {
        testing::GTEST_FLAG(filter) = "SqlApiConf.ValuesAndBridge";
    }
    const int result = RUN_ALL_TESTS();
    if (result != 0) {
        lemo::TaskContext::unset();
    }
    return result;
}
