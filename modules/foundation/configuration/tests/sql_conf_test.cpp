#include "gtest_runner.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <atomic>
#include <cmath>
#include <iostream>
#include <sstream>
#include <thread>
namespace {
using lemo::sql::internal::SQLConf;
namespace c = lemo::internal::config;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F &&action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("missing rejection: ") + text);
}
// Identity-only config fixture: no SQL or engine computation.
class ForeignEntry final : public c::ConfigEntry<int32_t> {
public:
    explicit ForeignEntry(std::string key) : c::ConfigEntry<int32_t>(std::move(key), {}, " ", {},
        [](const std::string &) { return int32_t(0); },
        [](const int32_t &) -> std::optional<std::string> { return "0"; }, "identity fixture", false, "4.0.1") {}
    int32_t read_from(const c::ConfigReader &) const override { throw std::runtime_error("unregistered entry was read"); }
    std::optional<std::string> default_value_string() const override { return "0"; }
};
TEST(SQLConf, RetiredSemanticSettingsAreNotRegistered) {
    SQLConf conf;
    for (const auto *key : {"spark.sql.legacy.ctePrecedencePolicy", "spark.sql.legacy.inlineCTEInCommands", "spark.sql.legacy.nullInEmptyListBehavior",
                            "spark.sql.legacy.setopsPrecedence.enabled",
                            "spark.sql.legacy.integerGroupingId", "spark.sql.legacy.groupingIdWithAppendedUserGroupBy",
                            "spark.sql.legacy.statisticalAggregate", "spark.sql.legacy.allowParameterlessCount",
                            "spark.sql.legacy.allowStarWithSingleTableIdentifierInCount",
                            "spark.sql.function.concatBinaryAsString", "spark.sql.legacy.keepCommandOutputSchema",
                            "spark.sql.legacy.sizeOfNull", "spark.sql.legacy.doLooseUpcast",
                            "spark.sql.legacy.negativeIndexInArrayInsert",
                            "spark.sql.legacy.followThreeValuedLogicInArrayExists",
                            "spark.sql.legacy.disableMapKeyNormalization",
                            "spark.sql.legacy.allowNullComparisonResultInArraySort",
                            "spark.sql.legacy.inSubqueryNullability",
                            "spark.sql.legacy.bucketedTableScan.outputOrdering",
                            "spark.sql.adaptive.shuffle.targetPostShuffleInputSize",
                            "spark.sql.adaptive.coalescePartitions.minPartitionNum",
                            "spark.sql.legacy.viewSchemaBindingMode", "spark.sql.legacy.viewSchemaCompensation",
                            "spark.sql.legacy.v1IdentifierNoCatalog", "spark.sql.legacy.useCurrentConfigsForView",
                            "spark.sql.assumeAnsiFalseIfNotPersisted.enabled",
                            "spark.sql.legacy.allowNonEmptyLocationInCTAS"}) {
        EXPECT_FALSE(SQLConf::get_config_entry(key));
        EXPECT_THROW(conf.get_conf_string(key), std::out_of_range);
    }
}
void missing_file_policy() {
    SQLConf conf;
    check(!conf.ignore_missing_files(), "fixed Spark missing-file default is strict");
    conf.set_conf_string("spark.sql.files.ignoreMissingFiles", "true");
    check(conf.ignore_missing_files(), "missing-file listing reads registered session override");
    conf.unset_conf("spark.sql.files.ignoreMissingFiles");
    check(!conf.ignore_missing_files(), "unsetting missing-file policy restores strict default");
}
void native_attachment_provenance() {
    check(!SQLConf::is_native_safe({}), "null SQLConf qualified");
    auto safe = SQLConf::create_native_safe();
    auto same = safe;
    check(SQLConf::is_native_safe(safe) && SQLConf::is_native_safe(same) && same.get() == safe.get(),
        "factory proof must retain the original object/control block");
    SQLConf::Ptr same_owner_alias(safe,safe.get());
    check(SQLConf::is_native_safe(same_owner_alias), "same canonical object/control block lost qualification through a benign alias");
    struct Derived final : SQLConf {};
    check(!SQLConf::is_native_safe(std::make_shared<Derived>()), "default derived object guessed native qualification");
    safe->set_conf_string("spark.sql.fixture.native.live", "first");
    same->set_conf_string("spark.sql.fixture.native.live", "second");
    check(safe->get_conf_string("spark.sql.fixture.native.live") == "second", "factory proof copied live settings");
    auto clone = safe->clone();
    check(SQLConf::is_native_safe(clone) && clone.get() != safe.get() &&
        clone->get_conf_string("spark.sql.fixture.native.live") == "second", "default clone lost its safe independent identity");
    clone->set_conf_string("spark.sql.fixture.native.live", "copy");
    check(safe->get_conf_string("spark.sql.fixture.native.live") == "second", "qualified clone shared source settings");
    check(SQLConf::is_native_safe(SQLConf::get_fallback_conf()), "default thread fallback lacks factory provenance");
    auto ordinary = std::make_shared<SQLConf>();
    ordinary->set_conf_string("spark.sql.fixture.native.live", "ordinary");
    check(!SQLConf::is_native_safe(ordinary) && ordinary->get_conf_string("spark.sql.fixture.native.live") == "ordinary",
        "public native constructor changed behavior or acquired factory proof");
    struct Wrapper { SQLConf::Ptr original; std::shared_ptr<int> graph_style_payload; };
    auto payload = std::make_shared<int>(1);
    std::weak_ptr<int> witness = payload;
    auto wrapper = std::make_shared<Wrapper>(Wrapper{safe,payload});
    SQLConf::Ptr aliased(wrapper,safe.get());
    check(aliased.get() == safe.get() && !SQLConf::is_native_safe(aliased), "alias payload hid extra ownership behind identical SQLConf pointer");
    SQLConf::Ptr custom(safe.get(),[keep=safe,payload](SQLConf *) { (void)keep; (void)payload; });
    check(!SQLConf::is_native_safe(custom), "custom deleter with matching get forged the factory control block");
    payload.reset();wrapper.reset();
    check(!witness.expired(), "counterexample no longer owns its hidden payload");
    aliased.reset();custom.reset();
    check(witness.expired(), "rejected wrapper payload was retained by native proof");
    std::vector<std::string> warnings;
    auto warned = std::make_shared<SQLConf>([&](const std::string &message) { warnings.push_back(message); });
    warned->set_conf_string("spark.sql.sources.schemaStringLengthThreshold", "8");
    check(!SQLConf::is_native_safe(warned) && warnings.size() == 1, "custom warning lost native behavior or acquired GC qualification");
    {
        std::ostringstream output;
        struct RestoreLog {
            std::streambuf *previous;
            ~RestoreLog() { std::clog.rdbuf(previous); }
        } restore{std::clog.rdbuf(output.rdbuf())};
        safe->set_conf_string("spark.sql.sources.schemaStringLengthThreshold", "9");
        check(output.str().find("deprecated") != std::string::npos, "qualified default warning no longer reaches original native log");
    }
    std::weak_ptr<SQLConf> expired;
    { auto temporary = SQLConf::create_native_safe(); expired = temporary; }
    check(expired.expired(), "factory provenance created a strong self cycle");
}
void native_warning_scope_contracts() {
    struct Observer final : SQLConf::WarningObserver {
        Observer(const SQLConf *target, std::vector<std::string> &events, std::string label)
            : target(target), events(events), label(std::move(label)) {}
        bool on_warning(const SQLConf &conf, const std::string &message) override {
            events.push_back(label + (target == &conf ? ":consume" : ":skip"));
            check(message.find("deprecated") != std::string::npos, "warning observer message changed");
            return target == &conf;
        }
        const SQLConf *target;
        std::vector<std::string> &events;
        std::string label;
    };
    auto first = SQLConf::create_native_safe(), second = SQLConf::create_native_safe();
    std::vector<std::string> events;
    Observer outer(first.get(),events,"outer"), inner(second.get(),events,"inner");
    const char *key = "spark.sql.sources.schemaStringLengthThreshold";
    {
        SQLConf::WarningScope a(outer);
        {
            SQLConf::WarningScope b(inner);
            first->set_conf_string(key,"8");
            second->set_conf_string(key,"9");
        }
        first->unset_conf(key);
        check(events == std::vector<std::string>({"inner:skip","outer:consume","inner:consume","outer:consume"}),
            "warning scopes failed nearest matching observer or restoration");
        int custom_calls = 0;
        SQLConf custom([&](const std::string &) { ++custom_calls; });
        custom.set_conf_string(key,"10");
        check(custom_calls == 1 && events.size() == 4, "native custom Warning lost priority to lexical observer");
        std::atomic<bool> isolated{false};
        std::thread thread([&] {
            std::vector<std::string> child_events;
            Observer child(first.get(),child_events,"child");
            SQLConf::WarningScope c(child);
            first->set_conf_string(key,"11");
            isolated = child_events == std::vector<std::string>({"child:consume"});
        });
        thread.join();
        check(isolated && events.size() == 4, "warning scope TLS leaked between threads");
    }
}
void adaptive_query_policy() {
    SQLConf conf;
    check(conf.adaptive_execution_enabled() && conf.coalesce_shuffle_partitions_enabled() &&
        conf.coalesce_partitions_parallelism_first() && conf.adaptive_apply_final_stage_shuffle_optimizations(), "fixed Spark AQE/coalesce defaults");
    check(!conf.adaptive_force_optimize_skewed_join() && !conf.adaptive_custom_cost_evaluator_class(),
        "fixed Spark default cost configuration");
    check(conf.skew_join_enabled() && conf.skew_join_skewed_partition_factor() == 5.0 &&
        conf.skew_join_skewed_partition_threshold() == 256LL*1024*1024, "fixed Spark skew-join defaults");
    conf.set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "0");
    conf.set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "-1");
    check(conf.skew_join_skewed_partition_factor() == 0 && conf.skew_join_skewed_partition_threshold() == -1,
        "skew threshold preserves source unrestricted Long bytes and nonnegative factor");
    rejects([&] { conf.set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "-1"); }, "cannot be negative");
    conf.set_conf_string("spark.sql.adaptive.forceOptimizeSkewedJoin", "true");
    conf.set_conf_string("spark.sql.adaptive.customCostEvaluatorClass", "example.CostEvaluator");
    check(conf.adaptive_force_optimize_skewed_join() &&
        conf.adaptive_custom_cost_evaluator_class() == std::optional<std::string>("example.CostEvaluator"),
        "custom cost selection reads the original typed SQLConf entries");
    check(conf.advisory_partition_size_in_bytes() == 64LL*1024*1024 &&
        conf.coalesce_partitions_min_partition_size() == 1024*1024, "fixed native byte policy defaults");
    conf.set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "2MB");
    check(conf.advisory_partition_size_in_bytes() == 2LL*1024*1024, "explicit advisory uses the current standalone entry");
    conf.set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "4MB");
    check(conf.coalesce_partitions_min_partition_size() == 4LL*1024*1024,
        "minimum above advisory remains a valid source policy");
    for (const auto &key : {"spark.sql.adaptive.enabled", "spark.sql.adaptive.coalescePartitions.enabled",
            "spark.sql.adaptive.coalescePartitions.parallelismFirst", "spark.sql.adaptive.applyFinalStageShuffleOptimizations"}) conf.set_conf_string(key, "false");
    check(!conf.adaptive_execution_enabled() && !conf.coalesce_shuffle_partitions_enabled() &&
        !conf.coalesce_partitions_parallelism_first() && !conf.adaptive_apply_final_stage_shuffle_optimizations(),
        "independent typed AQE switches");
    rejects([&] { conf.set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "0"); }, "must be positive");
    rejects([&] { conf.set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "-1"); }, "must be positive");
    auto copy = conf.clone();
    conf.set_conf_string("spark.sql.adaptive.enabled", "true");
    check(!copy->adaptive_execution_enabled(), "query configuration copy preserves frozen flags");
}
void cbo_query_policy() {
    SQLConf conf;
    check(conf.replace_except_with_filter(), "EXCEPT filter optimization defaults to true");
    conf.set_conf_string("spark.sql.optimizer.replaceExceptWithFilter", "false");
    check(!conf.replace_except_with_filter(), "EXCEPT filter typed configuration reads false");
    rejects([&] { conf.set_conf_string("spark.sql.optimizer.replaceExceptWithFilter", "invalid"); }, "boolean");
    conf.unset_conf("spark.sql.optimizer.replaceExceptWithFilter");
    check(!conf.cbo_enabled() && !conf.join_reorder_enabled() && !conf.join_reorder_dp_star_filter() &&
        conf.join_reorder_dp_threshold()==12 && conf.join_reorder_card_weight()==0.7 &&
        conf.star_schema_ft_ratio()==0.9,"fixed Spark six CBO defaults");
    conf.set_conf_string("spark.sql.cbo.enabled","true");
    conf.set_conf_string("spark.sql.cbo.joinReorder.enabled","true");
    conf.set_conf_string("spark.sql.cbo.joinReorder.dp.star.filter","true");
    conf.set_conf_string("spark.sql.cbo.joinReorder.dp.threshold","5");
    conf.set_conf_string("spark.sql.cbo.joinReorder.card.weight","0.25");
    conf.set_conf_string("spark.sql.cbo.starJoinFTRatio","0.6");
    check(conf.cbo_enabled() && conf.join_reorder_enabled() && conf.join_reorder_dp_star_filter() &&
        conf.join_reorder_dp_threshold()==5 && conf.join_reorder_card_weight()==0.25 &&
        conf.star_schema_ft_ratio()==0.6,"six CBO explicit overrides");
    for(const auto *key:{"spark.sql.cbo.enabled","spark.sql.cbo.joinReorder.enabled","spark.sql.cbo.joinReorder.dp.star.filter"})
        rejects([&]{conf.set_conf_string(key,"unknown");},"should be boolean");
    for(const auto *value:{"0","-1"})
        rejects([&]{conf.set_conf_string("spark.sql.cbo.joinReorder.dp.threshold",value);},"The maximum number must be a positive integer.");
    for(const auto *value:{"-0.1","1.1","NaN"})
        rejects([&]{conf.set_conf_string("spark.sql.cbo.joinReorder.card.weight",value);},"The weight value must be in [0, 1].");
    for(const auto *value:{"0","1"}) {
        conf.set_conf_string("spark.sql.cbo.joinReorder.card.weight",value);
        check(conf.join_reorder_card_weight()==std::stod(value),"CBO card weight includes both endpoints");
    }
    // The source fact-table-ratio declaration has no range predicate.
    for(const auto *value:{"-0.2","1.2"}) {
        conf.set_conf_string("spark.sql.cbo.starJoinFTRatio",value);
        check(conf.star_schema_ft_ratio()==std::stod(value),"fact table ratio has no invented range constraint");
    }
    conf.set_conf_string("spark.sql.cbo.starJoinFTRatio","NaN");
    check(std::isnan(conf.star_schema_ft_ratio()),"source unconstrained ratio accepts NaN");
    conf.set_conf_string("spark.sql.cbo.starJoinFTRatio","Infinity");
    check(std::isinf(conf.star_schema_ft_ratio()),"source unconstrained ratio accepts Infinity");
    conf.set_conf_string("spark.sql.cbo.starJoinFTRatio","1.2");
    auto copy=conf.clone();
    conf.set_conf_string("spark.sql.cbo.enabled","false");
    conf.set_conf_string("spark.sql.cbo.joinReorder.enabled","false");
    conf.set_conf_string("spark.sql.cbo.joinReorder.dp.star.filter","false");
    conf.set_conf_string("spark.sql.cbo.joinReorder.dp.threshold","9");
    conf.set_conf_string("spark.sql.cbo.joinReorder.card.weight","0.3");
    conf.set_conf_string("spark.sql.cbo.starJoinFTRatio","0.4");
    auto next_conf=conf.clone();
    check(copy->cbo_enabled() && copy->join_reorder_enabled() && copy->join_reorder_dp_star_filter() &&
        copy->join_reorder_dp_threshold()==5 && copy->join_reorder_card_weight()==1 &&
        copy->star_schema_ft_ratio()==1.2,"CBO query clone retains its independent snapshot");
    check(!next_conf->cbo_enabled() && !next_conf->join_reorder_enabled() && !next_conf->join_reorder_dp_star_filter() &&
        next_conf->join_reorder_dp_threshold()==9 && next_conf->join_reorder_card_weight()==0.3 &&
        next_conf->star_schema_ft_ratio()==0.4,"next CBO query clone captures later settings");
}
void registry_and_reads() {
    auto base = SQLConf::build_conf("spark.sql.fixture.base")->int_conf().create_with_default(7);
    auto fallback = SQLConf::build_conf("spark.sql.fixture.fallback")->fallback_conf(base);
    auto optional = SQLConf::build_conf("spark.sql.fixture.optional")->int_conf().create_optional();
    auto stat = SQLConf::build_static_conf("spark.sql.fixture.static")->int_conf().create_with_default(4);
    auto non_sql = c::ConfigBuilder::create("spark.fixture.non_sql")->int_conf().create_with_default(5);
    SQLConf conf;
    ForeignEntry same_key(base->key);
    check(!SQLConf::contains_config_entry(same_key), "same key is insufficient for SQL registry identity");
    rejects([&] { conf.get_conf(same_key); }, "not registered");
    rejects([&] { conf.set_conf(same_key, int32_t(2)); }, "not registered");
    check(SQLConf::contains_config_entry(*base) && SQLConf::get_config_entry(base->key) == base, "registered object identity retained");
    check(!SQLConf::contains_config_key(non_sql->key) && c::ConfigEntryNode::find_entry(non_sql->key) == non_sql, "SQL registry is not the global ConfigEntry registry");
    rejects([&] { conf.get_conf(*non_sql); }, "not registered");
    conf.set_conf_string(non_sql->key, "unvalidated user value");
    check(conf.get_conf_string(non_sql->key) == "unvalidated user value", "unknown SQL keys are stored, not validated through global entries");
    check(conf.get_conf(*base) == 7 && conf.get_conf(*fallback) == 7 && !conf.get_conf(*optional), "typed entry defaults and optional absence");
    check(conf.get_conf_string(base->key) == "7" && conf.get_conf_string(fallback->key) == "7", "erased readFrom/stringConverter retains defaults and fallback");
    check(!conf.get_conf_string(optional->key), "registered unset optional string getter returns native null, not missing-key error");
    rejects([&] { conf.get_conf_string("missing"); }, "SQL_CONF_NOT_FOUND");
    check(!conf.get_conf_string(base->key, std::nullopt) && conf.get_conf_string(base->key, "9") == "9", "caller string default does not use entry default");
    rejects([&] { conf.get_conf_string(base->key, "bad"); }, "should be int");
    check(conf.get_conf_string(base->key, c::ConfigEntryNode::UNDEFINED) == c::ConfigEntryNode::UNDEFINED, "UNDEFINED caller default is not parsed");
    conf.set_conf(*base, 12);
    check(conf.get_conf(*fallback) == 12 && conf.get_conf(*fallback, 99) == 99, "typed caller default does not traverse fallback");
    check(conf.get_conf_string(fallback->key, "99") == "12", "string caller default does traverse fallback");
    conf.set_conf(*base, 12);
    check(conf.get_conf(*fallback) == 12 && conf.get_conf(*fallback, int32_t(99)) == 99,
        "typed caller default does not consult entry fallback");
    check(conf.get_conf_string(fallback->key, "99") == "12", "string caller default recurses through fallback key");
    rejects([&] { conf.set_conf_string(base->key, "${spark.sql.fixture.other}"); }, "should be int");
}
void live_conversion_and_clone() {
    auto text = SQLConf::build_conf("spark.sql.fixture.text")->string_conf().create_with_default("fallback");
    auto number = SQLConf::build_conf("spark.sql.fixture.number")->int_conf().create_with_default(3);
    auto option = SQLConf::build_conf("spark.sql.fixture.option2")->int_conf().create_optional();
    SQLConf conf;
    conf.set_conf_string("spark.sql.fixture.source", "first");
    conf.set_conf_string(text->key, "${spark.sql.fixture.source}");
    check(conf.get_conf_string(text->key) == "${spark.sql.fixture.source}" && conf.get_conf(*text) == "first", "explicit string read is raw, typed read uses reader substitution");
    conf.set_conf_string("spark.sql.fixture.source", "second");
    check(conf.get_conf(*text) == "second", "reader observes live settings without replacement");
    auto checked = SQLConf::build_conf("spark.sql.fixture.checked")->int_conf()
        .check_value([](int32_t value) { return value > 0; }, "positive").create_with_default(1);
    check(conf.get_conf(*checked, int32_t(-2)) == -2, "typed caller default is returned without conversion validation");
    rejects([&] { conf.get_conf_string(checked->key, "-2"); }, "positive");
    conf.set_conf(*checked, int32_t(-2));
    check(conf.get_conf_string(checked->key) == "-2", "typed setter stringifies without revalidating converter");
    rejects([&] { conf.get_conf(*checked); }, "positive");
    conf.unset_conf(*checked);
    conf.set_conf(*number, 8);
    rejects([&] { conf.set_conf_string(number->key, "bad"); }, "should be int");
    check(conf.get_conf(*number) == 8, "failed converter does not mutate settings");
    rejects([&] { conf.set_conf(*option, std::optional<int32_t>{}); }, "null converted setting");
    conf.set_conf(*option, std::optional<int32_t>{9});
    check(conf.get_conf(*option) == 9, "optional typed conversion and reader");
    auto copy = conf.clone();
    copy->set_conf_string("spark.sql.fixture.source", "copy");
    check(conf.get_conf(*text) == "second" && copy->get_conf(*text) == "copy", "clone owns independent live settings");
    rejects([&] { conf.copy({{number->key, "bad"}, {number->key, "11"}}); }, "should be int");
    auto ordered = conf.copy({{number->key, "11"}, {number->key, "12"}});
    check(ordered->get_conf(*number) == 12, "copy overrides retain sequence and repeated keys");
    auto overwritten = conf.copy({{number->key, "11"}});
    check(overwritten->get_conf(*number) == 11 && conf.get_conf(*number) == 8, "copy applies string-domain overrides to independent clone");
    auto snapshot = conf.get_all_confs();
    conf.clear();
    check(!snapshot.empty() && conf.get_all_confs().empty() && conf.get_conf(*number) == 3, "explicit snapshot is owned and clear restores defaults");
}
void static_merge_and_lifecycle() {
    {
        auto stat = SQLConf::build_static_conf("spark.sql.fixture.merge.static")->int_conf().create_with_default(4);
        auto base = SQLConf::build_conf("spark.sql.fixture.merge.base")->int_conf().create_with_default(7);
    }
    auto stat = SQLConf::get_config_entry("spark.sql.fixture.merge.static");
    auto base = SQLConf::get_config_entry("spark.sql.fixture.merge.base");
    check(stat && base, "case-owned registered entries remain strongly held after local owners leave");
    std::vector<std::string> warnings;
    SQLConf conf([&](const std::string &message) { warnings.push_back(message); });
    const auto removed = "spark.sql.fromJsonForceNullableSchema";
    conf.set_conf_string(removed, "true");
    rejects([&] { conf.set_conf_string(removed, "false"); }, "Removed SQL config");
    check(conf.get_conf_string(removed) == "true", "removed config nondefault rejection preserves previous setting");
    const auto deprecated = "spark.sql.sources.schemaStringLengthThreshold";
    conf.set_conf_string(deprecated, "8");
    conf.unset_conf(deprecated);
    check(warnings.size() == 2 && warnings.front().find("deprecated in Spark v3.2") != std::string::npos,
        "source deprecated metadata warns on set and unset");
    conf.set_conf_string(stat->key, "5");
    SQLConf::merge_non_static_sql_configs(conf, {{stat->key, "6"}, {base->key, "10"}});
    check(conf.get_conf_string(stat->key) == "5" && conf.get_conf_string(base->key) == "10", "nonstatic merge filters static; raw setter itself does not reject static");
    check(!conf.is_modifiable(stat->key) && conf.is_modifiable(base->key) && !conf.is_modifiable("unknown"), "modifiable uses SQL registry and static classification");
    lemo::SparkConf spark(false); spark.set(stat->key, "7"); spark.set("user.merge", "yes");
    SQLConf::merge_spark_conf(conf, spark);
    check(conf.get_conf_string(stat->key) == "7" && conf.get_conf_string("user.merge") == "yes", "SparkConf merge imports all explicit entries including static");
    SQLConf::unregister(*base);
    check(!SQLConf::contains_config_entry(*base) && c::ConfigEntryNode::find_entry(base->key) == base, "test unregister removes SQL registration only");
    conf.unset_conf(*base);
    rejects([&] { conf.get_conf_string(base->key); }, "SQL_CONF_NOT_FOUND");
}
void deprecated_removed_and_concurrency() {
    std::vector<std::string> warnings;
    SQLConf conf([&](const std::string &message) { warnings.push_back(message); });
    conf.set_conf_string("spark.sql.sources.schemaStringLengthThreshold", "5");
    conf.unset_conf("spark.sql.sources.schemaStringLengthThreshold");
    check(warnings.size() == 2 && warnings[0].find("Spark v3.2") != std::string::npos, "set and unset retain deprecation warning");
    conf.set_conf_string("spark.sql.fromJsonForceNullableSchema", "true");
    rejects([&] { conf.set_conf_string("spark.sql.fromJsonForceNullableSchema", "false"); }, "Removed SQL config");
    check(conf.get_conf_string("spark.sql.fromJsonForceNullableSchema") == "true", "removed config rejection preserves prior value");
    std::atomic<bool> okay{true};
    std::vector<std::thread> threads;
    for (int i = 0; i < 6; ++i) threads.emplace_back([&, i] {
        try {
            auto entry = SQLConf::build_conf("spark.sql.concurrent." + std::to_string(i))->int_conf().create_with_default(i);
            for (int j = 0; j < 50; ++j) {
                conf.set_conf(*entry, j);
                if (conf.get_conf(*entry) != j || !SQLConf::contains_config_entry(*entry)) okay = false;
                (void)SQLConf::get_config_entries(); (void)conf.get_all_confs();
            }
        } catch (...) { okay = false; }
    });
    for (auto &thread : threads) thread.join();
    check(okay, "concurrent publication, live reading and owned snapshots");
    auto entry = SQLConf::build_static_conf("spark.sql.fixture.concurrent.static")->int_conf().create_with_default(4);
    SQLConf::unregister(*entry);
    check(!SQLConf::contains_config_entry(*entry) && SQLConf::is_static_config_key(entry->key) &&
        c::ConfigEntryNode::find_entry(entry->key) == entry, "test-only unregister affects SQL entries, not global entries or static classification");
}
}

TEST(SqlConf, MissingFilePolicy) {
    missing_file_policy();
}

TEST(SqlConf, NativeAttachmentProvenance) {
    native_attachment_provenance();
}

TEST(SqlConf, NativeWarningScopeContracts) {
    native_warning_scope_contracts();
}

TEST(SqlConf, AdaptiveQueryPolicy) {
    adaptive_query_policy();
}

TEST(SqlConf, CboQueryPolicy) {
    cbo_query_policy();
}

TEST(SqlConf, RegistryAndReads) {
    registry_and_reads();
}

TEST(SqlConf, LiveConversionAndClone) {
    live_conversion_and_clone();
}

TEST(SqlConf, StaticMergeAndLifecycle) {
    static_merge_and_lifecycle();
}

TEST(SqlConf, DeprecatedRemovedAndConcurrency) {
    deprecated_removed_and_concurrency();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
