#include "gtest_runner.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <atomic>
#include <map>
#include <stdexcept>
#include <thread>
namespace {
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F action, const std::string &part) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(part) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected configuration refusal: " + part);
}
std::map<std::string, std::string> as_map(const lemo::ReadOnlySparkConf::Entries &entries) {
    return {entries.begin(), entries.end()};
}
void settings() {
    rejects([] { lemo::SparkConf defaults; }, "system-property source is not connected");
    lemo::SparkConf conf(false);
    check(conf.get_all().empty() && !conf.contains("unset") && !conf.get_option("unset"), "false does not fabricate defaults");
    check(conf.get("unset", "fallback") == "fallback", "absent default remains caller supplied");
    rejects([&] { conf.get("unset"); }, "unset");
    check(&conf.set("key", "first").set("key", "second") == &conf && conf.get("key") == "second", "set overwrites and returns original conf");
    conf.set_if_missing("key", "ignored");
    check(conf.get("key") == "second", "putIfAbsent preserves original raw value");
    conf.set_all({{"spark.alpha.a", "  raw  "}, {"spark.alpha.b", "value"}, {"spark.alpha.", "empty suffix"}, {"alpha", "other"}});
    check(as_map(conf.get_all_with_prefix("spark.alpha.")) == std::map<std::string, std::string>{{"a", "  raw  "}, {"b", "value"}, {"", "empty suffix"}}, "prefix strips only matched key prefix; no trimming/substitution");
    check(as_map(conf.get_all_with_prefix("")) == as_map(conf.get_all()), "empty prefix returns raw settings");
    conf.set_master("native:test").set_app_name("application").set_executor_env("PATH", "original");
    const lemo::ReadOnlySparkConf &view = conf;
    check(view.get("spark.master") == "native:test" && view.get("spark.app.name") == "application" &&
        as_map(conf.get_executor_env()) == std::map<std::string, std::string>{{"PATH", "original"}}, "ReadOnly view and named setters share original settings");
    auto snapshot = conf.get_all();
    auto clone = conf.clone();
    conf.set("key", "changed");clone->set("clone.only", "yes");
    check(clone->get("key") == "second" && !conf.contains("clone.only") && as_map(snapshot).at("key") == "second", "clone and returned entries own independent settings");
    check(&conf.remove("key") == &conf && !conf.get_option("key"), "remove affects requested raw key");
    conf.remove("absent");
    check(!conf.get_with_substitution("absent"), "missing substitution input does not force reader");
    check(conf.get_with_substitution("spark.master") == "native:test", "plain value uses real lazy reader");
    rejects([&] { conf.load_from_system_properties(true); }, "not connected");
}
void alternatives() {
    lemo::SparkConf conf(false);
    const std::string modern = "spark.history.fs.update.interval";
    conf.set("spark.history.updateInterval", "third").set("spark.history.fs.updateInterval", "second");
    check(conf.get(modern) == "second", "source alternative order wins, not insertion order");
    conf.set("spark.history.fs.update.interval.seconds", "first");
    check(conf.get(modern) == "first" && conf.contains(modern), "first source alternative wins");
    check(conf.get_all().size() == 3, "alias reads do not insert synthetic new keys");
    conf.set_if_missing(modern, "new");
    check(conf.get(modern) == "new" && conf.get_all().size() == 4, "raw putIfAbsent inserts canonical even when alias-aware contains was true");
    conf.remove(modern);
    check(conf.get(modern) == "first", "removing new key reveals old key without deleting it");
    conf.set("spark.yarn.max.worker.failures", "oldest");
    check(conf.contains("spark.executor.maxNumFailures") && !conf.get_option("spark.executor.maxNumFailures"),
        "contains recurses aliases while getOption only consults direct raw aliases");
    check(conf.get("spark.yarn.max.executor.failures") == "oldest", "direct alias value remains readable");
    conf.set("spark.yarn.max.executor.failures", "middle");
    check(conf.get("spark.executor.maxNumFailures") == "middle", "newest key reads direct middle alias");
    for (const auto &[old, current] : std::vector<std::pair<std::string, std::string>>{
        {"spark.yarn.applicationMaster.waitTries", "spark.yarn.am.waitTime"},
        {"spark.kryoserializer.buffer.mb", "spark.kryoserializer.buffer"}}) {
        conf.set(old, "42");
        check(conf.contains(current), "contains does not evaluate legacy value translation");
        const std::string canonical = current; // C++17 cannot capture a structured binding.
        rejects([&] { conf.get(canonical, "must not fall back"); }, "deprecated value translation");
        conf.set(current, "explicit");
        check(conf.get(current) == "explicit", "explicit new key wins over unsupported legacy conversion");
    }
    auto clone = conf.clone();
    conf.remove("spark.history.fs.update.interval.seconds");
    check(clone->get(modern) == "first" && conf.get(modern) == "second", "clone keeps raw aliases and original precedence");
}
void concurrent_settings() {
    lemo::SparkConf conf(false);
    std::atomic<bool> failed{false};
    std::vector<std::thread> threads;
    for (int writer = 0; writer < 4; ++writer) threads.emplace_back([&, writer] {
        try {
            conf.set_if_missing("winner", std::to_string(writer));
            for (int item = 0; item < 100; ++item) {
                const auto key = "writer." + std::to_string(writer) + "." + std::to_string(item);
                conf.set(key, std::to_string(item));
                if (conf.get(key) != std::to_string(item)) failed = true;
                auto snapshot = conf.clone();
                if (!snapshot->contains("winner")) failed = true;
            }
        } catch (...) { failed = true; }
    });
    for (auto &thread : threads) thread.join();
    check(!failed && conf.get_all().size() == 401, "native synchronization preserves individual writes, clones and putIfAbsent");
    const auto winner = conf.get("winner");
    check(winner == "0" || winner == "1" || winner == "2" || winner == "3", "one real first writer wins");
}
}

TEST(SparkConf, Settings) {
    settings();
}

TEST(SparkConf, Alternatives) {
    alternatives();
}

TEST(SparkConf, ConcurrentSettings) {
    concurrent_settings();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
