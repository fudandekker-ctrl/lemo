#include "gtest_runner.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <atomic>
#include <cstdlib>
#include <thread>
namespace {
namespace c = lemo::internal::config;
using Values = c::MapProvider::Values;
using Entry = c::ConfigEntry<std::string>;
void check(bool value, const char *text) { if (!value) throw std::runtime_error(text); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected config refusal: " + text);
}
auto identity = [](const std::string &s) { return s; };
auto stringify = [](const std::string &s) -> std::optional<std::string> { return s; };
std::shared_ptr<Entry> string_default(const std::string &key, const std::string &value,
    std::optional<std::string> prepended = {}, std::vector<std::string> alternatives = {}, std::string separator = " ") {
    return c::ConfigEntryNode::create<c::ConfigEntryWithDefaultString<std::string>>(key,
        std::move(prepended), std::move(separator), std::move(alternatives), value, identity, stringify, "fixture", true, "4.0.1");
}
void substitution() {
    auto values = std::make_shared<Values>(Values{{"a", "one"}, {"b", "${a}"}, {"literal", R"($1\dir)"},
        {"loop.a", "${loop.b}"}, {"loop.b", "${loop.a}"}, {"bad-prefix:key", "default namespace"}});
    c::ConfigReader reader(values);
    auto env = std::make_shared<Values>(Values{{"ENV1", "environment"}});
    reader.bind_env(std::make_shared<c::MapProvider>(env));
    reader.bind_system(std::make_shared<c::MapProvider>(std::make_shared<Values>(Values{{"user.name", "native-user"}})));
    check(!reader.substitute(std::nullopt), "native null representation remains absent");
    check(reader.substitute("${a} ${b} ${a}") == "one one one", "recursive path detection permits repeated sibling refs");
    check(reader.substitute("${env:ENV1}/${system:user.name}") == "environment/native-user", "bound namespaces use original providers");
    check(reader.substitute("${missing}/${unknown:a}/${a/${has space}") == "${missing}/${unknown:a}/${a/${has space}", "unknown and malformed refs retain literal text");
    check(reader.substitute("${literal}") == R"($1\dir)", "replacement dollars and backslashes are literal");
    check(reader.substitute("${bad-prefix:key}") == "default namespace", "non-word prefix is part of the default key under source regex");
    rejects([&] { reader.substitute("${loop.a}"); }, "Circular reference");
    (*values)["a"] = "updated";
    check(reader.get("b") == "updated", "MapProvider retains original map rather than a frozen clone");
    auto rebound = std::make_shared<Values>(Values{{"a", "rebound"}});
    reader.bind(std::nullopt, rebound);
    check(reader.get("a") == "updated" && reader.get("b") == "rebound", "bind default changes expansion namespace, not reader.get source");
    auto empty = std::make_shared<Values>();
    c::ConfigReader unbound_system(empty);
    rejects([&] { unbound_system.substitute("${system:user.name}"); }, "system-property");
    c::EnvProvider native_env;
    auto path = std::getenv("PATH");
    check(native_env.get("PATH") == (path ? std::optional<std::string>(path) : std::nullopt), "native env consumes actual process source without mutating it");
}
void defaults_and_fallback() {
    const std::string target_key = "spark.reader.target";
    auto target = string_default(target_key, "global-default");
    auto fallback = c::ConfigEntryNode::create<c::FallbackConfigEntry<std::string>>("spark.reader.child",
        std::optional<std::string>{}, std::string(" "), std::vector<std::string>{}, "fixture", true, "4.0.1", target);
    auto optional = c::ConfigEntryNode::create<c::OptionalConfigEntry<std::string>>("spark.reader.optional",
        std::optional<std::string>{}, std::string(" "), std::vector<std::string>{}, identity, stringify, "fixture", true, "4.0.1");
    auto raw = std::make_shared<Values>();
    c::ConfigReader reader(raw);
    auto env = std::make_shared<Values>(Values{{target_key, "env-source"}});
    reader.bind_env(std::make_shared<c::MapProvider>(env));
    check(!reader.get(target_key) && reader.substitute("${spark.reader.target}") == "global-default", "top get ignores registered defaults; expansion consults them");
    check(reader.substitute("${env:spark.reader.child}") == "env-source", "fallback recursively keeps the same bound provider");
    check(reader.substitute("${env:spark.reader.target}") == "env-source", "bound provider wins over registered default");
    check(reader.substitute("${unknown:spark.reader.child}") == "${unknown:spark.reader.child}", "unknown namespace does not consult entry registry");
    check(reader.substitute("${spark.reader.optional}") == "${spark.reader.optional}" && !optional->read_from(reader), "optional undefined marker is not an expansion default");
    check(fallback->read_from(reader) == "global-default", "typed fallback reads its entry when own value absent");
    auto expanded = string_default("spark.reader.expanded", "${spark.reader.target}");
    check(expanded->default_value() == "${spark.reader.target}" && expanded->read_from(reader) == "global-default", "default string getter is raw while read substitutes");
    auto direct = c::ConfigEntryNode::create<c::ConfigEntryWithDefault<std::string>>("spark.reader.direct",
        std::optional<std::string>{}, std::string(" "), std::vector<std::string>{}, std::string("${spark.reader.target}"), identity, stringify, "fixture", true, "4.0.1");
    check(direct->read_from(reader) == "${spark.reader.target}", "typed default is not implicitly treated as default string");
    auto circular = string_default("spark.reader.circular", "${spark.reader.circular}");
    rejects([&] { circular->read_from(reader); }, "Circular reference");
    auto counter = std::make_shared<int>(0);
    auto function = c::ConfigEntryNode::create<c::ConfigEntryWithDefaultFunction<int>>("spark.reader.function",
        std::optional<std::string>{}, std::string(" "), std::vector<std::string>{},
        [counter] { return ++*counter; }, [](const std::string &s) { return std::stoi(s); },
        [](const int &value) -> std::optional<std::string> { return std::to_string(value); }, "fixture", true, "4.0.1");
    check(*counter == 0 && function->read_from(reader) == 1 && function->read_from(reader) == 2, "function default is lazy and not cached");
    (*raw)[function->key] = "99";
    check(function->read_from(reader) == 99 && *counter == 2, "explicit value does not eagerly evaluate function default");
    raw->erase(function->key);
    check(reader.substitute("${spark.reader.function}") == "3" && function->default_value() == 4, "expansion and default getters evaluate function on demand");
    (*raw)[function->key] = "bad integer";
    rejects([&] { function->read_from(reader); }, "stoi");
    check(*counter == 4, "converter failure is not replaced with a default");
}
void read_order_and_registration() {
    auto values = std::make_shared<Values>(Values{{"prefix", "P"}, {"spark.reader.order", "V"}, {"old.1", "A"}, {"old.2", "B"}});
    auto calls = std::make_shared<std::vector<std::string>>();
    c::ConfigReader reader(std::make_shared<c::FunctionProvider>([values, calls](const std::string &key) -> std::optional<std::string> {
        calls->push_back(key);
        auto it = values->find(key);
        return it == values->end() ? std::nullopt : std::optional<std::string>(it->second);
    }));
    auto entry = string_default("spark.reader.order", "D", "prefix", {"old.1", "old.2"}, "+");
    check(entry->read_from(reader) == "P+V" && *calls == std::vector<std::string>{"prefix", entry->key}, "prepend is first; present primary skips alternatives");
    calls->clear();values->erase(entry->key);
    check(entry->read_from(reader) == "P+A" && *calls == std::vector<std::string>{"prefix", entry->key, "old.1"}, "alternatives are lazy in source order");
    auto original = c::ConfigEntryNode::find_entry(entry->key);
    rejects([&] { string_default(entry->key, "replacement"); }, "already registered");
    check(c::ConfigEntryNode::find_entry(entry->key) == original, "duplicate registration retains original object");
    std::weak_ptr<const c::ConfigEntryNode> weak = entry;entry.reset();original.reset();
    check(!weak.expired(), "global registry strongly owns registered entries");
    std::atomic<int> winners{0}, duplicates{0};std::atomic<bool> failed{false};
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) threads.emplace_back([&, i] {
        try { string_default("spark.reader.concurrent", std::to_string(i)); ++winners; }
        catch (const std::invalid_argument &e) { if (std::string(e.what()).find("already registered") != std::string::npos) ++duplicates; else failed = true; }
        catch (...) { failed = true; }
    });
    for (auto &thread : threads) thread.join();
    check(!failed && winners == 1 && duplicates == 3, "registry putIfAbsent publishes one fully constructed original");
}
class Conf final : public lemo::SparkConf {
public:
    Conf() : SparkConf(false) {}
protected:
    std::optional<std::string> get_env(const std::string &key) const override { return key == "TOKEN" ? std::optional<std::string>("native-env") : std::nullopt; }
};
void spark_conf_consumer() {
    Conf conf;
    conf.set("spark.input", "${env:TOKEN}").set("spark.output", "${spark.input}/done").set("foreign", "secret");
    check(conf.get_with_substitution("spark.output") == "native-env/done", "SparkConf reader binds real settings and its env role");
    conf.set("spark.input", "changed");
    check(conf.get_with_substitution("spark.output") == "changed/done", "lazy reader observes current original settings");
    conf.set("spark.output", "${foreign}");
    check(conf.get_with_substitution("spark.output") == "${foreign}", "SparkConfigProvider filters non-spark expansion keys");
    auto optional = c::ConfigEntryNode::create<c::OptionalConfigEntry<std::string>>("spark.reader.typed",
        std::optional<std::string>{}, std::string(" "), std::vector<std::string>{}, identity, stringify, "fixture", true, "4.0.1");
    const lemo::ReadOnlySparkConf &readonly = conf;
    check(!readonly.get(*optional), "ReadOnly generic native bridge uses same real reader");
    conf.set(*optional, "typed-value");conf.set_if_missing(*optional, "ignored");
    check(readonly.get(*optional) == "typed-value", "optional raw typed set and read share original settings");
    const c::ConfigEntry<std::optional<std::string>> &generic_optional = *optional;
    rejects([&] { conf.set(generic_optional, std::optional<std::string>{}); }, "null value");
    check(readonly.get(*optional) == "typed-value", "null conversion fails before mutating settings");
    std::atomic<bool> failed{false};std::vector<std::thread> threads;
    Conf concurrent;concurrent.set("spark.parallel", "value");
    for (int i = 0; i < 4; ++i) threads.emplace_back([&] {
        try { for (int n = 0; n < 20; ++n) if (concurrent.get_with_substitution("spark.parallel") != "value") failed = true; }
        catch (...) { failed = true; }
    });
    for (auto &thread : threads) thread.join();
    check(!failed, "concurrent first access safely publishes one lazy reader");
}
}

TEST(ConfigReader, Substitution) {
    substitution();
}

TEST(ConfigReader, DefaultsAndFallback) {
    defaults_and_fallback();
}

TEST(ConfigReader, ReadOrderAndRegistration) {
    read_order_and_registration();
}

TEST(ConfigReader, SparkConfConsumer) {
    spark_conf_consumer();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
