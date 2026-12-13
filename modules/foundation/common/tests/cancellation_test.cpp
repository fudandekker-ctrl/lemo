#include "gtest_runner.hpp"
#include "lemo/common/cancellation.hpp"
#include <iostream>
#include <string>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void callback_failure_isolation() {
    lemo::CancellationSource source;
    unsigned delivered = 0;
    auto failing = source.token().subscribe([] { throw std::runtime_error("callback failure"); });
    auto healthy = source.token().subscribe([&] { ++delivered; });
    source.cancel();
    source.cancel();
    require(source.cancelled() && delivered == 1, "callback failure prevented another cancellation delivery");
}
void copied_context_retains_source() {
    std::function<void()> check;
    std::shared_ptr<void> subscription;
    unsigned delivered = 0;
    {
        lemo::CancellationSource source;
        check = lemo::CancellationContext{}.with(source.token());
        subscription = source.token().subscribe([&] { ++delivered; });
        source.cancel();
    }
    bool cancelled = false;
    try { check(); } catch (const lemo::Cancelled &) { cancelled = true; }
    require(cancelled && delivered == 1, "copied context lost cancellation after source destruction");
}
void context_subscription_revokes_all_sources() {
    lemo::CancellationSource first, second;
    auto context = lemo::CancellationContext{}.with(first.token()).with(second.token());
    unsigned delivered = 0;
    auto subscription = context.subscribe([&] { ++delivered; });
    subscription.reset();
    first.cancel();
    second.cancel();
    require(delivered == 0, "context subscription left a source callback registered");
}
void synchronous_check_preserves_exception() {
    const auto original = std::make_exception_ptr(std::logic_error("check identity"));
    lemo::CancellationContext context([&] { std::rethrow_exception(original); });
    bool same = false;
    try { context(); } catch (...) { same = std::current_exception() == original; }
    require(same, "synchronous cancellation check replaced the original exception");
}
void expired_wait_restores_lock() {
    lemo::CancellationEvent event;
    std::mutex mutex;
    std::unique_lock<std::mutex> owner(mutex);
    event.wait_until(owner, std::chrono::steady_clock::now());
    require(owner.owns_lock(), "expired wait did not restore its owner lock");
}
}
int run_legacy_case(int argc, char **argv) {
    try {
        require(argc == 2, "expected a cancellation case");
        const std::string name = argv[1];
        if (name == "callback-failure") callback_failure_isolation();
        else if (name == "copied-context") copied_context_retains_source();
        else if (name == "revoke-all") context_subscription_revokes_all_sources();
        else if (name == "check-exception") synchronous_check_preserves_exception();
        else if (name == "expired-wait") expired_wait_restores_lock();
        else throw std::runtime_error("unknown cancellation case");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(FoundationLegacyCancellation, callback_failure) {
    char program[] = "test"; char selected[] = "callback-failure";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationLegacyCancellation, copied_context) {
    char program[] = "test"; char selected[] = "copied-context";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationLegacyCancellation, revoke_all) {
    char program[] = "test"; char selected[] = "revoke-all";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationLegacyCancellation, check_exception) {
    char program[] = "test"; char selected[] = "check-exception";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationLegacyCancellation, expired_wait) {
    char program[] = "test"; char selected[] = "expired-wait";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}
int main(int argc, char **argv) {
    if (argc == 2 && argv[1][0] != '-') {
        std::string selected = argv[1];
        for (auto &c : selected) if (c == '-') c = '_';
        testing::GTEST_FLAG(filter) = "FoundationLegacyCancellation." + selected;
        argc = 1;
    }
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
