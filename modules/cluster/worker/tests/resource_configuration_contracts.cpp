#include "../src/resource_configuration.hpp"
#include <fstream>
#include <stdexcept>

namespace lemo::test {
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class Action> void rejects(Action action) {
    try {action();}catch(const std::exception &) {return;}
    throw std::runtime_error("resource controller accepted invalid request");
}
struct Fixture {
    std::mutex state;
    std::condition_variable changed;
    std::atomic<bool> stopping{false};
    bool managed=true,drained=false;
    unsigned managed_checks=0,drain_checks=0,calls=0;
    bool fail_apply=false,fail_restore=false;
    std::unique_ptr<worker_detail::ResourceConfiguration> controller;
    explicit Fixture(const fs::path &root, std::size_t limit = 4096) {
        fs::create_directories(root);
        controller=std::make_unique<worker_detail::ResourceConfiguration>(root,state,changed,stopping,
            worker_detail::ResourceConfiguration::Hooks{
                [&] {++managed_checks;changed.notify_all();return managed;},
                [&] {++drain_checks;changed.notify_all();return drained;},
                [&](const WorkerResourceConfig &) {
                    // A blocking instance reconfiguration cannot own Worker state.
                    std::lock_guard<std::mutex> lock(state);++calls;
                    if((calls==1 && fail_apply) || (calls==2 && fail_restore))throw std::runtime_error("injected configure failure");
                },[](uint32_t) {}},[] {return WorkerResourceConfig{};}, limit);
        controller->initialize();
    }
    ~Fixture() {
        {std::lock_guard<std::mutex> lock(state);stopping=true;changed.notify_all();}
        controller->join();
    }
    template<class Predicate> void wait(Predicate predicate) {
        std::unique_lock<std::mutex> lock(state);
        check(changed.wait_for(lock,std::chrono::seconds(2),predicate),"resource controller transition deadline");
    }
};
}
void resource_configuration_contracts(const fs::path &root,const std::string &scenario) {
    using worker_detail::ResourceConfiguration;
    if(scenario=="drain") {
        Fixture fixture(root/"drain");
        auto target=fixture.controller->snapshot().effective;++target.threads;
        auto pending=fixture.controller->update(1,"resize",target);
        check(pending.state=="draining" && pending.revision==1,"thread resize did not retain effective revision");
        fixture.wait([&] {return fixture.managed_checks>0;});
        {
            std::lock_guard<std::mutex> lock(fixture.state);
            check(fixture.calls==0 && !fixture.controller->ready_locked(),"resize bypassed Master confirmation");
            fixture.controller->confirm_locked(1,"resize");
        }
        fixture.wait([&] {return fixture.drain_checks>0;});
        {
            std::lock_guard<std::mutex> lock(fixture.state);
            check(fixture.calls==0,"resize bypassed Attempt drain");
            fixture.drained=true;fixture.changed.notify_all();
        }
        fixture.wait([&] {return fixture.controller->status_locked().state=="applied";});
        check(fixture.controller->snapshot().revision==2 && fixture.calls==1,"resize applied more than once");
        check(fixture.controller->update(1,"resize",target).revision==2,"durable request replay changed revision");
        auto conflicting=target;++conflicting.slots;
        rejects([&] {fixture.controller->update(1,"resize",conflicting);});
        rejects([&] {fixture.controller->update(1,"stale",target);});
        {
            std::lock_guard<std::mutex> lock(fixture.state);
            fixture.controller->registration_cleared_locked();
            check(fixture.controller->status_locked().confirmed_revision==0,"registration clear retained resource confirmation");
        }
        return;
    }
    if(scenario=="standalone") {
        Fixture fixture(root/"standalone");fixture.managed=false;fixture.drained=true;
        auto target=fixture.controller->snapshot().effective;++target.threads;
        fixture.controller->update(1,"local",target);
        fixture.wait([&] {return fixture.controller->status_locked().state=="applied";});
        const auto status=fixture.controller->snapshot();
        check(status.revision==2 && status.confirmed_revision==2,"standalone update waited for or lost Master confirmation");
        return;
    }
    if(scenario=="rollback" || scenario=="unavailable") {
        const bool restore_fails=scenario=="unavailable";
        Fixture fixture(root/(restore_fails?"unavailable":"rollback"));
        fixture.fail_apply=true;fixture.fail_restore=restore_fails;
        auto target=fixture.controller->snapshot().effective;++target.slots;
        // Slot-only changes preserve the existing no-drain path, even with active Attempts.
        fixture.controller->update(1,"slots",target);
        fixture.wait([&] {return fixture.controller->status_locked().state==(restore_fails?"unavailable":"failed");});
        const auto status=fixture.controller->snapshot();
        check(status.revision==1 && status.effective.slots!=target.slots && fixture.calls==2,"failed apply lost prior configuration");
        std::lock_guard<std::mutex> lock(fixture.state);
        check(fixture.controller->ready_locked()==!restore_fails,"rollback changed admission availability");
        return;
    }
    if(scenario=="persistence") {
        const auto directory=root/"persistence";
        Fixture fixture(directory);
        auto target=fixture.controller->snapshot().effective;++target.slots;
        fs::remove(directory/"resources.state");fs::create_directory(directory/"resources.state");
        {std::ofstream out(directory/"resources.state"/"blocked");out<<"blocked";}
        rejects([&] {fixture.controller->update(1,"write-failure",target);});
        const auto status=fixture.controller->snapshot();
        check(status.state=="unavailable" && status.revision==1 && status.effective.slots!=target.slots && fixture.calls==0,
            "persistence failure applied or published a new configuration");
        return;
    }
    if(scenario=="shutdown") {
        Fixture fixture(root/"shutdown");
        auto target=fixture.controller->snapshot().effective;++target.threads;
        fixture.controller->update(1,"pending",target);
        fixture.wait([&] {return fixture.managed_checks>0;});
        // Destructor signals stop and joins a thread waiting for Master/drain.
        return;
    }
    if (scenario=="capacity") {
        const auto directory = root/"capacity";
        WorkerResourceConfig first;
        {
            Fixture fixture(directory, 2);
            fixture.managed = false;
            fixture.drained = true;
            first = fixture.controller->snapshot().effective;
            ++first.threads;
            fixture.controller->update(1, "first", first);
            fixture.controller->join();
            auto second = first;
            ++second.threads;
            fixture.controller->update(2, "second", second);
            fixture.controller->join();
            rejects([&] { fixture.controller->update(3, "excess", first); });
            check(fixture.calls == 2 && fixture.controller->snapshot().revision == 3,
                  "receipt overflow modified Worker resources");
            check(!fs::exists(directory/"resource-request-excess.state"), "overflow left a receipt");
            check(fixture.controller->update(1, "first", first).revision == 2, "lost replay at capacity");
            rejects([&] { fixture.controller->update(1, "first", second); });
        }
        Fixture reopened(directory, 2);
        rejects([&] { reopened.controller->update(3, "new", first); });
        check(reopened.controller->update(1, "first", first).revision == 2, "lost existing receipt");
        return;
    }
    if(scenario=="restart") {
        const auto directory=root/"restart";fs::create_directories(directory);
        WorkerResourceStatus status;status.request_id="recover";status.state="draining";
        status.target=status.effective;++status.target.threads;status.target_revision=status.revision+1;
        {std::ofstream out(directory/"resources.state");out<<encode_worker_resource_status(status);}
        Fixture fixture(directory);
        const auto recovered=fixture.controller->snapshot();
        check(recovered.state=="applied" && recovered.effective==status.target && recovered.revision==status.target_revision,
            "restart changed pending configuration recovery");
        return;
    }
    throw std::runtime_error("unknown resource configuration scenario");
}
} // namespace lemo::test
