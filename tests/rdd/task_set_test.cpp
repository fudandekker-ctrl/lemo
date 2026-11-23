// Oracle: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// scheduler/TaskSet.scala, FakeTask.scala constructor helpers and
// TaskSetManagerSuite.scala's taskSetFailed observer. No Task runner is installed.
#include "cspark/scheduler/task_set.hpp"
#include "cspark/scheduler/dag_scheduler_event.hpp"
#include <iostream>
#include <limits>
#include <stdexcept>
#include <type_traits>

namespace {
namespace s = cspark::scheduler;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
static_assert(!std::is_default_constructible_v<s::TaskSet>);
#define CONST_FIELD(field) static_assert(std::is_const_v<decltype(s::TaskSet::field)>);
CONST_FIELD(tasks)
CONST_FIELD(stage_id)
CONST_FIELD(stage_attempt_id)
CONST_FIELD(priority)
CONST_FIELD(properties)
CONST_FIELD(resource_profile_id)
CONST_FIELD(shuffle_id)
CONST_FIELD(id)
#undef CONST_FIELD
class DerivedTaskSet : public s::TaskSet {
public:
    using TaskSet::TaskSet;
    std::string to_string() const override { return "derived " + id; }
};
void descriptor() {
    auto tasks = std::make_shared<s::TaskSet::Tasks>();
    auto properties = std::make_shared<cspark::LocalProperties>();
    properties->set_property("job", "original");
    s::TaskSet set(tasks, 17, 4, 29, properties, 8, 0);
    check(set.tasks == tasks && set.properties == properties && set.stage_id == 17 &&
        set.stage_attempt_id == 4 && set.priority == 29 && set.resource_profile_id == 8 &&
        set.shuffle_id == std::optional<int32_t>(0) && set.id == "17.4" &&
        set.to_string() == "TaskSet 17.4", "source fields and id preserve independent inputs");
    properties->set_property("job", "updated");
    check(set.properties->get_property("job") == std::optional<std::string>("updated"),
        "TaskSet retains properties rather than cloning them");
    s::TaskSet no_shuffle(tasks, 17, 4, -1, {}, -2, std::nullopt);
    check(!no_shuffle.shuffle_id && !no_shuffle.properties && no_shuffle.tasks == tasks &&
        no_shuffle.priority == -1 && no_shuffle.resource_profile_id == -2 &&
        no_shuffle.id == set.id, "metadata constructor adds no validation or derived identity");
    s::TaskSet null_array({}, -1, -2, 0, {}, 0, -1);
    check(!null_array.tasks && null_array.id == "-1.-2" &&
        null_array.shuffle_id == std::optional<int32_t>(-1),
        "nullable source array and signed IDs remain representable");
    s::TaskSet extremes(tasks, std::numeric_limits<int32_t>::min(),
        std::numeric_limits<int32_t>::max(), 0, {}, 0, std::nullopt);
    check(extremes.id == "-2147483648.2147483647", "Int identity formatting covers signed limits");
    DerivedTaskSet derived(tasks, 3, 5, 0, {}, 0, std::nullopt);
    const s::TaskSet &base = derived;
    check(base.to_string() == "derived 3.5", "source ordinary TaskSet remains extensible");
}
void event_payload() {
    auto tasks = std::make_shared<s::TaskSet::Tasks>();
    std::weak_ptr<s::TaskSet::Tasks> tasks_weak = tasks;
    auto properties = std::make_shared<cspark::LocalProperties>();
    std::weak_ptr<cspark::LocalProperties> properties_weak = properties;
    auto set = std::make_shared<s::TaskSet>(tasks, 31, 2, 6, properties, 7, std::nullopt);
    std::weak_ptr<s::TaskSet> set_weak = set;
    {
        s::TaskSetFailed event(set, "failed", std::nullopt);
        check(event.task_set == set && event.task_set->id == "31.2" &&
            event.reason == "failed" && !event.exception, "real event retains nonnull TaskSet");
        set.reset();
        tasks.reset();
        properties.reset();
        check(!set_weak.expired() && !tasks_weak.expired() && !properties_weak.expired(),
            "event retains original descriptor, array and properties after producer release");
        event.task_set->properties->set_property("observable", "value");
        check(properties_weak.lock()->get_property("observable") ==
            std::optional<std::string>("value"), "event observes original mutable properties");
    }
    check(set_weak.expired() && tasks_weak.expired() && properties_weak.expired(),
        "metadata has no owning cycle after event release");
    // The array is empty: no fake production Task type, runnable task or scheduler
    // consumer is claimed. Nonempty real Task identity is covered by task_core.
}
}
int main() {
    try {
        descriptor();
        event_payload();
        std::cout << "TaskSet descriptor and nonnull event contracts passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
