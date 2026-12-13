#include "gtest_runner.hpp"
#include "lemo/rdd/partition.hpp"
#include "lemo/rdd/dependency.hpp"
#include <iostream>
#include <limits>
#include <stdexcept>
#include <type_traits>
namespace {
using namespace lemo::rdd;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
class Slice final : public Partition {
public:
    explicit Slice(int32_t index) : index_(index) {}
    int32_t index() const override { return index_; }
private: const int32_t index_;
};
// Demonstrate that concrete source partition classes may override equality.
class ValueSlice final : public Partition {
public:
    ValueSlice(int32_t rdd, int32_t index) : rdd_(rdd), index_(index) {}
    int32_t index() const override { return index_; }
    bool equals(const Partition &other) const override {
        const auto *value = dynamic_cast<const ValueSlice *>(&other);
        return value && value->rdd_ == rdd_ && value->index_ == index_;
    }
private: const int32_t rdd_, index_;
};
void run() {
    static_assert(std::is_abstract_v<Partition> && std::is_abstract_v<Dependency<int>> && std::is_abstract_v<NarrowDependency<int>>);
    Slice a(0), b(0), c(1), negative(-1);
    check(a == a && a != b && a != c && a.hash_code() == b.hash_code(), "Partition default equality is identity with index hash");
    check(negative.hash_code() == -1, "Partition does not manufacture an index domain check");
    ValueSlice x(10, 0), y(10, 0), z(11, 0);
    check(x == y && x != z, "concrete partition equality may refine source default");
    // RDD remains a forward declaration. A null parent is accepted by the
    // source constructor; this fixture proves mappings, not RDD ownership or execution.
    OneToOneDependency<int> direct({});
    const Dependency<int> &base = direct;
    check(!base.rdd(), "typed parent access preserves supplied handle");
    for (int32_t id : {-1, 0, 1, std::numeric_limits<int32_t>::max()})
        check(direct.get_parents(id) == std::vector<int32_t>{id}, "one-to-one mapping does not rewrite partition ids");
    RangeDependency<int> range({}, 7, 3, 4);
    check(range.get_parents(2).empty() && range.get_parents(7).empty(), "range is half-open in child partition space");
    for (int32_t id = 3; id < 7; ++id) check(range.get_parents(id) == std::vector<int32_t>{id + 4}, "range maps offset into parent domain");
    check(RangeDependency<int>({}, 0, 0, 0).get_parents(0).empty(), "zero-length range contributes no parent");
    check(RangeDependency<int>({}, 0, 0, -1).get_parents(0).empty(), "source constructor does not add a length rejection");
    const auto maximum = std::numeric_limits<int32_t>::max(), minimum = std::numeric_limits<int32_t>::min();
    check(RangeDependency<int>({}, 0, maximum, 1).get_parents(maximum).empty(), "upper bound uses source Int wrap");
    check(RangeDependency<int>({}, maximum, 0, 2).get_parents(1) == std::vector<int32_t>{minimum}, "parent offset wraps without C++ signed overflow");
}
}

TEST(RddDependency, PartitionAndNarrowDependencySource) {
    run();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
