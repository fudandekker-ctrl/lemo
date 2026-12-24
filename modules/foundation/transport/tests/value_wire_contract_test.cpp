#include "gtest_runner.hpp"
#include "lemo/transport/value_wire.hpp"
#include "lemo/common/wire_size.hpp"
#include <climits>
namespace {
using namespace lemo;
StorageType list(StorageType child) { StorageType value{StorageTypeId::InternalList}; value.children = {std::move(child)}; return value; }
TEST(FoundationValueWire, ListAndNestedStructRoundTripPreserveUnnamedElementShape) {
    const auto integer_list = list({StorageTypeId::BigInt}); const auto nested = list(integer_list);
    const auto wire = protobuf::to_wire(integer_list);
    ASSERT_EQ(wire.children_size(), 1);
    EXPECT_EQ(wire.child_names_size(), 0);
    EXPECT_EQ(protobuf::storage_from_wire(wire), integer_list);
    EXPECT_EQ(protobuf::storage_from_wire(protobuf::to_wire(nested)), nested);
    StorageType structure{StorageTypeId::InternalStruct}; structure.child_names = {"values", "price"}; structure.children = {nested, {StorageTypeId::Decimal, 38, 9}};
    EXPECT_EQ(protobuf::storage_from_wire(protobuf::to_wire(structure)), structure);
    StorageField field{7, "payload", structure, true};
    EXPECT_EQ(protobuf::storage_from_wire(protobuf::to_wire(field)), field);
}
TEST(FoundationValueWire, ListHasStableEnumAndFixedBinaryRepresentation) {
    static_assert(static_cast<int>(StorageTypeId::InternalList) == 20);
    static_assert(wire::TYPEKIND_INTERNAL_LIST == 20);
    const auto original = list({StorageTypeId::Integer});
    const std::string bytes("\x08\x14\x2a\x02\x08\x05", 6);
    EXPECT_EQ(protobuf::to_wire(original).SerializeAsString(), bytes);
    wire::DataType decoded;
    ASSERT_TRUE(decoded.ParseFromString(bytes));
    EXPECT_THROW(protobuf::from_wire(decoded), std::invalid_argument);
    EXPECT_EQ(protobuf::storage_from_wire(decoded), original);
    EXPECT_EQ(decoded.SerializeAsString(), bytes);
    wire::DataType future;
    ASSERT_TRUE(future.ParseFromString(std::string("\x08\xe7\x07", 3)));
    EXPECT_THROW(protobuf::storage_from_wire(future), std::invalid_argument);
    EXPECT_EQ(future.SerializeAsString(), std::string("\x08\xe7\x07", 3));
}
struct BadList { const char *name; unsigned children, names; };
class FoundationListShape : public testing::TestWithParam<BadList> {};
TEST_P(FoundationListShape, RefusesMissingExtraOrNamedElement) {
    wire::DataType value; value.set_kind(wire::TYPEKIND_INTERNAL_LIST);
    ASSERT_TRUE(wire::TypeKindValue_IsValid(value.kind()));
    for (unsigned i = 0; i < GetParam().children; ++i) *value.add_children() = protobuf::to_wire(StorageType{StorageTypeId::BigInt});
    for (unsigned i = 0; i < GetParam().names; ++i) value.add_child_names("element");
    EXPECT_THROW(protobuf::storage_from_wire(value), std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(Invalid, FoundationListShape, testing::Values(BadList{"MissingChild", 0, 0}, BadList{"ExtraChild", 2, 0}, BadList{"NamedChild", 1, 1}, BadList{"ExtraNames", 1, 2}), [](const auto &v) { return v.param.name; });
TEST(FoundationValueWire, StructShapeScalarChildrenDepthAndUnknownKindStayRejected) {
    StorageType structure{StorageTypeId::InternalStruct}; structure.child_names = {"x"}; structure.children = {{StorageTypeId::Integer}};
    auto wire = protobuf::to_wire(structure); wire.clear_child_names();
    EXPECT_THROW(protobuf::storage_from_wire(wire), std::invalid_argument);
    auto scalar = protobuf::to_wire(StorageType{StorageTypeId::BigInt}); *scalar.add_children() = protobuf::to_wire(StorageType{StorageTypeId::BigInt}); scalar.add_child_names("x");
    EXPECT_THROW(protobuf::storage_from_wire(scalar), std::invalid_argument);
    auto deep = protobuf::to_wire(StorageType{StorageTypeId::BigInt});
    for (unsigned i = 0; i < 32; ++i) { wire::DataType next; next.set_kind(static_cast<wire::TypeKindValue>(StorageTypeId::InternalList)); *next.add_children() = deep; deep = std::move(next); }
    EXPECT_NO_THROW(protobuf::storage_from_wire(deep)); wire::DataType excess; excess.set_kind(static_cast<wire::TypeKindValue>(StorageTypeId::InternalList)); *excess.add_children() = deep;
    EXPECT_THROW(protobuf::storage_from_wire(excess), std::invalid_argument);
    scalar.Clear(); scalar.set_kind(static_cast<wire::TypeKindValue>(999));
    EXPECT_THROW(protobuf::storage_from_wire(scalar), std::invalid_argument);
}
TEST(FoundationValueWire, EndpointPortAndHostValidationKeepExplicitZeroLocation) {
    wire::Endpoint endpoint; endpoint.set_host("unbound");
    EXPECT_EQ(protobuf::from_wire(endpoint).port, 0u);
    endpoint.set_host("127.0.0.1"); endpoint.set_port(65535);
    EXPECT_EQ(protobuf::from_wire(endpoint).str(), "127.0.0.1:65535");
    endpoint.set_port(65536);
    EXPECT_THROW(protobuf::from_wire(endpoint), std::invalid_argument);
    endpoint.set_port(1); endpoint.set_host("bad/host");
    EXPECT_THROW(protobuf::from_wire(endpoint), std::runtime_error);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
