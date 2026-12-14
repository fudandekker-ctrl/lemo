#include "gtest_runner.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/table/internal.hpp"

namespace {
using lemo::IcebergPartitionDomain;
TEST(PartitionDomain, EmptyNumericDomainHasNoOverlap) {
    IcebergPartitionDomain domain;
    EXPECT_FALSE(domain.overlaps(-100,100));
    EXPECT_FALSE(domain.overlaps(0,0));
    // NULL/text admission belongs to the caller; neither creates a numeric interval.
    domain.includes_null = true;
    domain.text_values = std::set<std::string,std::less<>>{"a","z"};
    EXPECT_FALSE(domain.overlaps(-100,100));
}
TEST(PartitionDomain, ClosedEndpointsAndDisjointGapsPreserveExactMembership) {
    IcebergPartitionDomain domain;
    domain.intervals = {{-9,-4},{0,0},{3,7},{20,30}};
    for (int lower=-12; lower<=33; ++lower) {
        for (int upper=lower; upper<=33; ++upper) {
            // Independent finite-set oracle for these closed integer intervals.
            bool expected=false;
            for (int value=lower; value<=upper; ++value)
                expected |= (value>=-9 && value<=-4) || value==0 ||
                    (value>=3 && value<=7) || (value>=20 && value<=30);
            EXPECT_EQ(domain.overlaps(lower,upper),expected) << lower << "," << upper;
        }
    }
    EXPECT_TRUE(domain.overlaps(-4,-4)); EXPECT_TRUE(domain.overlaps(3,3));
    EXPECT_FALSE(domain.overlaps(-3,-1)); EXPECT_FALSE(domain.overlaps(8,19));
}
TEST(PartitionDomain, Signed128BitBoundsAreComparedWithoutNarrowing) {
    const auto maximum=static_cast<__int128>((static_cast<unsigned __int128>(1)<<127)-1);
    const auto minimum=-maximum-1;
    const auto beyond_int64=static_cast<__int128>(1)<<80;
    IcebergPartitionDomain domain;
    domain.intervals={{minimum,minimum+1},{-beyond_int64,-beyond_int64+2},
        {beyond_int64,beyond_int64+2},{maximum-1,maximum}};
    EXPECT_TRUE(domain.overlaps(minimum,minimum));
    EXPECT_TRUE(domain.overlaps(maximum,maximum));
    EXPECT_TRUE(domain.overlaps(-beyond_int64+2,-beyond_int64+2));
    EXPECT_TRUE(domain.overlaps(beyond_int64+2,beyond_int64+2));
    EXPECT_FALSE(domain.overlaps(minimum+2,-beyond_int64-1));
    EXPECT_FALSE(domain.overlaps(-beyond_int64+3,beyond_int64-1));
    EXPECT_FALSE(domain.overlaps(beyond_int64+3,maximum-2));
    EXPECT_TRUE(domain.overlaps(minimum,maximum));
}
class MetadataReadMarker final : public std::runtime_error {
public:
    MetadataReadMarker() : std::runtime_error("metadata read marker") {}
};
class ReadTripwire final : public lemo::FileIO {
public:
    mutable unsigned reads=0, canonicalizations=0, locations=0;
    std::string read_metadata(const std::string &) const override { ++reads; throw MetadataReadMarker(); }
    std::string canonical_uri(const std::string &) const override { ++canonicalizations; throw std::logic_error("unexpected canonicalization"); }
    std::string scan_location(const std::string &) const override { ++locations; throw std::logic_error("unexpected data location"); }
};
TEST(TableScanEntry, InternalFormatRejectsNonLocalIoBeforeMetadataRead) {
    ReadTripwire io;
    lemo::CatalogSnapshot snapshot;
    try { lemo::InternalTableFormat{}.plan(snapshot,io); FAIL() << "non-local IO accepted"; }
    catch (const std::invalid_argument &error) { EXPECT_STREQ(error.what(),"invalid lemo internal snapshot"); }
    EXPECT_EQ(io.reads,0u); EXPECT_EQ(io.canonicalizations,0u); EXPECT_EQ(io.locations,0u);
}
TEST(TableScanEntry, IcebergPreCancellationPrecedesSnapshotValidationAndIo) {
    ReadTripwire io;
    lemo::IcebergTableFormat format(".");
    lemo::CancellationSource source; source.cancel();
    EXPECT_THROW(format.plan_pinned({},1,io,{},false,
        lemo::CancellationContext{}.with(source.token())),lemo::Cancelled);
    EXPECT_EQ(io.reads,0u); EXPECT_EQ(io.canonicalizations,0u); EXPECT_EQ(io.locations,0u);
}
TEST(TableScanEntry, IcebergInvalidSnapshotRefusesBeforeIoAndReadFailureRemainsTyped) {
    ReadTripwire io; lemo::IcebergTableFormat format(".");
    lemo::CatalogSnapshot snapshot;
    try { format.plan_pinned(snapshot,1,io); FAIL() << "invalid snapshot accepted"; }
    catch (const std::runtime_error &error) { EXPECT_STREQ(error.what(), "scan planner: invalid Catalog snapshot"); }
    snapshot.revision=1;
    try { format.plan_pinned(snapshot,1,io); FAIL() << "invalid snapshot accepted"; }
    catch (const std::runtime_error &error) { EXPECT_STREQ(error.what(), "scan planner: invalid Catalog snapshot"); }
    EXPECT_EQ(io.reads,0u);
    snapshot.table_id="table"; snapshot.metadata_uri="metadata-marker";
    snapshot.schema={{1,"value",{lemo::TypeKind::BigInt},true}};
    EXPECT_THROW(format.plan_pinned(snapshot,1,io),MetadataReadMarker);
    EXPECT_EQ(io.reads,1u); EXPECT_EQ(io.canonicalizations,0u); EXPECT_EQ(io.locations,0u);
}
} // namespace
int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
