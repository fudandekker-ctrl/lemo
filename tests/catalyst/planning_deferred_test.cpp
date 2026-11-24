#include "cspark/catalyst/util/iterator.hpp"
#include "cspark/catalyst/trees/lazy_sequence.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <iostream>
#include <stdexcept>

namespace cspark::catalyst {
struct TestPublicationValue { int value; };
struct TestPublicationStored { int value; };
inline bool fail_test_publication = false;
template<> struct PlanningFieldTraits<TestPublicationStored> {
    static constexpr bool allowed=true, graph_free=true;
    static void trace(cppgc::Visitor *,const TestPublicationStored &) noexcept {}
    static void pin_into(PlanningOwnerAccess &,const TestPublicationStored &) noexcept {}
};
template<> struct FieldCodec<TestPublicationValue> {
    using Stored=TestPublicationStored;
    static Stored store(PlanningOwnerAccess &,const TestPublicationValue &value) {
        if(fail_test_publication) { fail_test_publication=false;throw std::bad_alloc(); }
        return {value.value};
    }
};
template<> struct FieldRead<TestPublicationStored> {
    using Local=TestPublicationValue;
    static Local read(PlanningOwnerAccess &,const TestPublicationStored &value) { return {value.value}; }
};
}
namespace {
using namespace cspark::catalyst;
using namespace cspark::execution;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
class Value final : public PlanningHeapObject {
public:
    Value(PlanningOwnerAccess &a,int value) noexcept:PlanningHeapObject(a),value(value) {}
    int value;
};
class Counter final : public PlanningHeapObject {
public:
    explicit Counter(PlanningOwnerAccess &a) noexcept:PlanningHeapObject(a) {}
    int calls=0;
};
void deferred_contracts() {
    PlanningHeapHost host;
    using Item=PlanningBorrow<Value>;
    using Sequence=PlanningSequence<Item>;
    PlanningRoot<typename Sequence::State> root;
    std::optional<Sequence> expired;
    host.invoke([&](PlanningOwnerAccess &a) {
        PlanningClosure<int()> missing;
        check(!missing,"optional closure unexpectedly present");
        auto missing_stored=FieldCodec<PlanningClosure<int()>>::store(a,missing);
        auto missing_read=FieldRead<decltype(missing_stored)>::read(a,missing_stored);
        check(!missing_read,"empty closure field did not round trip");
        bool rejected_missing=false;
        try { missing_read(); }catch(const std::invalid_argument &){rejected_missing=true;}
        check(rejected_missing,"empty closure was invoked without diagnostic");
        auto one=a.make_local<Value>(1),two=a.make_local<Value>(2);
        auto calls=a.make_local<Counter>();
        auto iterator=PlanningIterator<Item>::from_values(a,{one,two});
        using Captures=std::tuple<PlanningBorrow<Counter>>;
        auto mapped=iterator.map<Item>(a,Captures(calls),
            [](PlanningOwnerAccess &,const Captures &data,const Item &item) {
                ++std::get<0>(data)->calls;return item;
            });
        check(mapped.has_next() && mapped.has_next() && calls->calls==0,"has_next ran planning mapper");
        auto shared=mapped;
        check(shared.next()->value==1 && mapped.next()->value==2 && calls->calls==2 && !mapped.has_next(),"iterator copies lost single cursor");
        auto input=PlanningIterator<Item>::from_values(a,{one,two});
        auto flat=input.flat_map<Item>(a,std::tuple<>{},
            [](PlanningOwnerAccess &access,const std::tuple<> &,const Item &item) {
                return PlanningIterator<Item>::singleton(access,item);
            });
        check(flat.has_next() && flat.has_next() && flat.next()->value==1 && flat.next()->value==2 && !flat.has_next(),"iterator flat_map ordering");
        using Source=std::tuple<Item,Item,PlanningBorrow<Counter>>;
        auto sequence=Sequence::from_producer(a,Source(one,two,calls),
            [](PlanningOwnerAccess &,const Source &data,size_t &cursor)->std::optional<Item> {
                ++std::get<2>(data)->calls;
                if(cursor==0){++cursor;return std::get<0>(data);}
                if(cursor==1){++cursor;return std::get<1>(data);}
                return {};
            });
        check(calls->calls==2,"sequence producer eager");
        check(sequence.take(1).front()->value==1 && calls->calls==3,"take probed beyond requested prefix");
        check(sequence.take(1).front()->value==1 && calls->calls==3,"prefix was not replayed");
        auto flattened=sequence.flat_map<Item>(a,std::tuple<>{},
            [](PlanningOwnerAccess &access,const std::tuple<> &,const Item &item) {
                return Sequence::singleton(access,item);
            });
        check(flattened.take(2).size()==2,"sequence flat map");
        root=a.export_root(sequence.state());expired=sequence;
        using Provider=PlanningClosure<Sequence()>;
        using Elements=std::tuple<Sequence>;
        auto provider=Provider::make(a,Elements(Sequence::from_values(a,{one,two})),
            [](PlanningOwnerAccess &,const Elements &data){return std::get<0>(data);});
        const auto product=generate_cartesian_product<Item>(a,{provider,provider}).take(4);
        check(product.size()==4 && product[0][0]->value==1 && product[1][0]->value==2 &&
            product[2][0]->value==1 && product[2][1]->value==2,"Cartesian tail must be outer loop");
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &a) {
        auto sequence=Sequence(a.borrow(root));
        check(sequence.take(2)[1]->value==2,"sequence graph fields did not survive collection");
        bool rejected=false;try { expired->take(1); }catch(const std::logic_error &){rejected=true;}
        check(rejected,"escaped sequence facade was revived in another frame");
        auto counter=a.make_local<Counter>();
        using Captures=std::tuple<PlanningBorrow<Counter>>;
        auto retry=PlanningSequence<int>::from_producer(a,Captures(counter),
            [](PlanningOwnerAccess &,const Captures &data,size_t &cursor)->std::optional<int> {
                if(std::get<0>(data)->calls++==0)throw std::bad_alloc();
                return int(cursor++);
            });
        bool failed=false;try { retry.at(0); }catch(const std::bad_alloc &){failed=true;}
        check(failed && retry.at(0)==0 && counter->calls==2,"bad_alloc was cached or producer discarded");
    });
    expired.reset();root.reset();host.collect();
}
void failure_and_publication_contracts() {
    PlanningHeapHost host;
    using Sequence=PlanningSequence<int>;
    PlanningRoot<typename Sequence::State> root;
    uint64_t failure_identity=0,cause_identity=0;
    host.invoke([&](PlanningOwnerAccess &a) {
        auto calls=a.make_local<Counter>();
        using Captures=std::tuple<PlanningBorrow<Counter>>;
        auto sequence=Sequence::from_producer(a,Captures(calls),
            [](PlanningOwnerAccess &access,const Captures &data,size_t &cursor)->std::optional<int> {
                ++std::get<0>(data)->calls;
                if(cursor==0) { ++cursor;return 7; }
                auto cause=PlanningFailure::capture(access,std::make_exception_ptr(CatalystInternalError("nested source failure",Origin{})));
                throw AnalysisException("DEFERRED_TEST","42000",{},Origin{},"deferred analysis failure",
                    PlanningFailure::export_handle(access,cause));
            });
        check(sequence.at(0)==7,"failure fixture prefix");
        for(int repeat=0;repeat<2;++repeat) {
            bool failed=false;
            try { sequence.at(1); }
            catch(const AnalysisException &error) {
                failed=true;check(error.condition=="DEFERRED_TEST" && error.cause,"typed failure or cause lost");
                if(!failure_identity) { failure_identity=error.failure().identity();cause_identity=error.cause.identity(); }
                check(error.failure().identity()==failure_identity && error.cause.identity()==cause_identity,"cached failure identity changed");
            }
            check(failed && sequence.at(0)==7,"failure destroyed replayable prefix");
        }
        check(calls->calls==2,"stable failure re-entered producer");
        root=a.export_root(sequence.state());
        auto publication=PlanningSequence<TestPublicationValue>::from_producer(a,std::tuple<>{},
            [](PlanningOwnerAccess &,const std::tuple<> &,size_t &cursor)->std::optional<TestPublicationValue> {
                return TestPublicationValue{int(cursor++)};
            });
        fail_test_publication=true;
        bool failed=false;try { publication.at(0); }catch(const std::bad_alloc &) { failed=true; }
        check(failed && publication.at(0)->value==0 && publication.at(1)->value==1,
            "failed closed publication consumed uncommitted native cursor");
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &a) {
        auto sequence=Sequence(a.borrow(root));
        bool failed=false;try { sequence.at(99); }
        catch(const AnalysisException &error) {
            failed=true;check(error.failure().identity()==failure_identity && error.cause.identity()==cause_identity,
                "managed failure/cause identity did not survive collection");
        }
        check(failed && sequence.at(0)==7,"failure prefix after collection");
    });
    root.reset();host.collect();
    // A hidden external failure handle retained by a managed cache would keep
    // its root/host lease alive and make this final close fail.
    host.close();
}
static_assert(!LegacyDeferredValueAllowed<PlanningBorrow<Value>>::value);
static_assert(!LegacyDeferredValueAllowed<std::vector<PlanningBorrow<Value>>>::value);
static_assert(!LegacyDeferredValueAllowed<std::shared_ptr<Value>>::value);
static_assert(LegacyDeferredValueAllowed<int>::value);
}
int main() {
    try { deferred_contracts();failure_and_publication_contracts();std::cout<<"planning deferred contracts passed\n"; }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
