#include "cspark/catalyst/util/iterator.hpp"
#include "cspark/catalyst/trees/lazy_sequence.hpp"
#include <iostream>
#include <stdexcept>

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
static_assert(!LegacyDeferredValueAllowed<PlanningBorrow<Value>>::value);
static_assert(!LegacyDeferredValueAllowed<std::vector<PlanningBorrow<Value>>>::value);
static_assert(!LegacyDeferredValueAllowed<std::shared_ptr<Value>>::value);
static_assert(LegacyDeferredValueAllowed<int>::value);
}
int main() {
    try { deferred_contracts();std::cout<<"planning deferred contracts passed\n"; }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
