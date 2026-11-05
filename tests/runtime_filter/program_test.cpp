#include "cspark/runtime_filter/program.hpp"
#include <iostream>

using namespace cspark;
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
int main() {
    try {
        check(!runtime_filter::make_preparation({}),"empty plugin installed a factory");
        const auto factory=runtime_filter::make_preparation({{1,0,0,2,9,1}},std::chrono::milliseconds(0));
        auto plugin=factory();
        bool ready=false;
        const SelectedDomainReader read=[&](uint32_t stage,uint32_t port)->std::optional<ScanKeyDomain> {
            check(stage==1 && port==0,"plugin requested an unrelated domain");
            if(!ready)return {};
            ScanKeyDomain value;value.schema={{1,"k",{},true}};
            value.blocks.push_back({{"plugin-query",stage,0,0},"incarnation",port,0,{},std::string(64,'0'),true});return value;
        };
        check(!plugin->before_stage(3,read),"unrelated stage was delayed");
        const auto deadline=plugin->before_stage(2,read);
        check(bool(deadline),"missing optional domain did not return a bounded hint");
        check(plugin->before_stage(2,read)==deadline,"plugin moved its deadline");
        check(plugin->scan_inputs(2,read).empty(),"missing output was used as an empty key set");
        ready=true;
        check(!plugin->before_stage(2,read),"complete selected domain remained delayed");
        const auto bound=plugin->scan_inputs(2,read);
        check(bound.size()==1 && bound[0].target_port==9 && bound[0].target_column==1 && bound[0].key_column==0,
            "plugin changed key/target mapping");
        ready=false;
        check(plugin->scan_inputs(2,read).empty(),"invalidated output survived in plugin cache");
        const SelectedDomainReader oversized=[](uint32_t,uint32_t)->std::optional<ScanKeyDomain> {
            ScanKeyDomain value;value.schema={{1,std::string(1024*1024,'x'),{},true}};return value;
        };
        check(plugin->scan_inputs(2,oversized).empty(),"optional metadata overflow did not fall back");
        auto second=factory();
        check(second->scan_inputs(3,read).empty(),"plugin state leaked to unrelated query/stage");
        std::cout<<"PASS runtime filter optional preparation contracts\n";
        return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
