# AQE 候选、核验和激活诊断

有效契约由 [master 设计](../design/master.md#aqe-候选核验和激活诊断)维护。候选观察保留 coalesce 的实际选择，并记录物理程序真正选中的 broadcast/skew；旧固定三槽和稀疏抑制状态保持删除；观察器仍记录输入 generation、证明核验、各所有者安装及激活结果。

观察器有界且尽力导出，不参与输出选择、调度或恢复。安装异常使查询失败并清理，没有跨对象回滚或 master 重启续接保证。历史持久修订链与旧三规则验证记录不能代表当前能力。

对应行为覆盖见 `tests/master/dataset_test.cpp` 的观察器合同与 `tests/native_planning/pipeline_optimization_contracts.hpp` 的实际 coalesce 开关及诊断断言。测试代码存在不表示当前制品已经运行通过。
