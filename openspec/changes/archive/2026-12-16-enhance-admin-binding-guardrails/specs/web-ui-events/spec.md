## ADDED Requirements

### Requirement: 订阅目标队列与 business_id 输入提供防错联想建议
管理端表单 SHALL 为 `CreateSubscriptionDialog` 的 `queue` 模式目标队列以及高频 `business_id` 输入框提供已有数据联想建议，同时保留自由输入新值的能力。

#### Scenario: 创建 queue 模式订阅时可从已注册队列中选择目标队列
- **WHEN** 管理员在 `CreateSubscriptionDialog` 选择 `queue` 交付模式
- **THEN** 目标队列输入框提供已注册队列的候选列表供选择，同时允许手工输入尚未注册的队列名

#### Scenario: 高频 business_id 输入框提供已有业务建议
- **WHEN** 管理员在队列、事件类型或订阅弹窗中聚焦 `business_id` 输入框
- **THEN** 输入框提供当前系统中已存在的 `business_id` 候选建议，同时允许输入新的业务标识
