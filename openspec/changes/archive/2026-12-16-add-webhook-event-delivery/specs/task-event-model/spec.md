## ADDED Requirements

### Requirement: 事件发射与单步补跑兼容 Webhook 交付模式
当事件存在启用的 `delivery_mode="webhook"` 订阅时，系统 SHALL 在事件发射事务内写入 `DeliveryDispatch(delivery_mode="webhook", webhook_url=..., status="PENDING")`，与同事件的 `queue`、`kafka` 订阅并行生效且互不阻塞；单步补跑接口 MUST 支持为 `webhook` 订阅生成 `dispatch_kind="rerun"` 的新派发记录。

#### Scenario: 同一事件同时扇出至队列、Kafka 与 Webhook
- **WHEN** 某事件类型同时配置了 `queue`、`kafka` 与 `webhook` 三条启用订阅并触发事件发射
- **THEN** 服务端在同一事务内为三条订阅分别生成对应模式的 `DeliveryDispatch` 记录，并由各自的后台循环独立完成投递。
