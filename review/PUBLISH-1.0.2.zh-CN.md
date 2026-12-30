# InfluxDB v2 北向转发 1.0.2（候选）
## 适用场景
将 ThingsPanel 设备遥测写入自有 InfluxDB v2 存储桶，供趋势分析、能源报表和时序查询。它不是替换平台主数据库，也不支持设备反向控制。
## 安装与接入
1. 使用已启用北向服务及 durable ingress_v1 的 ThingsPanel，参照[正式独立北向部署文档](https://github.com/ThingsPanel/thingspanel-backend-community/blob/v1.4.9/deploy/northbound/README.md)。完成源端 Outbox 迁移并验证动态菜单、北向服务连通；默认社区安装并不自动启用独立北向服务。
2. 运维人员仅在私有网络运行插件；配置 NB_LISTEN_ADDR、NB_PLUGIN_TOKEN、INFLUX_OPERATOR_ENDPOINT，并在北向核心的 NB_CONNECTORS 中追加 io.thingspanel.sink.influxdb 注册，保留既有 HTTP、MQTT 和其他连接器。用独立可信的容器/裸进程运行，禁止公开端口。生产须使用可信 HTTPS，HTTP 仅允许本地回环测试。不要把令牌提交到仓库。
3. 在 InfluxDB 为目标组织和存储桶创建最小写权限令牌。在 ThingsPanel 数据转发建立连接，填 endpoint、org、bucket、measurement 和 token（秘密字段）。配置验证只检查结构，不能证明服务器已授权。
4. 建立转发任务，选择设备遥测和需要的字段，保持扁平 JSON。可为字段声明 float、integer、boolean、string；不要在既有 measurement 中随意改变字段类型。**正式 CE 1.4.9 的通用转换会将 JSON 数值转换为 float64：即使本插件支持 int64，也不能保证平台整链传输超过 2^53−1 的计数器精确，暂不要用于这种精确计数结算。**
5. 启用任务后核对投递记录 destination_acked，再到实际 InfluxDB 查询 measurement，device_id、event_id、采集时间及字段。HTTP 204 表示目标接受写入而非更高级业务确认。
## FAQ
- 为什么以前开始正常后来停止？旧版在正式worker每批重新打开时积累句柄，单连接第257次可能失败。此候选修复重复打开和换代，旧版本仍需更新；如果已有积压，请先核对 ledger 状态，未知结果不能盲目重放。
- 什么时候会有重复？同事件ID、相同measurement、tags及时间重复写合并；不同事件保留。event_id 增加系列基数，建议小规模试点并设置保留期，不能宣称生产性能无限。
- 连接测试通过仍无数据？检查正式北向独立部署、outbox迁移、源 durable ingress_v1、连接及任务启用、实际HTTPS地址、目标权限。
- 旧1.0.0升级：整数型数据原来推为integer；有旧样本的measurement必须保持对应类型声明或换新measurement；不可原地改类型。
- 单批超过目标请求大小时，尚未发送但格式合法的事件会返回可安全重试的容量结果，由正式账本按重试策略续传；真正无效的事件仍拒绝。不会把目标已接收但结果不明的事件自动重放。
