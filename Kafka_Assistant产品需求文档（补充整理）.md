# Kafka Assistant 产品需求文档 —— 补充整理

> 本文档根据 `kafka需求整理.docx` 整理，用于补充《Kafka_Assistant产品需求文档（详细版）》中偏概要或尚未覆盖的字段级/交互级需求。

---

## 1. 集群连接管理（补充）

### FR-CM-SUP-001 连接信息字段

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| Cluster Name | String | ✅ | 用户自定义的集群名称 |
| Host | String | ✅ | Kafka Broker 主机地址 |
| Port | Integer | ✅ | Kafka Broker 端口（默认 9092） |
| Security Protocol | Enum | ✅ | PLAINTEXT / SASL_PLAINTEXT / SSL / SASL_SSL |

### FR-CM-SUP-002 安全协议切换

- 当用户点选 Security 时，才展开认证相关配置。
- 四种协议与现有需求一致：PLAINTEXT、SASL_PLAINTEXT、SSL、SASL_SSL。

---

## 2. Broker 管理（补充）

### FR-BR-SUP-001 Broker 列表字段

| 字段 | 说明 |
|------|------|
| Listener IP + Port | Broker 对外暴露的监听地址 |
| Node ID | Broker 在集群中的唯一标识 |

### FR-BR-SUP-002 Broker 详情

- 点击某条 Broker 记录，可查看该 Broker 的 `config`。
- 配置项展示方式：Key-Value 表格，标注来源（STATIC / DYNAMIC / DEFAULT）。

### FR-BR-SUP-003 Kafka Metrics 采集

- 支持通过 **JMX** 或 **Jolokia** 采集 Kafka Broker 指标。
- 需要单独配置采集端点：

| 采集方式 | 必填字段 |
|---------|---------|
| JMX | JMX Host、JMX Port、Authenticate（用户名/密码，可选） |
| Jolokia | Jolokia Host、Jolokia Port |

- 采集到的指标用于仪表盘展示（Bytes In/Out、Messages In/Out、Request Handler Idle Ratio 等）。

---

## 3. Topic 管理（补充）

### FR-TM-SUP-001 Topic 列表字段

| 字段 | 说明 |
|------|------|
| Topic Name | Topic 名称 |
| Messages | 该 Topic 下的消息数（估算或实时） |
| Partitions | 分区数量 |

### FR-TM-SUP-002 Topic 详情 —— Messages 页签

- 点击 Topic 记录后，可切换到 **Messages** 页签。
- 消息列表字段：

| 字段 | 说明 |
|------|------|
| Partition | 消息所在分区 ID |
| Offset | 消息偏移量 |
| Key | 消息 Key |
| Value | 消息体（可预览） |
| Datetime | 消息时间戳 |

- 支持 **切换 Offset 列表**（按 Offset 范围或时间范围筛选）。
- 点击某条消息记录，弹出/展开显示完整 Value 内容。
- Value 支持多种格式化：
  - JSON
  - XML
  - HEX
  - 其他（AVRO / MessagePack / Plain Text / Integer / Float）

### FR-TM-SUP-003 Topic 详情 —— Partitions 页签

- 分区列表字段：

| 字段 | 说明 |
|------|------|
| Partition ID | 分区标识 |
| Leader | 当前 Leader Broker ID |
| Replicate | 副本 Broker ID 列表 |
| InBytesReplicate | 同步中的副本（ISR） |
| Start | 该分区最小 Offset |
| End | 该分区最大 Offset（Log End Offset） |
| Messages | 该分区消息数估算 |

- 状态指示：
  - 🟢 正常：Leader 在线，所有 ISR 同步
  - 🟡 警告：存在 Under-Replicated Partition
  - 🔴 异常：Leader 不可用或无 Leader

### FR-TM-SUP-004 Topic 详情 —— Config 页签

- 展示 Topic 级别的配置项列表。
- 字段：Config Key、Config Value、Source（STATIC/DYNAMIC/DEFAULT）、是否可编辑。

---

## 4. 消费者组管理（补充）

### FR-CG-SUP-001 Group 列表字段

| 字段 | 说明 |
|------|------|
| Name | 消费者组 ID |
| State | 消费者组状态（Stable / CompletingRebalance / Dead / Empty / PreparingRebalance） |
| Member 数量 | 当前组成员数 |

### FR-CG-SUP-002 Group 详情 —— Members 页签

- 点击 Group 记录，展示成员列表：

| 字段 | 说明 |
|------|------|
| Client Host | 消费者所在主机 |
| Client ID | 客户端标识 |
| Member ID | 成员唯一 ID |
| Partitions | 该成员分配到的分区列表 |

### FR-CG-SUP-003 Group 详情 —— Offset 页签

- 展示每个订阅 Topic 的 Offset 详情：

| 字段 | 说明 |
|------|------|
| Topic | 订阅的 Topic 名称 |
| Partition ID | 分区 ID |
| Start | 分区最小 Offset |
| End | 分区最大 Offset |
| Offset | 消费者当前提交 Offset |
| Log | 当前 Offset 与 End 的差值（Lag） |
| Host | 消费该分区的客户端主机 |
| Client ID | 消费该分区的客户端 ID |
| Member ID | 消费该分区的成员 ID |

---

## 5. 与当前实现对照

| 模块 | 文档要求 | 当前实现状态 | 缺口 |
|------|---------|------------|------|
| 集群连接 | Host/Port + Security | ✅ 已实现 PLAINTEXT | SASL/SSL 待支持 |
| Broker 列表 | Listener IP/Port、Node ID、Config | ⚠️ 仅有 Dashboard 静态 Broker 展示 | 真实 Broker 列表、Config、JMX/Jolokia 未实现 |
| Topic 列表 | Name / Messages / Partitions | ⚠️ 名称已真实获取，Messages/Partitions 未显示 | 需补充字段并接入元数据 |
| Topic Messages | Partition/Offset/Key/Value/Datetime + 格式化 | ⚠️ 真实消息已可消费，格式仅 JSON/Text | XML/HEX/AVRO/MessagePack 格式化待实现 |
| Topic Partitions | PartitionId/Leader/Replicate/ISR/Start/End/Messages | ⚠️ Leader 已获取，其他未实现 | Replicas/ISR/Offset 范围/消息数待实现 |
| Topic Config | Config Key/Value/Source/可编辑 | ❌ 未实现 | 需接入 DescribeConfigs / AlterConfigs |
| Group 列表 | Name/State/Member 数量 | ⚠️ 仍为 Mock | 需接入 AdminClient.describeConsumerGroups |
| Group Members | ClientHost/ClientID/MemberID/Partitions | ❌ 未实现 | 需实现 |
| Group Offset | Topic/Partition/Start/End/Offset/Lag/Host/ClientID/MemberID | ❌ 未实现 | 需实现 |

---

## 6. 下一步建议

基于上述补充，建议按以下顺序补齐：

1. **Topic 元数据完善**：在 Topic 列表显示 Messages/Partitions，在 Topic 详情显示完整 Partitions 信息。
2. **消息格式化**：实现 XML、HEX、AVRO、MessagePack 的自动识别与格式化显示。
3. **消费者组真实数据**：使用 Admin API 获取 Group 列表、Members、Offsets。
4. **Broker 列表与配置**：展示真实 Broker 列表，支持查看 Broker Config。
5. **JMX/Jolokia 指标采集**：为仪表盘提供真实 Broker 级监控数据。
6. **Topic/Broker 配置编辑**：实现配置热更新。

---

---

## 7. 界面截图与交互参考

以下截图来自 `kafka需求整理.docx`，用于补充文字描述中不够直观的布局、字段和交互细节。

### 图 1 — 集群连接配置页

![连接配置](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image1.png)

**界面要点**：
- 左侧 **Favorites** 区域显示已保存集群，包含集群名称和 Bootstrap 地址。
- 顶部使用 **Tab 页签**（New Tab / ems-online），支持多集群并行查看。
- 右侧连接表单字段：
  - Cluster Name
  - Bootstrap Host（可填写多个，逗号分隔）
  - Bootstrap Port（默认 9092）
- **Security** 复选框控制是否展开认证区域。
- 附加选项：Schema、GroupID、ClientID。
- 操作按钮：「连接」、「健康检查」。
- 认证区域：Protocol（SASL_PLAINTEXT）、SaslMechanism（PLAIN）、Username、Password。

### 图 2 — Broker 列表与 Broker Configs

![Broker 配置](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image2.png)

**界面要点**：
- 左侧 Broker 列表显示 `IP:Port`，右侧带有 **Node ID 徽章**（如 104、111、102）。
- 选中 Broker 后，右侧展示 **Broker Server Configs**。
- 配置表格字段：Config Name、Value，右侧带有状态圆点（绿色表示正常/已应用）。
- 顶部支持 **Search Config Here** 搜索框。
- 底部显示 `Count: 248`，表明配置项总数。

### 图 3 — Broker Dashboard（Metrics 配置）

![Metrics 配置](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image3.png)

**界面要点**：
- 顶部 Tab：Broker Configs、Dashboard。
- Dashboard 空白态提示：*Use JMX or Jolokia to collect Kafka metrics*。
- 提供「How to turn on JMX?」、「How to turn on Jolokia proxy?」帮助链接。
- **Metrics Config** 弹窗：
  - Type：JMX / Jolokia
  - JMX Host / JMX Port
  - Authenticate：True / False（True 时展开用户名/密码）

### 图 4 — Topic 列表与 Messages 页签

![Topic 消息](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image4.png)

**界面要点**：
- 左侧 Topic 列表显示：
  - Topic Name
  - 消息总数徽章（绿色）
  - 分区数徽章（灰色）
- 顶部 Tab：Messages、Partitions、Configs、Plot。
- Messages 工具栏：
  - 播放/暂停、新增、过滤、设置
  - 跳转按钮：Earliest、Newest、Datetime、Offset
  - Max Messages 下拉（如 100）
- 消息列表字段：Partition、Offset、Key、Value、Datetime。
- 底部显示 `Count: 100`、`PartitionID: ALL`。

### 图 5 — Partitions 页签

![Topic 分区](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image5.png)

**界面要点**：
- 分区列表字段：PartitionId、Leader、Replicas、InSyncReplicas、Start、End、Messages。
- Replicas / InSyncReplicas 以数组形式展示 Broker ID。
- Start / End 表示该分区的最小/最大 Offset。
- Messages 表示该分区消息数估算。
- 底部显示 `Count: 9`、`Topic Partitions`。

### 图 6 — Configs 页签

![Topic 配置](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image6.png)

**界面要点**：
- 配置列表为 Key-Value 形式。
- 顶部搜索框：Search Config Here。
- 右侧状态圆点标识配置是否生效。
- 包含常见 Topic 配置：cleanup.policy、compression.type、retention.ms、segment.bytes 等。
- 底部显示 `Count: 26`、`Topic Config`。

### 图 7 — Groups Members 页签

![消费者组成员](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image7.png)

**界面要点**：
- 左侧 Group 列表显示：Group Name、State 标签（STABLE）、Member 数量徽章。
- 顶部 Tab：Members、Offsets。
- Members 表格字段：ClientHost、ClientId、MemberId、Partitions。
- ClientHost 以 `/IP` 形式展示。
- Partitions 列显示该成员负责的分区数量（点击可展开详情）。
- 底部显示 `Count: 12`、`Members Detail`。

### 图 8 — Groups Offsets 页签

![消费者组偏移](docs/images/kafka%E9%9C%80%E6%B1%82%E6%95%B4%E7%90%86/image8.png)

**界面要点**：
- Offsets 表格字段：Topic、PartitionId、Start、End、Offset、Lag、Host、ClientId、MemberId。
- Lag 列高亮显示积压数量（如负数或大量积压）。
- Host 列展示消费该分区的客户端 IP。
- 可用于快速定位哪些分区存在消费延迟，以及由哪个 Member 消费。
- 底部显示 `Count: 21`、`Member Assignments`。

---

## 8. 基于截图补充的交互细节

| 模块 | 截图补充的交互/字段 |
|------|------------------|
| 全局导航 | 左侧竖排导航：Brokers、Topics、Groups、ACLs、Streams；顶部 Tab 支持多集群 |
| 集群连接 | Bootstrap Host 与 Port 分离；Security 开关；Schema/GroupID/ClientID 可选复选框；健康检查按钮 |
| Broker | Node ID 徽章、Broker Configs 状态圆点、配置搜索、配置总数 |
| 监控 | JMX/Jolokia 配置弹窗、Authenticate 开关 |
| Topic 列表 | 消息总数 + 分区数双徽章、顶部工具栏（Earliest/Newest/Datetime/Offset/Max Messages） |
| Topic Partitions | Replicas / InSyncReplicas 数组展示、Start/End Offset、分区消息数 |
| Topic Configs | Key-Value 表格、状态圆点、配置搜索 |
| Groups 列表 | State 标签、Member 数量徽章 |
| Group Members | ClientHost/ClientId/MemberId/Partitions |
| Group Offsets | Topic/PartitionId/Start/End/Offset/Lag/Host/ClientId/MemberId |

---

*界面截图来源：kafka需求整理.docx*
*整理日期：2026-07-19*
