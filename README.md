# Kafka Manager - Java + JavaFX 版本

Kafka 可视化管理与监控工具，使用纯 Java + JavaFX 开发，彻底解决 OpenSSL 依赖问题。

## ✅ 优势

- **纯 Java 实现** - 无需 Rust/Node.js 环境
- **Apache Kafka 官方客户端** - 完整的 SASL/SSL 支持
- **零 C 依赖** - 不需要 OpenSSL/librdkafka
- **开箱即用** - SASL_PLAINTEXT 配置直接可用
- **跨平台打包** - 使用 jpackage 一键生成 exe/dmg/app

## 📋 技术栈

- **Java 17+**
- **JavaFX 21.0.2** - UI 框架
- **Apache Kafka 3.5.0** - 官方 Java 客户端
- **Maven 3.x** - 构建工具

## 🚀 快速开始

### 前置要求

- JDK 17 或更高版本
- Maven 3.6+

### 构建项目

```bash
cd kafka-manager-javafx
mvn clean compile
```

### 运行应用

```bash
mvn javafx:run
```

### 打包

```bash
# 打包为可执行 JAR
mvn clean package

# 使用 jpackage 打包为原生应用（需 JDK 14+）
mvn jpackage:jpackage
```

## 🎯 功能特性

### ✅ 已实现

- [x] 项目基础架构
- [x] 主布局框架
- [x] 集群配置对话框
- [x] Topic 列表页面框架
- [x] TopicDetail 页面框架
- [x] 消息浏览器页面框架
- [x] 消费者组页面框架
- [x] Kafka 服务层（支持 SASL_PLAINTEXT）
- [x] 数据模型类

### 🔄 开发中

- [ ] 集群连接管理
- [ ] Topic CRUD 操作
- [ ] 消息查看与发送
- [ ] 消费者组管理
- [ ] Dashboard 仪表盘
- [ ] 监控功能

## 📁 项目结构

```
kafka-manager-javafx/
├── pom.xml
└── src/
    └── main/
        ├── java/com/kafka/manager/
        │   ├── MainApp.java                    # 主应用程序
        │   ├── controller/                     # FXML 控制器
        │   │   ├── MainLayoutController.java
        │   │   ├── ClusterDialogController.java
        │   │   ├── TopicsController.java
        │   │   ├── TopicDetailController.java
        │   │   ├── MessagesController.java
        │   │   └── ConsumerGroupsController.java
        │   ├── model/                          # 数据模型
        │   │   ├── Cluster.java
        │   │   ├── TopicSummary.java
        │   │   ├── PartitionDetail.java
        │   │   ├── KafkaMessage.java
        │   │   └── ConsumerGroup.java
        │   ├── service/                        # 业务逻辑
        │   │   └── KafkaService.java
        │   ├── ui/                             # UI 组件
        │   │   └── MainLayout.java
        │   └── util/                           # 工具类
        └── resources/com/kafka/manager/
            ├── fxml/                           # FXML 布局文件
            │   ├── MainLayout.fxml
            │   ├── ClusterDialog.fxml
            │   ├── Topics.fxml
            │   ├── TopicDetail.fxml
            │   ├── Messages.fxml
            │   └── ConsumerGroups.fxml
            └── css/                            # 样式表
                └── style.css
```

## 🔧 配置 Kafka

### PLAINTEXT

无需特殊配置，直接填写 Host 和 Port。

### SASL_PLAINTEXT

1. 勾选 "Security"
2. 选择 Protocol: `SASL_PLAINTEXT`
3. 选择 SaslMechanism: `PLAIN`
4. 填写 Username 和 Password
5. 点击"健康检查"测试连接

### SASL_SCRAM

```java
// 在 ClusterDialogController 中添加 SCRAM 支持
// 目前仅支持 PLAIN，SCRAM 需要额外的配置
```

## 📝 开发指南

### 添加新页面

1. 创建 FXML 文件：`src/main/resources/com/kafka/manager/fxml/PageName.fxml`
2. 创建控制器：`src/main/java/com/kafka/manager/controller/PageNameController.java`
3. 在 `MainLayoutController.java` 中添加导航方法

### Kafka 服务调用

```java
KafkaService kafkaService = new KafkaService();

// 测试连接
boolean connected = kafkaService.testConnection(cluster);

// 列出 Topics
List<TopicSummary> topics = kafkaService.listTopics(cluster);

// 消费消息
List<KafkaMessage> messages = kafkaService.consumeMessages(cluster, topicName, partition, offset, limit);

// 发送消息
boolean success = kafkaService.sendMessage(cluster, topicName, key, value, partition);
```

## 🐛 已知问题

- [ ] SCRAM-SHA-256/512 机制暂不支持（需要 Kafka 2.1+ 和额外配置）
- [ ] SSL/SASL_SSL 未测试
- [ ] Topic 创建/删除功能未实现
- [ ] 消费者组详情不完整

## 📄 License

Apache-2.0

## 🙏 致谢

- Apache Kafka 官方 Java 客户端
- JavaFX 社区
