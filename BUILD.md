# 构建指南

## 方式 1：使用 Maven（推荐）

### 1. 安装 Maven

**macOS:**
```bash
brew install maven
```

**Windows:**
```powershell
# 下载 Maven
https://maven.apache.org/download.cgi
# 解压并配置环境变量
```

**Linux:**
```bash
sudo apt-get install maven
# 或
sudo yum install maven
```

### 2. 验证安装

```bash
mvn --version
```

应看到类似输出：
```
Apache Maven 3.8.x
```

### 3. 编译

```bash
cd kafka-manager-javafx
mvn compile
```

### 4. 运行

```bash
mvn javafx:run
```

### 5. 打包

```bash
# 打包为 JAR
mvn clean package

# 打包为原生应用（需要 JDK 14+）
mvn jpackage:jpackage
```

---

## 方式 2：使用 IDE（IntelliJ IDEA）

### 1. 打开项目

1. 打开 IntelliJ IDEA
2. File → Open → 选择 `kafka-manager-javafx/pom.xml`
3. 等待 Maven 导入完成

### 2. 配置 JDK

1. File → Project Structure → Project
2. Project SDK: 选择 JDK 17 或更高版本
3. Language level: 17

### 3. 运行

1. 打开 `src/main/java/com/kafka/manager/MainApp.java`
2. 点击右键 → Run 'MainApp.main()'

---

## 方式 3：使用 Gradle（如果更喜欢 Gradle）

创建 `build.gradle` 文件：

```gradle
plugins {
    id 'application'
    id 'org.openjfx.javafxplugin' version '0.0.13'
}

repositories {
    mavenCentral()
}

dependencies {
    implementation 'org.openjfx:javafx-controls:21.0.2'
    implementation 'org.openjfx:javafx-fxml:21.0.2'
    implementation 'org.apache.kafka:kafka-clients:3.5.0'
    implementation 'com.fasterxml.jackson.core:jackson-databind:2.16.0'
    implementation 'org.slf4j:slf4j-simple:2.0.9'
}

application {
    mainClass = 'com.kafka.manager.MainApp'
}

javafx {
    version = '21.0.2'
    modules = [ 'javafx.controls', 'javafx.fxml' ]
}
```

然后运行：
```bash
gradle run
```

---

## 常见问题

### 1. JavaFX 找不到模块

**问题：** 运行时提示 `java.lang.NoClassDefFoundError: javafx/application/Application`

**解决：** 确保使用 JDK 11+，并正确配置 JavaFX 依赖。

### 2. Kafka 连接失败

**问题：** 无法连接到 Kafka 集群

**解决：**
- 检查 Host 和 Port
- 如果是 SASL_PLAINTEXT，确保用户名密码正确
- 检查网络连通性

### 3. 编译错误：找不到 Kafka 类

**问题：** `package org.apache.kafka does not exist`

**解决：** 执行 `mvn clean compile` 重新下载依赖

---

## 依赖说明

| 依赖 | 版本 | 说明 |
|------|------|------|
| JavaFX | 21.0.2 | UI 框架 |
| Kafka Clients | 3.5.0 | 官方 Kafka 客户端 |
| Jackson | 2.16.0 | JSON 处理 |
| SLF4J | 2.0.9 | 日志框架 |

---

**最后更新：2026-07-19**
