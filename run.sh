#!/bin/bash
# Kafka Manager 启动脚本

# 设置 JDK 17 环境
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
export PATH="$JAVA_HOME/bin:$HOME/maven/bin:$PATH"

# 项目目录
PROJECT_DIR="/Volumes/work/source_code/road0329/kafka-manager-javafx"

# 检查环境
echo "🔍 检查运行环境..."
echo "Java 版本:"
java -version 2>&1
echo ""
echo "Maven 版本:"
mvn --version | head -1
echo ""

# 进入项目目录
cd "$PROJECT_DIR" || exit 1

# 启动应用
echo "🚀 启动 Kafka Manager..."
mvn javafx:run
