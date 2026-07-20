#!/bin/bash
# 构建可执行 JAR 包

export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
export PATH="$JAVA_HOME/bin:$HOME/maven/bin:$PATH"

cd /Volumes/work/source_code/road0329/kafka-manager-javafx || exit 1

echo "📦 构建 JAR 包..."
mvn clean package -DskipTests

echo ""
echo "✅ 构建完成！"
echo "JAR 位置: target/kafka-manager-1.0.0.jar"
echo ""
echo "运行 JAR:"
echo "java --module-path \$PATH_TO_FX --add-modules javafx.controls,javafx.fxml -jar target/kafka-manager-1.0.0.jar"
