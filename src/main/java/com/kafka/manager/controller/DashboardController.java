package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.model.ConsumerGroup;
import com.kafka.manager.model.TopicSummary;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.ui.IconFactory;
import com.kafka.manager.util.I18n;
import javafx.application.Platform;
import javafx.fxml.FXML;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressIndicator;
import javafx.scene.layout.Region;

import java.util.List;

/**
 * Dashboard 控制器
 */
public class DashboardController implements ClusterAware {
    @FXML private Label brokerCountLabel;
    @FXML private Label topicCountLabel;
    @FXML private Label consumerGroupCountLabel;
    @FXML private Label partitionCountLabel;
    @FXML private Label clusterNameLabel;
    @FXML private Label bootstrapServersLabel;
    @FXML private Label securityProtocolLabel;
    @FXML private Label connectionStatusLabel;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;
    @FXML private Button refreshBtn;
    @FXML private Region brokerIcon;
    @FXML private Region topicIcon;
    @FXML private Region groupIcon;
    @FXML private Region partitionIcon;
    @FXML private Region statusDot;

    private Cluster cluster;
    private final KafkaService kafkaService = new KafkaService();

    @FXML
    public void initialize() {
        // 默认显示
        if (statusLabel != null) statusLabel.setText(I18n.t("dashboard.please_select_cluster"));

        // 卡片图标
        IconFactory.applyTo(brokerIcon, "cluster", 18, "#165DFF");
        IconFactory.applyTo(topicIcon, "topics", 18, "#52C41A");
        IconFactory.applyTo(groupIcon, "consumer-groups", 18, "#1890FF");
        IconFactory.applyTo(partitionIcon, "monitoring", 18, "#FAAD14");

        // 刷新按钮图标
        if (refreshBtn != null) refreshBtn.setGraphic(IconFactory.icon("refresh", 12, "#606266"));
    }

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
        if (cluster != null) {
            System.out.println("Dashboard: 加载集群 " + cluster.getName());
            updateClusterInfo();
            loadStatistics();
        } else {
            resetDashboard();
        }
    }

    private void updateClusterInfo() {
        if (cluster == null) return;
        Platform.runLater(() -> {
            if (clusterNameLabel != null) clusterNameLabel.setText(cluster.getName());
            if (bootstrapServersLabel != null) bootstrapServersLabel.setText(cluster.getBootstrapServers());
            if (securityProtocolLabel != null) {
                String protocol = cluster.getSecurityProtocol();
                if ("SASL_PLAINTEXT".equals(protocol)) {
                    protocol += " (SASL: " + cluster.getSaslMechanism() + ")";
                }
                securityProtocolLabel.setText(protocol);
            }
            if (connectionStatusLabel != null) connectionStatusLabel.setText(I18n.t("dashboard.checking"));
        });
    }

    @FXML
    private void onRefresh() {
        if (cluster != null) {
            loadStatistics();
        }
    }

    private void loadStatistics() {
        if (cluster == null) return;

        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
        });

        new Thread(() -> {
            try {
                // 1. 测试连接
                String connectError = kafkaService.testConnectionDetail(cluster);

                // 2. 获取 Topics / Brokers / ConsumerGroups
                List<TopicSummary> topics = null;
                int totalPartitions = 0;
                int brokerCount = 0;
                int consumerGroupCount = 0;
                if (connectError == null) {
                    topics = kafkaService.listTopics(cluster);
                    for (TopicSummary t : topics) {
                        totalPartitions += t.getPartitions();
                    }
                    brokerCount = kafkaService.getBrokerCount(cluster);
                    List<ConsumerGroup> groups = kafkaService.listConsumerGroups(cluster);
                    consumerGroupCount = groups != null ? groups.size() : 0;
                }

                final String finalConnectError = connectError;
                final List<TopicSummary> finalTopics = topics;
                final int finalTotalPartitions = totalPartitions;
                final int finalBrokerCount = brokerCount;
                final int finalConsumerGroupCount = consumerGroupCount;

                Platform.runLater(() -> {
                    if (finalConnectError == null) {
                        // 连接成功
                        if (connectionStatusLabel != null) {
                            connectionStatusLabel.setText(I18n.t("dashboard.connected"));
                            connectionStatusLabel.setStyle("-fx-text-fill: #52C41A; -fx-font-weight: bold;");
                        }
                        setStatusDot("ok");

                        if (topicCountLabel != null && finalTopics != null) {
                            topicCountLabel.setText(String.valueOf(finalTopics.size()));
                        }
                        if (partitionCountLabel != null) {
                            partitionCountLabel.setText(String.valueOf(finalTotalPartitions));
                        }
                        if (brokerCountLabel != null) {
                            brokerCountLabel.setText(String.valueOf(finalBrokerCount));
                        }
                        if (consumerGroupCountLabel != null) {
                            consumerGroupCountLabel.setText(String.valueOf(finalConsumerGroupCount));
                        }

                        if (statusLabel != null) statusLabel.setText(I18n.t("common.done"));
                    } else {
                        // 连接失败
                        if (connectionStatusLabel != null) {
                            connectionStatusLabel.setText(I18n.t("dashboard.connect_failed"));
                            connectionStatusLabel.setStyle("-fx-text-fill: #FF4D4F; -fx-font-weight: bold;");
                        }
                        setStatusDot("error");
                        if (statusLabel != null) statusLabel.setText(I18n.t("dashboard.connect_failed") + ": " + finalConnectError);
                    }

                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                });
            } catch (Exception e) {
                e.printStackTrace();
                Platform.runLater(() -> {
                    if (statusLabel != null) statusLabel.setText(I18n.t("common.failed") + ": " + e.getMessage());
                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                });
            }
        }).start();
    }

    private void resetDashboard() {
        Platform.runLater(() -> {
            if (brokerCountLabel != null) brokerCountLabel.setText("0");
            if (topicCountLabel != null) topicCountLabel.setText("0");
            if (consumerGroupCountLabel != null) consumerGroupCountLabel.setText("0");
            if (partitionCountLabel != null) partitionCountLabel.setText("0");
            if (clusterNameLabel != null) clusterNameLabel.setText("-");
            if (bootstrapServersLabel != null) bootstrapServersLabel.setText("-");
            if (securityProtocolLabel != null) securityProtocolLabel.setText("-");
            if (connectionStatusLabel != null) connectionStatusLabel.setText("-");
            setStatusDot(null);
            if (statusLabel != null) statusLabel.setText(I18n.t("dashboard.please_select_cluster"));
        });
    }

    private void setStatusDot(String state) {
        if (statusDot == null) return;
        statusDot.getStyleClass().removeAll("ok", "warn", "error", "info");
        if (state != null) statusDot.getStyleClass().add(state);
    }
}
