package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.model.TopicSummary;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.ui.IconFactory;
import com.kafka.manager.util.I18n;
import javafx.application.Platform;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.fxml.FXML;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressIndicator;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.cell.PropertyValueFactory;

import java.util.List;

/**
 * Monitoring 控制器 - 显示监控指标
 */
public class MonitoringController implements ClusterAware {
    @FXML private Label brokerCountLabel;
    @FXML private Label topicCountLabel;
    @FXML private Label partitionCountLabel;
    @FXML private Label messageCountLabel;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;
    @FXML private TableView<TopicSummary> topicStatsTable;
    @FXML private Button refreshBtn;

    private final ObservableList<TopicSummary> topicStats = FXCollections.observableArrayList();
    private Cluster cluster;
    private final KafkaService kafkaService = KafkaService.getInstance();

    @FXML
    public void initialize() {
        if (refreshBtn != null) refreshBtn.setGraphic(IconFactory.icon("refresh", 12, "#606266"));
        if (topicStatsTable != null && topicStatsTable.getColumns().size() >= 3) {
            topicStatsTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("name"));
            topicStatsTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("partitions"));
            topicStatsTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("messages"));
            topicStatsTable.setItems(topicStats);
        }
    }

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
        if (cluster != null) {
            loadMetrics();
        }
    }

    @FXML
    private void onRefresh() {
        loadMetrics();
    }

    private void loadMetrics() {
        if (cluster == null) return;

        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("monitoring.status_loading"));
        });

        new Thread(() -> {
            try {
                long t0 = System.currentTimeMillis();
                // 1) broker 数（快，一次 describeCluster）
                int brokerCount = kafkaService.getBrokerCount(cluster);
                // 2) 批量拉取所有 topic 的分区和消息数（一次 AdminClient 会话）
                List<TopicSummary> topics = kafkaService.listTopicsWithMetrics(cluster);

                long totalMessages = 0;
                int totalPartitions = 0;
                for (TopicSummary ts : topics) {
                    totalMessages += ts.getMessages();
                    totalPartitions += ts.getPartitions();
                }

                final long finalTotalMessages = totalMessages;
                final int finalTotalPartitions = totalPartitions;
                final long elapsed = System.currentTimeMillis() - t0;

                Platform.runLater(() -> {
                    if (brokerCountLabel != null) brokerCountLabel.setText(String.valueOf(brokerCount));
                    if (topicCountLabel != null) topicCountLabel.setText(String.valueOf(topics.size()));
                    if (partitionCountLabel != null) partitionCountLabel.setText(String.valueOf(finalTotalPartitions));
                    if (messageCountLabel != null) messageCountLabel.setText(String.valueOf(finalTotalMessages));

                    topicStats.clear();
                    topicStats.addAll(topics);

                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(
                        java.text.MessageFormat.format(I18n.t("monitoring.status_done"), String.valueOf(elapsed)));
                });
            } catch (Exception e) {
                e.printStackTrace();
                Platform.runLater(() -> {
                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(I18n.t("common.failed") + ": " + e.getMessage());
                });
            }
        }).start();
    }
}
