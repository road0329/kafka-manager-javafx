package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.model.KafkaMessage;
import com.kafka.manager.model.PartitionDetail;
import com.kafka.manager.model.TopicConfig;
import com.kafka.manager.model.TopicDetails;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.util.I18n;
import javafx.application.Platform;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.collections.transformation.FilteredList;
import javafx.fxml.FXML;
import javafx.scene.control.*;
import javafx.scene.control.cell.PropertyValueFactory;

import java.util.List;

/**
 * Topic Detail 页面控制器
 */
public class TopicDetailController implements ClusterAware {
    @FXML private Label topicNameLabel;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;

    @FXML private ComboBox<Integer> partitionComboBox;
    @FXML private TextField offsetField;
    @FXML private ComboBox<Integer> limitComboBox;

    @FXML private TableView<KafkaMessage> messagesTable;
    @FXML private TableView<PartitionDetail> partitionsTable;
    @FXML private TableView<TopicConfig> configsTable;

    @FXML private TextField configSearchField;

    private final ObservableList<KafkaMessage> messages = FXCollections.observableArrayList();
    private final ObservableList<PartitionDetail> partitions = FXCollections.observableArrayList();
    private final ObservableList<TopicConfig> allConfigs = FXCollections.observableArrayList();
    private FilteredList<TopicConfig> filteredConfigs;

    private Cluster cluster;
    private String topicName;
    private TopicDetails topicDetails;
    private final KafkaService kafkaService = KafkaService.getInstance();

    @FXML
    public void initialize() {
        // limitComboBox
        if (limitComboBox != null) {
            limitComboBox.setItems(FXCollections.observableArrayList(50, 100, 200, 500, 1000));
            limitComboBox.getSelectionModel().select(Integer.valueOf(100));
        }

        // 消息表格
        if (messagesTable != null && messagesTable.getColumns().size() >= 6) {
            messagesTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("partition"));
            messagesTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("offset"));
            messagesTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("timestamp"));
            messagesTable.getColumns().get(3).setCellValueFactory(new PropertyValueFactory<>("key"));
            messagesTable.getColumns().get(4).setCellValueFactory(new PropertyValueFactory<>("value"));
            messagesTable.getColumns().get(5).setCellValueFactory(new PropertyValueFactory<>("size"));
            messagesTable.setItems(messages);

            // 双击查看详情
            messagesTable.setRowFactory(tv -> {
                TableRow<KafkaMessage> row = new TableRow<>();
                row.setOnMouseClicked(event -> {
                    if (!row.isEmpty() && event.getClickCount() == 2) {
                        showMessageDetail(row.getItem());
                    }
                });
                return row;
            });
        }

        // 分区表格
        if (partitionsTable != null && partitionsTable.getColumns().size() >= 7) {
            partitionsTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("partition"));
            partitionsTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("leader"));
            partitionsTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("replicas"));
            partitionsTable.getColumns().get(3).setCellValueFactory(new PropertyValueFactory<>("isr"));
            partitionsTable.getColumns().get(4).setCellValueFactory(new PropertyValueFactory<>("offsetMin"));
            partitionsTable.getColumns().get(5).setCellValueFactory(new PropertyValueFactory<>("offsetMax"));
            partitionsTable.getColumns().get(6).setCellValueFactory(new PropertyValueFactory<>("messages"));
            partitionsTable.setItems(partitions);
        }

        // 配置表格
        if (configsTable != null && configsTable.getColumns().size() >= 4) {
            configsTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("name"));
            configsTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("value"));
            configsTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("source"));
            configsTable.getColumns().get(3).setCellValueFactory(new PropertyValueFactory<>("readOnly"));

            filteredConfigs = new FilteredList<>(allConfigs);
            configsTable.setItems(filteredConfigs);
        }

        // 配置搜索
        if (configSearchField != null) {
            configSearchField.textProperty().addListener((obs, old, newVal) -> {
                String filter = newVal == null ? "" : newVal.trim().toLowerCase();
                if (filter.isEmpty()) {
                    filteredConfigs.setPredicate(c -> true);
                } else {
                    filteredConfigs.setPredicate(c ->
                        c.getName().toLowerCase().contains(filter) ||
                        (c.getValue() != null && c.getValue().toLowerCase().contains(filter))
                    );
                }
            });
        }
    }

    public void setTopicName(String topicName) {
        this.topicName = topicName;
        if (topicNameLabel != null) topicNameLabel.setText("Topic: " + topicName);
        if (cluster != null) loadTopicDetails();
    }

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
        if (cluster != null && topicName != null) loadTopicDetails();
    }

    private void loadTopicDetails() {
        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
        });

        new Thread(() -> {
            try {
                TopicDetails details = kafkaService.getTopicDetails(cluster, topicName);
                Platform.runLater(() -> {
                    topicDetails = details;
                    partitions.clear();
                    allConfigs.clear();

                    if (details != null) {
                        if (details.getPartitionDetails() != null) {
                            partitions.addAll(details.getPartitionDetails());

                            // 更新 partition 选择器
                            partitionComboBox.getItems().clear();
                            for (PartitionDetail pd : details.getPartitionDetails()) {
                                partitionComboBox.getItems().add(pd.getPartition());
                            }
                            if (!partitionComboBox.getItems().isEmpty()) {
                                partitionComboBox.getSelectionModel().selectFirst();
                                // 默认设置为最早的 offset
                                PartitionDetail first = details.getPartitionDetails().get(0);
                                if (offsetField != null) offsetField.setText(String.valueOf(first.getOffsetMin()));
                            }
                        }

                        if (details.getConfigs() != null) {
                            allConfigs.addAll(details.getConfigs());
                        }
                    }

                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(I18n.t("common.done"));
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

    @FXML
    private void onEarliest() {
        Integer partition = partitionComboBox.getValue();
        if (partition == null || topicDetails == null) return;
        for (PartitionDetail pd : topicDetails.getPartitionDetails()) {
            if (pd.getPartition() == partition) {
                offsetField.setText(String.valueOf(pd.getOffsetMin()));
                break;
            }
        }
    }

    @FXML
    private void onNewest() {
        Integer partition = partitionComboBox.getValue();
        Integer limit = limitComboBox.getValue();
        if (partition == null || topicDetails == null || limit == null) return;
        for (PartitionDetail pd : topicDetails.getPartitionDetails()) {
            if (pd.getPartition() == partition) {
                long offset = Math.max(pd.getOffsetMin(), pd.getOffsetMax() - limit);
                offsetField.setText(String.valueOf(offset));
                break;
            }
        }
    }

    @FXML
    private void onLoadMessages() {
        if (cluster == null || topicName == null) return;

        Integer partition = partitionComboBox.getValue();
        Integer limit = limitComboBox.getValue();
        if (partition == null || limit == null) return;

        long offset;
        try {
            offset = Long.parseLong(offsetField.getText().trim());
        } catch (NumberFormatException e) {
            offset = 0;
        }

        final long finalOffset = offset;
        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("messages.status_loading"));
        });

        new Thread(() -> {
            try {
                List<KafkaMessage> result = kafkaService.consumeMessages(cluster, topicName, partition, finalOffset, limit);
                Platform.runLater(() -> {
                    messages.clear();
                    messages.addAll(result);
                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(
                        java.text.MessageFormat.format(I18n.t("messages.status_loaded"), result.size(), ""));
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

    private void showMessageDetail(KafkaMessage msg) {
        Alert alert = new Alert(Alert.AlertType.INFORMATION);
        alert.setTitle(I18n.t("messages.value"));
        alert.setHeaderText("Partition " + msg.getPartition() + " / Offset " + msg.getOffset());

        TextArea textArea = new TextArea(msg.getValue());
        textArea.setEditable(false);
        textArea.setWrapText(true);
        textArea.setPrefRowCount(15);
        textArea.setPrefColumnCount(60);

        alert.getDialogPane().setContent(textArea);
        alert.getDialogPane().setPrefWidth(800);
        alert.setResizable(true);
        alert.showAndWait();
    }
}
