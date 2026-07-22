package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.model.TopicSummary;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.ui.IconFactory;
import com.kafka.manager.util.I18n;
import javafx.application.Platform;
import javafx.beans.value.ChangeListener;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.collections.transformation.FilteredList;
import javafx.fxml.FXML;
import javafx.fxml.FXMLLoader;
import javafx.scene.Node;
import javafx.scene.control.*;
import javafx.scene.control.cell.CheckBoxTableCell;
import javafx.scene.control.cell.PropertyValueFactory;
import javafx.scene.layout.StackPane;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Topics 页面控制器
 */
public class TopicsController implements ClusterAware {
    @FXML private TextField searchField;
    @FXML private TableView<TopicSummary> topicsTable;
    @FXML private TableColumn<TopicSummary, Boolean> selectCol;
    @FXML private TableColumn<TopicSummary, String> nameCol;
    @FXML private TableColumn<TopicSummary, Number> partitionCol;
    @FXML private Label countLabel;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;
    @FXML private Button batchDeleteBtn;
    @FXML private Button refreshBtn;
    @FXML private Button createBtn;
    @FXML private StackPane detailContainer;
    @FXML private Label detailPlaceholder;

    private final ObservableList<TopicSummary> allTopics = FXCollections.observableArrayList();
    private FilteredList<TopicSummary> filteredTopics;
    private Cluster cluster;
    private final KafkaService kafkaService = KafkaService.getInstance();

    // 右侧详情视图，复用同一实例避免频繁重载
    private Node detailView;
    private TopicDetailController detailController;
    private String currentDetailTopic;

    // 勾选状态监听（挂载在 TopicSummary.selectedProperty 上）
    private final ChangeListener<Boolean> selectionListener = (obs, o, n) -> updateBatchDeleteState();

    @FXML
    public void initialize() {
        // 工具条按钮图标 + tooltip
        if (refreshBtn != null) {
            refreshBtn.setGraphic(IconFactory.icon("refresh", 14, "#606266"));
            refreshBtn.setTooltip(new Tooltip(I18n.t("btn.refresh")));
        }
        if (createBtn != null) {
            createBtn.setGraphic(IconFactory.icon("plus", 14, "white"));
            createBtn.setTooltip(new Tooltip(I18n.t("topics.create_tooltip")));
        }
        if (batchDeleteBtn != null) {
            batchDeleteBtn.setGraphic(IconFactory.icon("delete", 14, "white"));
            batchDeleteBtn.setTooltip(new Tooltip(I18n.t("topics.batch_delete")));
        }

        // 勾选列
        if (selectCol != null) {
            selectCol.setCellValueFactory(param -> param.getValue().selectedProperty());
            selectCol.setCellFactory(CheckBoxTableCell.forTableColumn(selectCol));
            selectCol.setEditable(true);
            // 表头全选
            CheckBox headerCheck = new CheckBox();
            headerCheck.setOnAction(e -> {
                boolean sel = headerCheck.isSelected();
                for (TopicSummary t : filteredTopics) t.setSelected(sel);
            });
            selectCol.setGraphic(headerCheck);
        }

        if (topicsTable != null) {
            topicsTable.setEditable(true);
        }

        // 数据列
        if (nameCol != null) nameCol.setCellValueFactory(new PropertyValueFactory<>("name"));
        if (partitionCol != null) partitionCol.setCellValueFactory(new PropertyValueFactory<>("partitions"));

        // 过滤
        filteredTopics = new FilteredList<>(allTopics);
        if (topicsTable != null) topicsTable.setItems(filteredTopics);

        if (searchField != null) {
            searchField.textProperty().addListener((obs, old, newVal) -> {
                String filter = newVal == null ? "" : newVal.trim().toLowerCase();
                if (filter.isEmpty()) {
                    filteredTopics.setPredicate(t -> true);
                } else {
                    filteredTopics.setPredicate(t -> t.getName().toLowerCase().contains(filter));
                }
                updateCountLabel();
            });
        }

        // 选中行 → 显示详情
        if (topicsTable != null) {
            topicsTable.getSelectionModel().selectedItemProperty().addListener((obs, old, newVal) -> {
                if (newVal != null) showDetail(newVal.getName());
            });
        }
    }

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
        clearDetail();
        if (cluster != null) {
            loadTopics();
        } else {
            allTopics.clear();
            updateCountLabel();
            updateBatchDeleteState();
        }
    }

    @FXML
    private void onRefresh() {
        loadTopics();
    }

    private void loadTopics() {
        if (cluster == null) return;

        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
        });

        new Thread(() -> {
            try {
                List<TopicSummary> topics = kafkaService.listTopics(cluster);
                Platform.runLater(() -> {
                    // 解绑旧监听
                    for (TopicSummary t : allTopics) t.selectedProperty().removeListener(selectionListener);

                    allTopics.clear();
                    allTopics.addAll(topics);

                    // 绑定监听
                    for (TopicSummary t : allTopics) t.selectedProperty().addListener(selectionListener);

                    updateCountLabel();
                    updateBatchDeleteState();
                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(I18n.t("common.done"));

                    // 若当前详情对应的 topic 还在列表里，重新选中它；否则清空
                    if (currentDetailTopic != null) {
                        TopicSummary match = allTopics.stream()
                            .filter(t -> currentDetailTopic.equals(t.getName()))
                            .findFirst().orElse(null);
                        if (match != null) {
                            topicsTable.getSelectionModel().select(match);
                        } else {
                            clearDetail();
                        }
                    }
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

    private void updateCountLabel() {
        if (countLabel != null) {
            int total = allTopics.size();
            int shown = filteredTopics != null ? filteredTopics.size() : total;
            if (total == shown) {
                countLabel.setText(MessageFormat.format(I18n.t("topics.count_all"), total));
            } else {
                countLabel.setText(MessageFormat.format(I18n.t("topics.count_filtered"), shown, total));
            }
        }
    }

    private void updateBatchDeleteState() {
        if (batchDeleteBtn == null) return;
        long count = allTopics.stream().filter(TopicSummary::isSelected).count();
        batchDeleteBtn.setDisable(count == 0);
        batchDeleteBtn.setTooltip(new Tooltip(count > 0
            ? MessageFormat.format(I18n.t("topics.batch_delete_with_count"), count)
            : I18n.t("topics.batch_delete")));
    }

    @FXML
    private void onCreateTopic() {
        if (cluster == null) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.select_first"));
            return;
        }

        Dialog<TopicCreateResult> dialog = new Dialog<>();
        dialog.setTitle(I18n.t("topics.create_title"));
        dialog.setHeaderText(I18n.t("topics.create_header"));

        TextField nameField = new TextField();
        nameField.setPromptText("my-topic");
        TextField partitionsField = new TextField("1");
        TextField replicationField = new TextField("1");

        javafx.scene.layout.GridPane grid = new javafx.scene.layout.GridPane();
        grid.setHgap(10);
        grid.setVgap(10);
        grid.setStyle("-fx-padding: 10;");
        grid.add(new Label(I18n.t("topics.name") + ":"), 0, 0);
        grid.add(nameField, 1, 0);
        grid.add(new Label(I18n.t("topics.partitions") + ":"), 0, 1);
        grid.add(partitionsField, 1, 1);
        grid.add(new Label(I18n.t("topics.replication") + ":"), 0, 2);
        grid.add(replicationField, 1, 2);

        dialog.getDialogPane().setContent(grid);

        ButtonType okBtn = new ButtonType(I18n.t("btn.create"), ButtonBar.ButtonData.OK_DONE);
        ButtonType cancelBtn = new ButtonType(I18n.t("btn.cancel"), ButtonBar.ButtonData.CANCEL_CLOSE);
        dialog.getDialogPane().getButtonTypes().addAll(okBtn, cancelBtn);

        dialog.setResultConverter(bt -> {
            if (bt == okBtn) {
                try {
                    return new TopicCreateResult(
                        nameField.getText().trim(),
                        Integer.parseInt(partitionsField.getText().trim()),
                        Short.parseShort(replicationField.getText().trim())
                    );
                } catch (NumberFormatException e) {
                    return null;
                }
            }
            return null;
        });

        dialog.showAndWait().ifPresent(result -> {
            if (result.name.isEmpty()) {
                showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("topics.warn_name"));
                return;
            }
            new Thread(() -> {
                String error = kafkaService.createTopic(cluster, result.name, result.partitions, result.replicationFactor);
                Platform.runLater(() -> {
                    if (error == null) {
                        showAlert(Alert.AlertType.INFORMATION, I18n.t("common.success"), I18n.t("topics.create_title") + " OK");
                        loadTopics();
                    } else {
                        showAlert(Alert.AlertType.ERROR, I18n.t("common.failed"), error);
                    }
                });
            }).start();
        });
    }

    @FXML
    private void onBatchDelete() {
        List<TopicSummary> targets = allTopics.stream()
            .filter(TopicSummary::isSelected)
            .collect(Collectors.toList());
        if (targets.isEmpty()) return;

        Alert alert = new Alert(Alert.AlertType.CONFIRMATION);
        alert.setTitle(I18n.t("topics.delete_confirm_title"));
        alert.setHeaderText(MessageFormat.format(I18n.t("topics.delete_confirm_header"), targets.size()));
        String preview = targets.stream().limit(10).map(TopicSummary::getName).collect(Collectors.joining("\n"));
        if (targets.size() > 10) preview += "\n... (" + (targets.size() - 10) + " more)";
        alert.setContentText(I18n.t("topics.delete_confirm_content") + "\n\n" + preview);

        alert.showAndWait().ifPresent(result -> {
            if (result != ButtonType.OK) return;
            Platform.runLater(() -> {
                if (loadingIndicator != null) loadingIndicator.setVisible(true);
                if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
            });
            new Thread(() -> {
                List<String> failures = new ArrayList<>();
                for (TopicSummary t : targets) {
                    String err = kafkaService.deleteTopic(cluster, t.getName());
                    if (err != null) failures.add(t.getName() + ": " + err);
                }
                Platform.runLater(() -> {
                    if (failures.isEmpty()) {
                        showAlert(Alert.AlertType.INFORMATION, I18n.t("common.success"),
                            MessageFormat.format(I18n.t("topics.deleted"), targets.size()));
                    } else {
                        showAlert(Alert.AlertType.ERROR, I18n.t("common.failed"),
                            MessageFormat.format(I18n.t("topics.delete_failed"), failures.size())
                                + ":\n" + String.join("\n", failures));
                    }
                    loadTopics();
                });
            }).start();
        });
    }

    /**
     * 在右侧内嵌区域显示 Topic 详情，复用同一个视图
     */
    private void showDetail(String topicName) {
        if (topicName == null || detailContainer == null) return;
        currentDetailTopic = topicName;
        try {
            if (detailView == null) {
                FXMLLoader loader = new FXMLLoader(getClass().getResource("/com/kafka/manager/fxml/TopicDetail.fxml"), I18n.bundle());
                detailView = loader.load();
                detailController = loader.getController();
            }
            if (detailContainer.getChildren().size() != 1 || detailContainer.getChildren().get(0) != detailView) {
                detailContainer.getChildren().setAll(detailView);
            }
            detailController.setCluster(cluster);
            detailController.setTopicName(topicName);
        } catch (Exception e) {
            e.printStackTrace();
            showAlert(Alert.AlertType.ERROR, I18n.t("common.error"), I18n.t("common.failed") + ": " + e.getMessage());
        }
    }

    private void clearDetail() {
        currentDetailTopic = null;
        if (detailContainer != null && detailPlaceholder != null) {
            detailContainer.getChildren().setAll(detailPlaceholder);
        }
    }

    private void showAlert(Alert.AlertType type, String title, String message) {
        Alert alert = new Alert(type);
        alert.setTitle(title);
        alert.setHeaderText(null);
        alert.setContentText(message);
        alert.showAndWait();
    }

    private static class TopicCreateResult {
        final String name;
        final int partitions;
        final short replicationFactor;

        TopicCreateResult(String name, int partitions, short replicationFactor) {
            this.name = name;
            this.partitions = partitions;
            this.replicationFactor = replicationFactor;
        }
    }
}
