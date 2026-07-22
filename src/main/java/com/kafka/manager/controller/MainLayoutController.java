package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.ui.IconFactory;
import com.kafka.manager.util.ClusterStorage;
import com.kafka.manager.util.I18n;
import com.kafka.manager.util.ThemeManager;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.fxml.FXML;
import javafx.fxml.FXMLLoader;
import javafx.scene.control.*;
import javafx.scene.layout.BorderPane;
import javafx.util.StringConverter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 主布局控制器
 */
public class MainLayoutController {
    @FXML private ComboBox<Cluster> clusterComboBox;
    @FXML private Button addClusterButton;
    @FXML private Button editClusterButton;
    @FXML private Button deleteClusterButton;

    @FXML private Button navDashboard;
    @FXML private Button navTopics;
    @FXML private Button navConsumerGroups;
    @FXML private Button navMessages;
    @FXML private Button navMonitoring;
    @FXML private Button navSettings;

    @FXML private BorderPane contentArea;

    private List<Button> navButtons = new ArrayList<>();
    private final Map<Button, String> navIconNames = new HashMap<>();
    private final ObservableList<Cluster> clusters = FXCollections.observableArrayList();
    private Cluster activeCluster;
    private String currentPage = "Dashboard.fxml";

    @FXML
    public void initialize() {
        navButtons.add(navDashboard);
        navButtons.add(navTopics);
        navButtons.add(navConsumerGroups);
        navButtons.add(navMessages);
        navButtons.add(navMonitoring);
        navButtons.add(navSettings);

        // 侧边栏图标
        navIconNames.put(navDashboard, "dashboard");
        navIconNames.put(navTopics, "topics");
        navIconNames.put(navConsumerGroups, "consumer-groups");
        navIconNames.put(navMessages, "messages");
        navIconNames.put(navMonitoring, "monitoring");
        navIconNames.put(navSettings, "settings");
        for (Button b : navButtons) {
            b.setGraphic(IconFactory.icon(navIconNames.get(b), 16, "#C9CDD4"));
        }

        // 集群操作按钮图标
        if (addClusterButton != null) addClusterButton.setGraphic(IconFactory.icon("plus", 12, "white"));
        if (editClusterButton != null) editClusterButton.setGraphic(IconFactory.icon("edit", 12, "#606266"));
        if (deleteClusterButton != null) deleteClusterButton.setGraphic(IconFactory.icon("delete", 12, "white"));

        // 加载持久化的集群
        List<Cluster> saved = ClusterStorage.loadAll();
        clusters.addAll(saved);

        for (Cluster c : saved) {
            KafkaService.getInstance().preconnect(c);
        }

        // 集群下拉框
        if (clusterComboBox != null) {
            clusterComboBox.setItems(clusters);
            clusterComboBox.setConverter(new StringConverter<Cluster>() {
                @Override
                public String toString(Cluster cluster) {
                    if (cluster == null) return "";
                    return cluster.getName() + " (" + cluster.getBootstrapHost() + ":" + cluster.getBootstrapPort() + ")";
                }

                @Override
                public Cluster fromString(String string) { return null; }
            });

            clusterComboBox.getSelectionModel().selectedItemProperty().addListener((obs, oldVal, newVal) -> {
                if (newVal != null && newVal != activeCluster) {
                    activeCluster = newVal;
                    System.out.println("switch cluster: " + newVal.getName());
                    loadPage(currentPage);
                }
            });

            // 默认选中第一个
            if (!clusters.isEmpty()) {
                clusterComboBox.getSelectionModel().selectFirst();
            }
        }

        // 默认选中 Dashboard
        selectNavButton(navDashboard);
        showDashboard();
    }

    private void selectNavButton(Button selected) {
        for (Button btn : navButtons) {
            btn.getStyleClass().remove("selected");
            String iconName = navIconNames.get(btn);
            if (iconName != null) {
                btn.setGraphic(IconFactory.icon(iconName, 16, "#C9CDD4"));
            }
        }
        selected.getStyleClass().add("selected");
        String iconName = navIconNames.get(selected);
        if (iconName != null) {
            selected.setGraphic(IconFactory.icon(iconName, 16, "white"));
        }
    }

    @FXML private void onNavDashboard() { selectNavButton(navDashboard); showDashboard(); }
    @FXML private void onNavTopics() { selectNavButton(navTopics); showTopics(); }
    @FXML private void onNavConsumerGroups() { selectNavButton(navConsumerGroups); showConsumerGroups(); }
    @FXML private void onNavMessages() { selectNavButton(navMessages); showMessages(); }
    @FXML private void onNavMonitoring() { selectNavButton(navMonitoring); showMonitoring(); }
    @FXML private void onNavSettings() { selectNavButton(navSettings); showSettings(); }

    @FXML
    private void onAddCluster() {
        showClusterDialog(null);
    }

    @FXML
    private void onEditCluster() {
        Cluster selected = clusterComboBox.getSelectionModel().getSelectedItem();
        if (selected == null) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.select_first"));
            return;
        }
        showClusterDialog(selected);
    }

    @FXML
    private void onDeleteCluster() {
        Cluster selected = clusterComboBox.getSelectionModel().getSelectedItem();
        if (selected == null) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.select_first"));
            return;
        }

        Alert alert = new Alert(Alert.AlertType.CONFIRMATION);
        alert.setTitle(I18n.t("cluster.confirm_delete_title"));
        alert.setHeaderText(I18n.t("cluster.confirm_delete_header") + ": " + selected.getName());
        alert.setContentText(I18n.t("cluster.confirm_delete"));
        alert.showAndWait().ifPresent(result -> {
            if (result == ButtonType.OK) {
                clusters.remove(selected);
                ClusterStorage.saveAll(new ArrayList<>(clusters));
                if (!clusters.isEmpty()) {
                    clusterComboBox.getSelectionModel().selectFirst();
                } else {
                    activeCluster = null;
                    loadPage(currentPage);
                }
            }
        });
    }

    private void loadPage(String fxmlFile) {
        currentPage = fxmlFile;
        try {
            FXMLLoader loader = new FXMLLoader(getClass().getResource(
                "/com/kafka/manager/fxml/" + fxmlFile), I18n.bundle());
            BorderPane page = loader.load();

            Object controller = loader.getController();
            if (controller instanceof ClusterAware) {
                ((ClusterAware) controller).setCluster(activeCluster);
            }

            contentArea.setCenter(page);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void showDashboard() { loadPage("Dashboard.fxml"); }
    private void showTopics() { loadPage("Topics.fxml"); }
    private void showConsumerGroups() { loadPage("ConsumerGroups.fxml"); }
    private void showMessages() { loadPage("Messages.fxml"); }
    private void showMonitoring() { loadPage("Monitoring.fxml"); }
    private void showSettings() { loadPage("Settings.fxml"); }

    private void showClusterDialog(Cluster editCluster) {
        try {
            FXMLLoader loader = new FXMLLoader(getClass().getResource(
                "/com/kafka/manager/fxml/ClusterDialog.fxml"), I18n.bundle());
            BorderPane page = loader.load();

            javafx.stage.Stage dialogStage = new javafx.stage.Stage();
            dialogStage.setTitle(editCluster == null ? I18n.t("cluster.add") : I18n.t("cluster.edit"));
            javafx.scene.Scene scene = new javafx.scene.Scene(page, 600, 550);
            // 让对话框继承主题（浅/深）
            ThemeManager.register(scene);
            dialogStage.setScene(scene);
            dialogStage.initModality(javafx.stage.Modality.WINDOW_MODAL);
            com.kafka.manager.MainApp.applyIcons(dialogStage);

            ClusterDialogController controller = loader.getController();
            controller.setDialogStage(dialogStage);
            if (editCluster != null) {
                controller.loadCluster(editCluster);
            }

            dialogStage.showAndWait();

            if (controller.isSaved()) {
                Cluster newCluster = controller.getCluster();
                if (editCluster != null) {
                    // 编辑：替换
                    int idx = clusters.indexOf(editCluster);
                    if (idx >= 0) {
                        newCluster.setId(editCluster.getId());
                        clusters.set(idx, newCluster);
                        clusterComboBox.getSelectionModel().select(newCluster);
                        activeCluster = newCluster;
                        loadPage(currentPage);
                    }
                } else {
                    // 新建
                    clusters.add(newCluster);
                    clusterComboBox.getSelectionModel().select(newCluster);
                }
                // 持久化
                ClusterStorage.saveAll(new ArrayList<>(clusters));
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void showAlert(Alert.AlertType type, String title, String message) {
        Alert alert = new Alert(type);
        alert.setTitle(title);
        alert.setHeaderText(null);
        alert.setContentText(message);
        alert.showAndWait();
    }
}
