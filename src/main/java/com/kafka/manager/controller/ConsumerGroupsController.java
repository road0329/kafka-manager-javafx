package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.model.ConsumerGroup;
import com.kafka.manager.model.ConsumerGroupDetails;
import com.kafka.manager.model.ConsumerMember;
import com.kafka.manager.model.PartitionOffsetDetail;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.ui.IconFactory;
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
 * 消费者组页面控制器
 */
public class ConsumerGroupsController implements ClusterAware {
    @FXML private TextField searchField;
    @FXML private TableView<ConsumerGroup> groupsTable;
    @FXML private Label totalGroupsLabel;
    @FXML private Label activeGroupsLabel;
    @FXML private Label totalLagLabel;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;
    @FXML private Button refreshBtn;

    @FXML private Label detailGroupIdLabel;
    @FXML private Label detailStateLabel;
    @FXML private Label detailProtocolLabel;
    @FXML private Label detailCoordinatorLabel;
    @FXML private Label detailMembersLabel;
    @FXML private Label detailPartitionsLabel;
    @FXML private Label detailLagLabel;

    @FXML private TableView<ConsumerMember> membersTable;
    @FXML private TableView<PartitionOffsetDetail> offsetsTable;

    private final ObservableList<ConsumerGroup> allGroups = FXCollections.observableArrayList();
    private FilteredList<ConsumerGroup> filteredGroups;
    private final ObservableList<ConsumerMember> members = FXCollections.observableArrayList();
    private final ObservableList<PartitionOffsetDetail> offsets = FXCollections.observableArrayList();

    private Cluster cluster;
    private ConsumerGroup selectedGroup;
    private final KafkaService kafkaService = KafkaService.getInstance();

    @FXML
    public void initialize() {
        if (refreshBtn != null) refreshBtn.setGraphic(IconFactory.icon("refresh", 12, "#606266"));

        // 消费者组列表
        if (groupsTable != null && groupsTable.getColumns().size() >= 4) {
            groupsTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("groupId"));
            groupsTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("state"));
            groupsTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("members"));
            groupsTable.getColumns().get(3).setCellValueFactory(new PropertyValueFactory<>("totalLag"));

            filteredGroups = new FilteredList<>(allGroups);
            groupsTable.setItems(filteredGroups);

            groupsTable.getSelectionModel().selectedItemProperty().addListener((obs, oldSel, newSel) -> {
                if (newSel != null) {
                    selectedGroup = newSel;
                    loadGroupDetails(newSel.getGroupId());
                }
            });
        }

        // Members 表格
        if (membersTable != null && membersTable.getColumns().size() >= 4) {
            membersTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("memberId"));
            membersTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("clientId"));
            membersTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("host"));
            membersTable.getColumns().get(3).setCellValueFactory(new PropertyValueFactory<>("assignedPartitions"));
            membersTable.setItems(members);
        }

        // Offsets 表格
        if (offsetsTable != null && offsetsTable.getColumns().size() >= 8) {
            offsetsTable.getColumns().get(0).setCellValueFactory(new PropertyValueFactory<>("topic"));
            offsetsTable.getColumns().get(1).setCellValueFactory(new PropertyValueFactory<>("partition"));
            offsetsTable.getColumns().get(2).setCellValueFactory(new PropertyValueFactory<>("offsetStart"));
            offsetsTable.getColumns().get(3).setCellValueFactory(new PropertyValueFactory<>("offsetEnd"));
            offsetsTable.getColumns().get(4).setCellValueFactory(new PropertyValueFactory<>("offset"));
            offsetsTable.getColumns().get(5).setCellValueFactory(new PropertyValueFactory<>("lag"));
            offsetsTable.getColumns().get(6).setCellValueFactory(new PropertyValueFactory<>("host"));
            offsetsTable.getColumns().get(7).setCellValueFactory(new PropertyValueFactory<>("clientId"));
            offsetsTable.setItems(offsets);
        }

        // 搜索
        if (searchField != null) {
            searchField.textProperty().addListener((obs, old, newVal) -> {
                String filter = newVal == null ? "" : newVal.trim().toLowerCase();
                if (filter.isEmpty()) {
                    filteredGroups.setPredicate(g -> true);
                } else {
                    filteredGroups.setPredicate(g -> g.getGroupId().toLowerCase().contains(filter));
                }
            });
        }
    }

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
        if (cluster != null) {
            loadGroups();
        } else {
            allGroups.clear();
            members.clear();
            offsets.clear();
            resetDetails();
        }
    }

    @FXML
    private void onRefresh() {
        loadGroups();
    }

    private void loadGroups() {
        if (cluster == null) return;

        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
        });

        new Thread(() -> {
            try {
                List<ConsumerGroup> result = kafkaService.listConsumerGroups(cluster);
                Platform.runLater(() -> {
                    allGroups.clear();
                    allGroups.addAll(result);
                    updateStatistics();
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

    private void updateStatistics() {
        int total = allGroups.size();
        long active = allGroups.stream().filter(g -> "STABLE".equalsIgnoreCase(g.getState())).count();
        long totalLag = allGroups.stream().mapToLong(ConsumerGroup::getTotalLag).sum();

        if (totalGroupsLabel != null) totalGroupsLabel.setText(String.valueOf(total));
        if (activeGroupsLabel != null) activeGroupsLabel.setText(String.valueOf(active));
        if (totalLagLabel != null) totalLagLabel.setText(String.valueOf(totalLag));
    }

    private void loadGroupDetails(String groupId) {
        if (cluster == null || groupId == null) return;

        Platform.runLater(() -> {
            if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
        });

        new Thread(() -> {
            try {
                ConsumerGroupDetails details = kafkaService.getConsumerGroupDetails(cluster, groupId);
                Platform.runLater(() -> {
                    if (details != null) {
                        if (detailGroupIdLabel != null) detailGroupIdLabel.setText(details.getGroupId());
                        if (detailStateLabel != null) detailStateLabel.setText(details.getState());
                        if (detailProtocolLabel != null) detailProtocolLabel.setText(details.getProtocolType());
                        if (detailCoordinatorLabel != null) detailCoordinatorLabel.setText("Broker " + details.getCoordinator());

                        List<ConsumerMember> memberList = details.getMembers();
                        List<PartitionOffsetDetail> offsetList = details.getOffsets();

                        if (detailMembersLabel != null) {
                            detailMembersLabel.setText(String.valueOf(memberList != null ? memberList.size() : 0));
                        }
                        if (detailPartitionsLabel != null) {
                            detailPartitionsLabel.setText(String.valueOf(offsetList != null ? offsetList.size() : 0));
                        }

                        long totalLag = 0;
                        if (offsetList != null) {
                            for (PartitionOffsetDetail pod : offsetList) totalLag += pod.getLag();
                        }
                        if (detailLagLabel != null) detailLagLabel.setText(String.valueOf(totalLag));

                        members.clear();
                        if (memberList != null) members.addAll(memberList);

                        offsets.clear();
                        if (offsetList != null) offsets.addAll(offsetList);
                    }
                    if (statusLabel != null) statusLabel.setText(I18n.t("common.done"));
                });
            } catch (Exception e) {
                e.printStackTrace();
                Platform.runLater(() -> {
                    if (statusLabel != null) statusLabel.setText(I18n.t("common.failed") + ": " + e.getMessage());
                });
            }
        }).start();
    }

    private void resetDetails() {
        if (detailGroupIdLabel != null) detailGroupIdLabel.setText("-");
        if (detailStateLabel != null) detailStateLabel.setText("-");
        if (detailProtocolLabel != null) detailProtocolLabel.setText("-");
        if (detailCoordinatorLabel != null) detailCoordinatorLabel.setText("-");
        if (detailMembersLabel != null) detailMembersLabel.setText("-");
        if (detailPartitionsLabel != null) detailPartitionsLabel.setText("-");
        if (detailLagLabel != null) detailLagLabel.setText("-");
    }
}
