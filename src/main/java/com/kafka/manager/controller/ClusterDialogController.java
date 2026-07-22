package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.util.I18n;
import javafx.beans.property.BooleanProperty;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.fxml.FXML;
import javafx.scene.control.*;
import javafx.scene.layout.HBox;
import javafx.scene.layout.VBox;
import javafx.stage.Stage;

import java.util.Date;
import java.util.UUID;

/**
 * 集群对话框控制器
 */
public class ClusterDialogController {
    @FXML private TextField clusterNameField;
    @FXML private TextField bootstrapHostField;
    @FXML private TextField bootstrapPortField;
    @FXML private CheckBox securityCheckBox;
    @FXML private VBox securityConfigBox;
    @FXML private ComboBox<String> protocolComboBox;
    @FXML private ComboBox<String> saslMechanismComboBox;
    @FXML private TextField usernameField;
    @FXML private TextField passwordField;
    @FXML private CheckBox clientIdCheckBox;
    @FXML private HBox clientIdBox;
    @FXML private TextField clientIdField;
    @FXML private TextField descriptionField;
    @FXML private Button testButton;
    @FXML private Button cancelButton;
    @FXML private Button saveButton;

    private Stage dialogStage;
    private boolean saved = false;
    private Cluster cluster;

    private final BooleanProperty testing = new SimpleBooleanProperty(false);

    @FXML
    public void initialize() {
        bootstrapPortField.setText("9092");

        // 初始化 Protocol 选项
        if (protocolComboBox != null) {
            protocolComboBox.getItems().addAll("SASL_PLAINTEXT", "SSL", "SASL_SSL");
            protocolComboBox.getSelectionModel().selectFirst();
        }

        // 初始化 SaslMechanism 选项
        if (saslMechanismComboBox != null) {
            saslMechanismComboBox.getItems().addAll("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");
            saslMechanismComboBox.getSelectionModel().selectFirst();
        }

        if (clientIdField != null) clientIdField.setText("kafka-manager");

        if (clientIdCheckBox != null) {
            clientIdCheckBox.selectedProperty().addListener((obs, old, newVal) -> {
                if (clientIdBox != null) {
                    clientIdBox.setVisible(newVal);
                    clientIdBox.setManaged(newVal);
                }
            });
        }

        if (testButton != null) testButton.disableProperty().bind(testing);
    }

    public void setDialogStage(Stage stage) {
        this.dialogStage = stage;
    }

    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
    }

    /**
     * 加载现有集群到表单（编辑模式）
     */
    public void loadCluster(Cluster cluster) {
        this.cluster = cluster;
        if (cluster == null) return;

        clusterNameField.setText(cluster.getName() != null ? cluster.getName() : "");
        bootstrapHostField.setText(cluster.getBootstrapHost() != null ? cluster.getBootstrapHost() : "");
        bootstrapPortField.setText(String.valueOf(cluster.getBootstrapPort()));
        securityCheckBox.setSelected(cluster.isUseSecurity());
        onSecurityChanged();

        if (cluster.isUseSecurity()) {
            if (protocolComboBox != null && cluster.getSecurityProtocol() != null) {
                protocolComboBox.getSelectionModel().select(cluster.getSecurityProtocol());
            }
            if (saslMechanismComboBox != null && cluster.getSaslMechanism() != null) {
                saslMechanismComboBox.getSelectionModel().select(cluster.getSaslMechanism());
            }
            if (usernameField != null) usernameField.setText(cluster.getSaslUsername() != null ? cluster.getSaslUsername() : "");
            if (passwordField != null) passwordField.setText(cluster.getSaslPassword() != null ? cluster.getSaslPassword() : "");
        }

        if (clientIdField != null && cluster.getClientId() != null) {
            clientIdField.setText(cluster.getClientId());
        }
        if (descriptionField != null && cluster.getDescription() != null) {
            descriptionField.setText(cluster.getDescription());
        }
    }

    public boolean isSaved() {
        return saved;
    }

    @FXML
    private void onSecurityChanged() {
        if (securityConfigBox != null) {
            securityConfigBox.setVisible(securityCheckBox.isSelected());
            securityConfigBox.setManaged(securityCheckBox.isSelected());
        }
    }

    @FXML
    private void onTestConnection() {
        // 先验证基本字段
        if (clusterNameField.getText().trim().isEmpty()) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.warn_name"));
            return;
        }
        if (bootstrapHostField.getText().trim().isEmpty()) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.warn_host"));
            return;
        }

        testing.set(true);
        new Thread(() -> {
            try {
                Cluster testCluster = buildCluster();
                String bootstrapServers = testCluster.getBootstrapServers();
                System.out.println("test connection: " + bootstrapServers);
                System.out.println("security protocol: " + testCluster.getSecurityProtocol());
                if (testCluster.isUseSecurity()) {
                    System.out.println("SASL mechanism: " + testCluster.getSaslMechanism());
                    System.out.println("username: " + testCluster.getSaslUsername());
                }

                KafkaService service = KafkaService.getInstance();
                String errorMsg = service.testConnectionDetail(testCluster);

                javafx.application.Platform.runLater(() -> {
                    if (errorMsg == null) {
                        showAlert(Alert.AlertType.INFORMATION, I18n.t("common.success"),
                            I18n.t("cluster.test_success") + "\n\n" + bootstrapServers);
                    } else {
                        showAlert(Alert.AlertType.ERROR, I18n.t("cluster.test_failed"),
                            I18n.t("cluster.test_failed") + ":\n\n" + errorMsg);
                    }
                    testing.set(false);
                });
            } catch (Exception e) {
                e.printStackTrace();
                javafx.application.Platform.runLater(() -> {
                    showAlert(Alert.AlertType.ERROR, I18n.t("common.error"), e.getMessage());
                    testing.set(false);
                });
            }
        }).start();
    }

    @FXML
    private void onCancel() {
        if (dialogStage != null) dialogStage.close();
    }

    @FXML
    private void onSave() {
        if (validateInput()) {
            saved = true;
            if (dialogStage != null) dialogStage.close();
        }
    }

    private boolean validateInput() {
        if (clusterNameField.getText().trim().isEmpty()) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.warn_name"));
            return false;
        }
        if (bootstrapHostField.getText().trim().isEmpty()) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.warn_host"));
            return false;
        }
        return true;
    }

    public Cluster getCluster() {
        return buildCluster();
    }

    private Cluster buildCluster() {
        Cluster cluster = new Cluster();
        cluster.setId(UUID.randomUUID().toString());
        cluster.setName(clusterNameField.getText().trim());
        cluster.setBootstrapHost(bootstrapHostField.getText().trim());
        cluster.setBootstrapPort(Integer.parseInt(bootstrapPortField.getText().trim()));
        cluster.setUseSecurity(securityCheckBox.isSelected());

        if (securityCheckBox.isSelected()) {
            cluster.setSecurityProtocol(protocolComboBox.getValue());
            cluster.setSaslMechanism(saslMechanismComboBox.getValue());
            cluster.setSaslUsername(usernameField.getText().trim());
            cluster.setSaslPassword(passwordField.getText());
        } else {
            cluster.setSecurityProtocol("PLAINTEXT");
        }

        cluster.setClientId(clientIdCheckBox.isSelected() ? clientIdField.getText().trim() : null);
        cluster.setDescription(descriptionField.getText().trim());
        cluster.setStatus("disconnected");
        cluster.setCreatedAt(new Date());
        cluster.setUpdatedAt(new Date());

        return cluster;
    }

    private void showAlert(Alert.AlertType type, String title, String message) {
        Alert alert = new Alert(type);
        alert.setTitle(title);
        alert.setHeaderText(null);
        alert.setContentText(message);
        alert.showAndWait();
    }
}
