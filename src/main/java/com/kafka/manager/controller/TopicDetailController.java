package com.kafka.manager.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;

import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;

/**
 * Topic Detail 页面控制器：Messages Tab 与主 Messages 页面工具条保持一致
 */
public class TopicDetailController implements ClusterAware {
    @FXML private Label topicNameLabel;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;

    // Messages 工具条
    @FXML private ComboBox<String> partitionComboBox;
    @FXML private ComboBox<Integer> limitComboBox;
    @FXML private ToggleGroup startModeGroup;
    @FXML private ToggleButton modeEarliestBtn;
    @FXML private ToggleButton modeNewestBtn;
    @FXML private ToggleButton modeTimeBtn;
    @FXML private ToggleButton modeOffsetBtn;
    @FXML private Label timeValueLabel;
    @FXML private Label offsetValueLabel;
    @FXML private Label filterInfoLabel;

    // 消息表格
    @FXML private TableView<KafkaMessage> messagesTable;
    @FXML private TableColumn<KafkaMessage, ?> colPartition;
    @FXML private TableColumn<KafkaMessage, ?> colOffset;
    @FXML private TableColumn<KafkaMessage, ?> colKey;

    // 详情面板
    @FXML private ToggleGroup formatGroup;
    @FXML private ToggleButton fmtRawBtn;
    @FXML private ToggleButton fmtJsonBtn;
    @FXML private ToggleButton fmtXmlBtn;
    @FXML private ToggleButton fmtHexBtn;
    @FXML private ToggleButton fmtBase64Btn;
    @FXML private Button wrapBtn;
    @FXML private Label detailMetaLabel;
    @FXML private TextArea detailArea;

    // 分区 / 配置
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
    private KafkaMessage currentMessage;
    private final KafkaService kafkaService = KafkaService.getInstance();
    private final ObjectMapper jsonMapper = new ObjectMapper();

    private enum StartMode { EARLIEST, NEWEST, TIME, OFFSET }
    private StartMode startMode = StartMode.EARLIEST;
    private long pickedTimestamp = -1;
    private long pickedOffset = -1;

    @FXML
    public void initialize() {
        // limitComboBox
        if (limitComboBox != null) {
            limitComboBox.setItems(FXCollections.observableArrayList(50, 100, 200, 500, 1000));
            limitComboBox.getSelectionModel().select(Integer.valueOf(100));
        }

        // 起始模式 ToggleGroup 保证至少一项选中
        if (startModeGroup != null) {
            startModeGroup.selectedToggleProperty().addListener((obs, old, sel) -> {
                if (sel == null && old != null) old.setSelected(true);
            });
        }
        // 格式 ToggleGroup 保证至少一项选中
        if (formatGroup != null) {
            formatGroup.selectedToggleProperty().addListener((obs, old, sel) -> {
                if (sel == null && old != null) old.setSelected(true);
            });
        }

        // 消息表格
        if (messagesTable != null) {
            if (colPartition != null) colPartition.setCellValueFactory(new PropertyValueFactory<>("partition"));
            if (colOffset != null) colOffset.setCellValueFactory(new PropertyValueFactory<>("offset"));
            if (colKey != null) colKey.setCellValueFactory(new PropertyValueFactory<>("key"));
            messagesTable.setItems(messages);

            messagesTable.getSelectionModel().selectedItemProperty().addListener((obs, old, sel) -> {
                currentMessage = sel;
                renderDetail();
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

        updateFilterInfo();
        renderDetail();
    }

    public void setTopicName(String topicName) {
        this.topicName = topicName;
        if (topicNameLabel != null) topicNameLabel.setText("Topic: " + topicName);
        // 切换 topic 时清空消息与详情
        messages.clear();
        currentMessage = null;
        renderDetail();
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

                            partitionComboBox.getItems().clear();
                            partitionComboBox.getItems().add(I18n.t("messages.partition_all"));
                            for (PartitionDetail pd : details.getPartitionDetails()) {
                                partitionComboBox.getItems().add(String.valueOf(pd.getPartition()));
                            }
                            if (!partitionComboBox.getItems().isEmpty()) {
                                partitionComboBox.getSelectionModel().selectFirst();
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

    // =========== 起始模式切换 ===========

    @FXML
    private void onModeChanged() {
        Toggle t = startModeGroup == null ? null : startModeGroup.getSelectedToggle();
        if (t == modeEarliestBtn) startMode = StartMode.EARLIEST;
        else if (t == modeNewestBtn) startMode = StartMode.NEWEST;
        else if (t == modeTimeBtn) startMode = StartMode.TIME;
        else if (t == modeOffsetBtn) startMode = StartMode.OFFSET;
        updateFilterInfo();
    }

    @FXML
    private void onPickTime() {
        long initMs = pickedTimestamp > 0 ? pickedTimestamp : System.currentTimeMillis();
        java.time.ZonedDateTime init = java.time.Instant.ofEpochMilli(initMs)
            .atZone(java.time.ZoneId.systemDefault());

        Dialog<java.time.LocalDateTime> dialog = new Dialog<>();
        dialog.setTitle(I18n.t("messages.time_dialog_title"));
        dialog.setHeaderText(I18n.t("messages.time_dialog_header"));

        DatePicker datePicker = new DatePicker(init.toLocalDate());
        TextField timeField = new TextField(String.format("%02d:%02d:%02d",
            init.getHour(), init.getMinute(), init.getSecond()));
        timeField.setPromptText("HH:mm:ss");
        timeField.setPrefColumnCount(10);

        javafx.scene.layout.GridPane grid = new javafx.scene.layout.GridPane();
        grid.setHgap(10); grid.setVgap(10); grid.setStyle("-fx-padding: 10;");
        grid.add(new Label(I18n.t("messages.time_dialog_date")), 0, 0);
        grid.add(datePicker, 1, 0);
        grid.add(new Label(I18n.t("messages.time_dialog_time")), 0, 1);
        grid.add(timeField, 1, 1);
        Label hint = new Label(I18n.t("messages.time_dialog_hint"));
        hint.setStyle("-fx-text-fill: #909399; -fx-font-size: 11px;");
        grid.add(hint, 0, 2, 2, 1);

        dialog.getDialogPane().setContent(grid);
        ButtonType okBt = new ButtonType(I18n.t("btn.confirm"), ButtonBar.ButtonData.OK_DONE);
        ButtonType cancelBt = new ButtonType(I18n.t("btn.cancel"), ButtonBar.ButtonData.CANCEL_CLOSE);
        dialog.getDialogPane().getButtonTypes().addAll(okBt, cancelBt);
        dialog.setResultConverter(bt -> {
            if (bt != okBt) return null;
            try {
                String[] hms = timeField.getText().trim().split(":");
                int h = Integer.parseInt(hms[0]);
                int m = hms.length > 1 ? Integer.parseInt(hms[1]) : 0;
                int s = hms.length > 2 ? Integer.parseInt(hms[2]) : 0;
                return java.time.LocalDateTime.of(datePicker.getValue(), java.time.LocalTime.of(h, m, s));
            } catch (Exception e) {
                return null;
            }
        });

        java.util.Optional<java.time.LocalDateTime> res = dialog.showAndWait();
        if (res.isEmpty() || res.get() == null) {
            if (res.isPresent() && res.get() == null) {
                showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("messages.warn_time_format"));
            }
            revertPickToggle();
            return;
        }
        java.time.LocalDateTime ldt = res.get();
        pickedTimestamp = ldt.atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli();
        startMode = StartMode.TIME;
        updateFilterInfo();
    }

    @FXML
    private void onPickOffset() {
        TextInputDialog dialog = new TextInputDialog(pickedOffset >= 0 ? String.valueOf(pickedOffset) : "0");
        dialog.setTitle(I18n.t("messages.offset_dialog_title"));
        dialog.setHeaderText(I18n.t("messages.offset_dialog_header"));
        dialog.setContentText(I18n.t("messages.offset_dialog_content"));

        java.util.Optional<String> res = dialog.showAndWait();
        if (res.isEmpty()) {
            revertPickToggle();
            return;
        }
        try {
            long off = Long.parseLong(res.get().trim());
            if (off < 0) throw new NumberFormatException();
            pickedOffset = off;
            startMode = StartMode.OFFSET;
            updateFilterInfo();
        } catch (NumberFormatException e) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("messages.warn_offset_format"));
            revertPickToggle();
        }
    }

    private void revertPickToggle() {
        if (startModeGroup == null) return;
        ToggleButton target = switch (startMode) {
            case EARLIEST -> modeEarliestBtn;
            case NEWEST   -> modeNewestBtn;
            case TIME     -> modeTimeBtn;
            case OFFSET   -> modeOffsetBtn;
        };
        if (target != null) target.setSelected(true);
    }

    private void updateFilterInfo() {
        if (timeValueLabel != null) {
            if (pickedTimestamp > 0) {
                String ts = java.time.Instant.ofEpochMilli(pickedTimestamp)
                    .atZone(java.time.ZoneId.systemDefault())
                    .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                timeValueLabel.setText(ts);
            } else {
                timeValueLabel.setText("");
            }
        }
        if (offsetValueLabel != null) {
            offsetValueLabel.setText(pickedOffset >= 0 ? String.valueOf(pickedOffset) : "");
        }

        if (filterInfoLabel == null) return;
        String info;
        switch (startMode) {
            case EARLIEST: info = I18n.t("messages.mode_earliest_info"); break;
            case NEWEST:   info = I18n.t("messages.mode_newest_info"); break;
            case TIME:
                if (pickedTimestamp > 0) {
                    String ts = java.time.Instant.ofEpochMilli(pickedTimestamp)
                        .atZone(java.time.ZoneId.systemDefault())
                        .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                    info = MessageFormat.format(I18n.t("messages.mode_time_info"), ts);
                } else {
                    info = I18n.t("messages.mode_time_none");
                }
                break;
            case OFFSET:
                info = pickedOffset >= 0
                    ? MessageFormat.format(I18n.t("messages.mode_offset_info"), pickedOffset)
                    : I18n.t("messages.mode_offset_none");
                break;
            default: info = "";
        }
        filterInfoLabel.setText(info);
    }

    /** 返回选中的分区号；null 表示"全部" */
    private Integer selectedPartition() {
        String sel = partitionComboBox == null ? null : partitionComboBox.getValue();
        if (sel == null || sel.equals(I18n.t("messages.partition_all"))) return null;
        try { return Integer.parseInt(sel); } catch (NumberFormatException e) { return null; }
    }

    /** 按 startMode 与分区解析真正的起始 offset；-1 表示未匹配 */
    private long resolveStartOffset(int partition, int limit) {
        switch (startMode) {
            case EARLIEST: {
                if (topicDetails != null && topicDetails.getPartitionDetails() != null) {
                    for (PartitionDetail pd : topicDetails.getPartitionDetails()) {
                        if (pd.getPartition() == partition) return pd.getOffsetMin();
                    }
                }
                long[] r = kafkaService.getPartitionOffsetRange(cluster, topicName, partition);
                return r[0];
            }
            case NEWEST: {
                long min, max;
                if (topicDetails != null && topicDetails.getPartitionDetails() != null) {
                    PartitionDetail pd = topicDetails.getPartitionDetails().stream()
                        .filter(p -> p.getPartition() == partition).findFirst().orElse(null);
                    if (pd != null) { min = pd.getOffsetMin(); max = pd.getOffsetMax(); }
                    else { long[] r = kafkaService.getPartitionOffsetRange(cluster, topicName, partition); min = r[0]; max = r[1]; }
                } else {
                    long[] r = kafkaService.getPartitionOffsetRange(cluster, topicName, partition);
                    min = r[0]; max = r[1];
                }
                return Math.max(min, max - limit);
            }
            case TIME:
                if (pickedTimestamp <= 0) return -1;
                return kafkaService.getOffsetForTimestamp(cluster, topicName, partition, pickedTimestamp);
            case OFFSET:
                return pickedOffset;
            default:
                return 0;
        }
    }

    @FXML
    private void onLoadMessages() {
        if (cluster == null || topicName == null || topicDetails == null) return;

        Integer partition = selectedPartition();
        Integer limit = limitComboBox.getValue();
        if (limit == null) return;

        if (startMode == StartMode.TIME && pickedTimestamp <= 0) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("messages.warn_pick_time"));
            return;
        }
        if (startMode == StartMode.OFFSET && pickedOffset < 0) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("messages.warn_pick_offset"));
            return;
        }

        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("messages.status_loading"));
        });

        final Integer partitionFinal = partition;
        final int limitFinal = limit;

        new Thread(() -> {
            try {
                List<KafkaMessage> merged = new ArrayList<>();
                long displayOffset = -1;

                if (partitionFinal != null) {
                    long offset = resolveStartOffset(partitionFinal, limitFinal);
                    if (offset < 0) {
                        Platform.runLater(() -> {
                            if (loadingIndicator != null) loadingIndicator.setVisible(false);
                            if (statusLabel != null) statusLabel.setText(I18n.t("messages.status_no_match"));
                            messages.clear();
                        });
                        return;
                    }
                    displayOffset = offset;
                    merged.addAll(kafkaService.consumeMessages(cluster, topicName, partitionFinal, offset, limitFinal));
                } else {
                    List<PartitionDetail> pds = topicDetails.getPartitionDetails();
                    if (pds == null || pds.isEmpty()) {
                        Platform.runLater(() -> {
                            if (loadingIndicator != null) loadingIndicator.setVisible(false);
                            if (statusLabel != null) statusLabel.setText(I18n.t("messages.status_no_match"));
                        });
                        return;
                    }
                    int pn = pds.size();
                    int perPart = Math.max(1, (limitFinal + pn - 1) / pn);
                    for (PartitionDetail pd : pds) {
                        long start = resolveStartOffset(pd.getPartition(), perPart);
                        if (start < 0) continue;
                        merged.addAll(kafkaService.consumeMessages(cluster, topicName, pd.getPartition(), start, perPart));
                    }
                    merged.sort(Comparator.comparingInt(KafkaMessage::getPartition)
                        .thenComparingLong(KafkaMessage::getOffset));
                    if (merged.size() > limitFinal) merged = merged.subList(0, limitFinal);
                }

                final List<KafkaMessage> result = merged;
                final long shown = displayOffset;
                Platform.runLater(() -> {
                    messages.clear();
                    messages.addAll(result);
                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(
                        MessageFormat.format(I18n.t("messages.status_loaded"),
                            String.valueOf(result.size()), shown >= 0 ? String.valueOf(shown) : "-"));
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

    // =========== 右侧详情渲染 ===========

    @FXML
    private void onFormatChanged() {
        renderDetail();
    }

    @FXML
    private void onToggleWrap() {
        if (detailArea == null) return;
        boolean wrap = !detailArea.isWrapText();
        detailArea.setWrapText(wrap);
        if (wrapBtn != null) wrapBtn.setText(wrap ? I18n.t("messages.nowrap") : I18n.t("messages.wrap"));
    }

    @FXML
    private void onCopyDetail() {
        if (detailArea == null) return;
        String text = detailArea.getText();
        if (text == null || text.isEmpty()) return;
        ClipboardContent content = new ClipboardContent();
        content.putString(text);
        Clipboard.getSystemClipboard().setContent(content);
        if (statusLabel != null) statusLabel.setText(I18n.t("messages.copied"));
    }

    private void renderDetail() {
        if (detailArea == null) return;
        if (currentMessage == null) {
            detailArea.clear();
            if (detailMetaLabel != null) detailMetaLabel.setText(I18n.t("messages.detail_meta_empty"));
            return;
        }
        if (detailMetaLabel != null) {
            detailMetaLabel.setText(MessageFormat.format(I18n.t("messages.detail_meta"),
                String.valueOf(currentMessage.getPartition()),
                String.valueOf(currentMessage.getOffset()),
                currentMessage.getKey() == null ? "(null)" : currentMessage.getKey(),
                String.valueOf(currentMessage.getSize())));
        }

        String value = currentMessage.getValue();
        String format = selectedFormat();
        detailArea.setText(convert(value, format));
        detailArea.positionCaret(0);
    }

    private String selectedFormat() {
        if (formatGroup == null || formatGroup.getSelectedToggle() == null) return "RAW";
        Toggle t = formatGroup.getSelectedToggle();
        if (t == fmtJsonBtn) return "JSON";
        if (t == fmtXmlBtn) return "XML";
        if (t == fmtHexBtn) return "HEX";
        if (t == fmtBase64Btn) return "BASE64";
        return "RAW";
    }

    private String convert(String value, String format) {
        if (value == null) return "";
        try {
            switch (format) {
                case "JSON":   return formatJson(value);
                case "XML":    return formatXml(value);
                case "HEX":    return toHex(value);
                case "BASE64": return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
                case "RAW":
                default:       return value;
            }
        } catch (Exception e) {
            return "[" + format + " " + I18n.t("common.failed") + ": " + e.getMessage() + "]\n\n" + value;
        }
    }

    private String formatJson(String value) throws Exception {
        Object json = jsonMapper.readValue(value, Object.class);
        return jsonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(json);
    }

    private String formatXml(String value) throws Exception {
        javax.xml.parsers.DocumentBuilderFactory dbf = javax.xml.parsers.DocumentBuilderFactory.newInstance();
        dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        org.w3c.dom.Document doc = dbf.newDocumentBuilder()
            .parse(new org.xml.sax.InputSource(new StringReader(value)));

        Transformer tf = TransformerFactory.newInstance().newTransformer();
        tf.setOutputProperty(OutputKeys.INDENT, "yes");
        tf.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "no");
        tf.setOutputProperty("{http://xml.apache.org/xslt}indent-amount", "2");
        StringWriter sw = new StringWriter();
        tf.transform(new DOMSource(doc), new StreamResult(sw));
        return sw.toString();
    }

    private String toHex(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder(bytes.length * 4);
        for (int i = 0; i < bytes.length; i += 16) {
            sb.append(String.format("%08x  ", i));
            StringBuilder ascii = new StringBuilder();
            for (int j = 0; j < 16; j++) {
                if (i + j < bytes.length) {
                    byte b = bytes[i + j];
                    sb.append(String.format("%02x ", b & 0xff));
                    ascii.append((b >= 0x20 && b < 0x7f) ? (char) b : '.');
                } else {
                    sb.append("   ");
                }
                if (j == 7) sb.append(' ');
            }
            sb.append(' ').append(ascii).append('\n');
        }
        return sb.toString();
    }

    private void showAlert(Alert.AlertType type, String title, String message) {
        Alert alert = new Alert(type);
        alert.setTitle(title);
        alert.setHeaderText(null);
        alert.setContentText(message);
        alert.showAndWait();
    }
}
