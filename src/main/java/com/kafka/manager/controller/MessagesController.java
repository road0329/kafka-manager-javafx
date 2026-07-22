package com.kafka.manager.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.manager.model.Cluster;
import com.kafka.manager.model.KafkaMessage;
import com.kafka.manager.model.PartitionDetail;
import com.kafka.manager.model.TopicDetails;
import com.kafka.manager.model.TopicSummary;
import com.kafka.manager.service.KafkaService;
import com.kafka.manager.ui.IconFactory;
import com.kafka.manager.util.I18n;
import javafx.application.Platform;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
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
import java.util.Base64;
import java.util.List;
import java.util.Timer;
import java.util.TimerTask;

/**
 * 消息浏览器控制器
 */
public class MessagesController implements ClusterAware {
    @FXML private ComboBox<String> topicComboBox;
    @FXML private ComboBox<String> partitionComboBox;
    @FXML private ComboBox<Integer> limitComboBox;
    @FXML private ToggleButton autoRefreshButton;
    @FXML private TableView<KafkaMessage> messagesTable;
    @FXML private TableColumn<KafkaMessage, ?> colOffset;
    @FXML private TableColumn<KafkaMessage, ?> colPartition;
    @FXML private TableColumn<KafkaMessage, ?> colKey;
    @FXML private Label statusLabel;
    @FXML private ProgressIndicator loadingIndicator;

    // 起始模式
    @FXML private ToggleGroup startModeGroup;
    @FXML private ToggleButton modeEarliestBtn;
    @FXML private ToggleButton modeNewestBtn;
    @FXML private ToggleButton modeTimeBtn;
    @FXML private ToggleButton modeOffsetBtn;
    @FXML private Label timeValueLabel;
    @FXML private Label offsetValueLabel;
    @FXML private Label filterInfoLabel;

    // 详情面板
    @FXML private ToggleGroup formatGroup;
    @FXML private ToggleButton fmtRawBtn;
    @FXML private ToggleButton fmtJsonBtn;
    @FXML private ToggleButton fmtXmlBtn;
    @FXML private ToggleButton fmtHexBtn;
    @FXML private ToggleButton fmtBase64Btn;
    @FXML private Button wrapBtn;
    @FXML private Button loadBtn;
    @FXML private Button sendBtn;
    @FXML private Label detailMetaLabel;
    @FXML private TextArea detailArea;

    @FXML private ComboBox<String> sendTopicComboBox;
    @FXML private TextField sendPartitionField;
    @FXML private TextField sendKeyField;
    @FXML private TextArea sendMessageArea;

    private final ObservableList<KafkaMessage> messages = FXCollections.observableArrayList();
    private final ObservableList<String> topics = FXCollections.observableArrayList();

    private Cluster cluster;
    private TopicDetails currentTopicDetails;
    private boolean autoRefresh = false;
    private Timer autoRefreshTimer;
    private KafkaMessage currentMessage;
    private final KafkaService kafkaService = KafkaService.getInstance();
    private final ObjectMapper jsonMapper = new ObjectMapper();

    // 起始模式：EARLIEST / NEWEST / TIME / OFFSET
    private enum StartMode { EARLIEST, NEWEST, TIME, OFFSET }
    private StartMode startMode = StartMode.EARLIEST;
    private long pickedTimestamp = -1;   // 用户挑选的时间戳（ms）
    private long pickedOffset = -1;      // 用户挑选的 offset

    @FXML
    public void initialize() {
        // 按钮图标
        if (loadBtn != null) loadBtn.setGraphic(IconFactory.icon("search", 12, "white"));
        if (sendBtn != null) sendBtn.setGraphic(IconFactory.icon("send", 12, "white"));

        // 消息表格
        if (messagesTable != null) {
            if (colOffset != null) colOffset.setCellValueFactory(new PropertyValueFactory<>("offset"));
            if (colPartition != null) colPartition.setCellValueFactory(new PropertyValueFactory<>("partition"));
            if (colKey != null) colKey.setCellValueFactory(new PropertyValueFactory<>("key"));
            messagesTable.setItems(messages);

            // 选中行 → 右侧详情
            messagesTable.getSelectionModel().selectedItemProperty().addListener((obs, old, sel) -> {
                currentMessage = sel;
                renderDetail();
            });
        }

        if (limitComboBox != null) {
            limitComboBox.setItems(FXCollections.observableArrayList(50, 100, 200, 500, 1000));
            limitComboBox.getSelectionModel().select(Integer.valueOf(100));
        }

        // Topic 变化 → 加载分区
        if (topicComboBox != null) {
            topicComboBox.valueProperty().addListener((obs, old, newVal) -> {
                if (newVal != null && !newVal.equals(old)) {
                    loadTopicPartitions(newVal);
                }
            });
        }

        // 起始模式 ToggleGroup 保证至少一项选中
        if (startModeGroup != null) {
            startModeGroup.selectedToggleProperty().addListener((obs, old, sel) -> {
                if (sel == null && old != null) old.setSelected(true);
            });
        }

        // 格式切换 ToggleGroup 保证至少一项选中
        if (formatGroup != null) {
            formatGroup.selectedToggleProperty().addListener((obs, old, sel) -> {
                if (sel == null && old != null) old.setSelected(true);
            });
        }

        updateFilterInfo();
        renderDetail();
    }

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
        if (cluster != null) {
            loadTopics();
        } else {
            topics.clear();
            messages.clear();
            currentMessage = null;
            renderDetail();
        }
    }

    private void loadTopics() {
        if (cluster == null) return;

        Platform.runLater(() -> {
            if (loadingIndicator != null) loadingIndicator.setVisible(true);
            if (statusLabel != null) statusLabel.setText(I18n.t("common.loading"));
        });

        new Thread(() -> {
            List<TopicSummary> result = kafkaService.listTopics(cluster);
            Platform.runLater(() -> {
                topics.clear();
                for (TopicSummary ts : result) topics.add(ts.getName());

                if (topicComboBox != null) {
                    topicComboBox.setItems(topics);
                    if (!topics.isEmpty()) topicComboBox.getSelectionModel().selectFirst();
                }
                if (sendTopicComboBox != null) {
                    sendTopicComboBox.setItems(topics);
                    if (!topics.isEmpty()) sendTopicComboBox.getSelectionModel().selectFirst();
                }

                if (loadingIndicator != null) loadingIndicator.setVisible(false);
                if (statusLabel != null) statusLabel.setText(I18n.t("common.done"));
            });
        }).start();
    }

    private void loadTopicPartitions(String topicName) {
        if (cluster == null || topicName == null) return;

        new Thread(() -> {
            TopicDetails details = kafkaService.getTopicDetails(cluster, topicName);
            Platform.runLater(() -> {
                currentTopicDetails = details;
                if (partitionComboBox != null) {
                    partitionComboBox.getItems().clear();
                    if (details != null && details.getPartitionDetails() != null) {
                        // 第一项为"全部"
                        partitionComboBox.getItems().add(I18n.t("messages.partition_all"));
                        for (PartitionDetail pd : details.getPartitionDetails()) {
                            partitionComboBox.getItems().add(String.valueOf(pd.getPartition()));
                        }
                        if (!partitionComboBox.getItems().isEmpty()) {
                            partitionComboBox.getSelectionModel().selectFirst();
                        }
                    }
                }
                updateFilterInfo();
            });
        }).start();
    }

    // =========== 起始模式切换 ===========

    /** Earliest / Newest 单选切换 */
    @FXML
    private void onModeChanged() {
        Toggle t = startModeGroup == null ? null : startModeGroup.getSelectedToggle();
        if (t == modeEarliestBtn) startMode = StartMode.EARLIEST;
        else if (t == modeNewestBtn) startMode = StartMode.NEWEST;
        else if (t == modeTimeBtn) startMode = StartMode.TIME;
        else if (t == modeOffsetBtn) startMode = StartMode.OFFSET;
        updateFilterInfo();
    }

    /** 时间过滤：弹框录入日期时间 */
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
            // 用户取消或格式错误：恢复到之前的模式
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

    /** Offset 过滤：弹框录入 offset 数值 */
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

    /** 用户在 TIME/OFFSET 弹框取消：把 ToggleGroup 恢复到当前 startMode */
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
        // 时间/Offset 按钮右侧的即时值提示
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

    /**
     * 根据当前 startMode 解析出真正的起始 offset
     */
    private long resolveStartOffset(String topic, int partition, int limit) {
        switch (startMode) {
            case EARLIEST: {
                if (currentTopicDetails != null && currentTopicDetails.getPartitionDetails() != null) {
                    for (PartitionDetail pd : currentTopicDetails.getPartitionDetails()) {
                        if (pd.getPartition() == partition) return pd.getOffsetMin();
                    }
                }
                long[] r = kafkaService.getPartitionOffsetRange(cluster, topic, partition);
                return r[0];
            }
            case NEWEST: {
                long min, max;
                if (currentTopicDetails != null && currentTopicDetails.getPartitionDetails() != null) {
                    PartitionDetail pd = currentTopicDetails.getPartitionDetails().stream()
                        .filter(p -> p.getPartition() == partition).findFirst().orElse(null);
                    if (pd != null) { min = pd.getOffsetMin(); max = pd.getOffsetMax(); }
                    else { long[] r = kafkaService.getPartitionOffsetRange(cluster, topic, partition); min = r[0]; max = r[1]; }
                } else {
                    long[] r = kafkaService.getPartitionOffsetRange(cluster, topic, partition);
                    min = r[0]; max = r[1];
                }
                return Math.max(min, max - limit);
            }
            case TIME:
                if (pickedTimestamp <= 0) return -1;
                return kafkaService.getOffsetForTimestamp(cluster, topic, partition, pickedTimestamp);
            case OFFSET:
                return pickedOffset;
            default:
                return 0;
        }
    }

    /** 返回选中的分区号；返回 null 表示"全部" */
    private Integer selectedPartition() {
        String sel = partitionComboBox == null ? null : partitionComboBox.getValue();
        if (sel == null || sel.equals(I18n.t("messages.partition_all"))) return null;
        try { return Integer.parseInt(sel); } catch (NumberFormatException e) { return null; }
    }

    @FXML
    private void onLoadMessages() {
        if (cluster == null) return;

        String topic = topicComboBox.getValue();
        Integer partition = selectedPartition();
        Integer limit = limitComboBox.getValue();

        if (topic == null || limit == null || partitionComboBox.getValue() == null) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("messages.warn_select"));
            return;
        }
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

        final String topicFinal = topic;
        final Integer partitionFinal = partition;
        final int limitFinal = limit;

        new Thread(() -> {
            try {
                java.util.List<KafkaMessage> merged = new java.util.ArrayList<>();
                long displayOffset = -1;

                if (partitionFinal != null) {
                    long offset = resolveStartOffset(topicFinal, partitionFinal, limitFinal);
                    if (offset < 0) {
                        Platform.runLater(() -> {
                            if (loadingIndicator != null) loadingIndicator.setVisible(false);
                            if (statusLabel != null) statusLabel.setText(I18n.t("messages.status_no_match"));
                            messages.clear();
                            adjustKeyColumnWidth();
                        });
                        return;
                    }
                    displayOffset = offset;
                    merged.addAll(kafkaService.consumeMessages(cluster, topicFinal, partitionFinal, offset, limitFinal));
                } else {
                    // 全部分区：每个分区各取一部分
                    if (currentTopicDetails == null || currentTopicDetails.getPartitionDetails() == null
                        || currentTopicDetails.getPartitionDetails().isEmpty()) {
                        Platform.runLater(() -> {
                            if (loadingIndicator != null) loadingIndicator.setVisible(false);
                            if (statusLabel != null) statusLabel.setText(I18n.t("messages.status_no_match"));
                        });
                        return;
                    }
                    java.util.List<PartitionDetail> pds = currentTopicDetails.getPartitionDetails();
                    int pn = pds.size();
                    int perPart = Math.max(1, (limitFinal + pn - 1) / pn);
                    for (PartitionDetail pd : pds) {
                        long start = resolveStartOffset(topicFinal, pd.getPartition(), perPart);
                        if (start < 0) continue;
                        merged.addAll(kafkaService.consumeMessages(cluster, topicFinal, pd.getPartition(), start, perPart));
                    }
                    merged.sort(java.util.Comparator
                        .comparingInt(KafkaMessage::getPartition)
                        .thenComparingLong(KafkaMessage::getOffset));
                    if (merged.size() > limitFinal) merged = merged.subList(0, limitFinal);
                }

                final java.util.List<KafkaMessage> result = merged;
                final long shownOffset = displayOffset;
                Platform.runLater(() -> {
                    messages.clear();
                    messages.addAll(result);
                    adjustKeyColumnWidth();
                    if (loadingIndicator != null) loadingIndicator.setVisible(false);
                    if (statusLabel != null) statusLabel.setText(
                        MessageFormat.format(I18n.t("messages.status_loaded"),
                            String.valueOf(result.size()),
                            shownOffset >= 0 ? String.valueOf(shownOffset) : "-"));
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

    /** 如果所有消息的 key 都为空/null，缩小 Key 列宽度 */
    private void adjustKeyColumnWidth() {
        if (colKey == null) return;
        boolean allEmpty = !messages.isEmpty() && messages.stream()
            .allMatch(m -> m.getKey() == null || m.getKey().isEmpty());
        if (messages.isEmpty()) {
            colKey.setPrefWidth(120);
        } else if (allEmpty) {
            colKey.setPrefWidth(50);
        } else {
            colKey.setPrefWidth(160);
        }
    }

    @FXML
    private void onToggleAutoRefresh() {
        autoRefresh = autoRefreshButton.isSelected();
        if (autoRefresh) {
            startAutoRefresh();
        } else {
            stopAutoRefresh();
        }
    }

    private void startAutoRefresh() {
        stopAutoRefresh();
        autoRefreshTimer = new Timer(true);
        autoRefreshTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                Platform.runLater(MessagesController.this::onLoadMessages);
            }
        }, 3000, 3000);
    }

    private void stopAutoRefresh() {
        if (autoRefreshTimer != null) {
            autoRefreshTimer.cancel();
            autoRefreshTimer = null;
        }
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

    /**
     * 按格式转换 value；转换失败会给出提示但仍返回原始文本
     */
    private String convert(String value, String format) {
        if (value == null) return "";
        try {
            switch (format) {
                case "JSON":
                    return formatJson(value);
                case "XML":
                    return formatXml(value);
                case "HEX":
                    return toHex(value);
                case "BASE64":
                    return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
                case "RAW":
                default:
                    return value;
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

    /**
     * HEX dump（16 字节一行，附 ASCII 侧栏），基于 UTF-8 字节
     */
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

    // =========== 发送消息 ===========

    @FXML
    private void onSendMessage() {
        if (cluster == null) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("cluster.select_first"));
            return;
        }

        String topic = sendTopicComboBox.getValue();
        String key = sendKeyField.getText();
        String value = sendMessageArea.getText();
        String partitionText = sendPartitionField.getText();

        if (topic == null || value == null || value.trim().isEmpty()) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), I18n.t("messages.send_warn_topic"));
            return;
        }

        Integer partition = null;
        try {
            int p = Integer.parseInt(partitionText);
            if (p >= 0) partition = p;
        } catch (NumberFormatException ignored) {}

        final Integer finalPartition = partition;
        new Thread(() -> {
            boolean success = kafkaService.sendMessage(cluster, topic, key, value, finalPartition);
            Platform.runLater(() -> {
                if (success) {
                    showAlert(Alert.AlertType.INFORMATION, I18n.t("common.success"), I18n.t("messages.send_ok"));
                    sendMessageArea.clear();
                    sendKeyField.clear();
                } else {
                    showAlert(Alert.AlertType.ERROR, I18n.t("common.failed"), I18n.t("messages.send_fail"));
                }
            });
        }).start();
    }

    @FXML
    private void onFormatJson() {
        String value = sendMessageArea.getText();
        if (value == null || value.trim().isEmpty()) return;
        try {
            Object json = jsonMapper.readValue(value, Object.class);
            sendMessageArea.setText(jsonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(json));
        } catch (Exception e) {
            showAlert(Alert.AlertType.WARNING, I18n.t("common.warning"), "JSON " + I18n.t("common.failed"));
        }
    }

    @FXML
    private void onClearSendForm() {
        sendKeyField.clear();
        sendMessageArea.clear();
    }

    private void showAlert(Alert.AlertType type, String title, String message) {
        Alert alert = new Alert(type);
        alert.setTitle(title);
        alert.setHeaderText(null);
        alert.setContentText(message);
        alert.showAndWait();
    }
}
