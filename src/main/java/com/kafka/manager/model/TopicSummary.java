package com.kafka.manager.model;

import javafx.beans.property.BooleanProperty;
import javafx.beans.property.SimpleBooleanProperty;

/**
 * Topic 摘要信息
 */
public class TopicSummary {
    private String name;
    private int partitions;
    private long messages;

    // UI 状态：是否被勾选（不参与序列化）
    private final BooleanProperty selected = new SimpleBooleanProperty(false);

    public TopicSummary() {}

    public TopicSummary(String name, int partitions, long messages) {
        this.name = name;
        this.partitions = partitions;
        this.messages = messages;
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public int getPartitions() { return partitions; }
    public void setPartitions(int partitions) { this.partitions = partitions; }

    public long getMessages() { return messages; }
    public void setMessages(long messages) { this.messages = messages; }

    public boolean isSelected() { return selected.get(); }
    public void setSelected(boolean value) { selected.set(value); }
    public BooleanProperty selectedProperty() { return selected; }
}
