package com.kafka.manager.model;

/**
 * Kafka 消息
 */
public class KafkaMessage {
    private long offset;
    private int partition;
    private String timestamp;
    private String key;
    private String value;
    private int size;

    public KafkaMessage() {}

    public KafkaMessage(long offset, int partition, String timestamp, String key, String value, int size) {
        this.offset = offset;
        this.partition = partition;
        this.timestamp = timestamp;
        this.key = key;
        this.value = value;
        this.size = size;
    }

    // Getters and Setters
    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }

    public int getPartition() { return partition; }
    public void setPartition(int partition) { this.partition = partition; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }

    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }

    public int getSize() { return size; }
    public void setSize(int size) { this.size = size; }
}
