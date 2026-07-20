package com.kafka.manager.model;

import java.util.List;

/**
 * Topic 详细信息
 */
public class TopicDetails {
    private String name;
    private int partitions;
    private int replicationFactor;
    private long retentionMs;
    private long totalMessages;
    private long totalSize;
    private List<TopicConfig> configs;
    private List<PartitionDetail> partitionDetails;

    public TopicDetails() {}

    // Getters and Setters
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public int getPartitions() { return partitions; }
    public void setPartitions(int partitions) { this.partitions = partitions; }

    public int getReplicationFactor() { return replicationFactor; }
    public void setReplicationFactor(int replicationFactor) { this.replicationFactor = replicationFactor; }

    public long getRetentionMs() { return retentionMs; }
    public void setRetentionMs(long retentionMs) { this.retentionMs = retentionMs; }

    public long getTotalMessages() { return totalMessages; }
    public void setTotalMessages(long totalMessages) { this.totalMessages = totalMessages; }

    public long getTotalSize() { return totalSize; }
    public void setTotalSize(long totalSize) { this.totalSize = totalSize; }

    public List<TopicConfig> getConfigs() { return configs; }
    public void setConfigs(List<TopicConfig> configs) { this.configs = configs; }

    public List<PartitionDetail> getPartitionDetails() { return partitionDetails; }
    public void setPartitionDetails(List<PartitionDetail> partitionDetails) { this.partitionDetails = partitionDetails; }
}
