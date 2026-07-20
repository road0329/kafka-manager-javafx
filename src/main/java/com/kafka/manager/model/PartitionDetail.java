package com.kafka.manager.model;

import java.util.List;

/**
 * 分区详情
 */
public class PartitionDetail {
    private int partition;
    private int leader;
    private List<Integer> replicas;
    private List<Integer> isr;
    private long offsetMin;
    private long offsetMax;
    private long messages;
    private long size;

    public PartitionDetail() {}

    // Getters and Setters
    public int getPartition() { return partition; }
    public void setPartition(int partition) { this.partition = partition; }

    public int getLeader() { return leader; }
    public void setLeader(int leader) { this.leader = leader; }

    public List<Integer> getReplicas() { return replicas; }
    public void setReplicas(List<Integer> replicas) { this.replicas = replicas; }

    public List<Integer> getIsr() { return isr; }
    public void setIsr(List<Integer> isr) { this.isr = isr; }

    public long getOffsetMin() { return offsetMin; }
    public void setOffsetMin(long offsetMin) { this.offsetMin = offsetMin; }

    public long getOffsetMax() { return offsetMax; }
    public void setOffsetMax(long offsetMax) { this.offsetMax = offsetMax; }

    public long getMessages() { return messages; }
    public void setMessages(long messages) { this.messages = messages; }

    public long getSize() { return size; }
    public void setSize(long size) { this.size = size; }
}
