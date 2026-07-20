package com.kafka.manager.model;

/**
 * 消费者组成员
 */
public class ConsumerMember {
    private String memberId;
    private String clientId;
    private String host;
    private int assignedPartitions;

    public ConsumerMember() {}

    public ConsumerMember(String memberId, String clientId, String host, int assignedPartitions) {
        this.memberId = memberId;
        this.clientId = clientId;
        this.host = host;
        this.assignedPartitions = assignedPartitions;
    }

    public String getMemberId() { return memberId; }
    public void setMemberId(String memberId) { this.memberId = memberId; }

    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }

    public int getAssignedPartitions() { return assignedPartitions; }
    public void setAssignedPartitions(int assignedPartitions) { this.assignedPartitions = assignedPartitions; }
}
