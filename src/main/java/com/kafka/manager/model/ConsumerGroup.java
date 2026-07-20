package com.kafka.manager.model;

import java.util.List;

/**
 * 消费者组信息
 */
public class ConsumerGroup {
    private String groupId;
    private String state;
    private String protocolType;
    private int members;
    private int coordinator;
    private long totalLag;

    public ConsumerGroup() {}

    // Getters and Setters
    public String getGroupId() { return groupId; }
    public void setGroupId(String groupId) { this.groupId = groupId; }

    public String getState() { return state; }
    public void setState(String state) { this.state = state; }

    public String getProtocolType() { return protocolType; }
    public void setProtocolType(String protocolType) { this.protocolType = protocolType; }

    public int getMembers() { return members; }
    public void setMembers(int members) { this.members = members; }

    public int getCoordinator() { return coordinator; }
    public void setCoordinator(int coordinator) { this.coordinator = coordinator; }

    public long getTotalLag() { return totalLag; }
    public void setTotalLag(long totalLag) { this.totalLag = totalLag; }
}
