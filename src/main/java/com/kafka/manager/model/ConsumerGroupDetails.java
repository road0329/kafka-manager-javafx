package com.kafka.manager.model;

import java.util.List;

/**
 * 消费者组详情
 */
public class ConsumerGroupDetails {
    private String groupId;
    private String state;
    private String protocolType;
    private int coordinator;
    private List<ConsumerMember> members;
    private List<PartitionOffsetDetail> offsets;

    public ConsumerGroupDetails() {}

    public String getGroupId() { return groupId; }
    public void setGroupId(String groupId) { this.groupId = groupId; }

    public String getState() { return state; }
    public void setState(String state) { this.state = state; }

    public String getProtocolType() { return protocolType; }
    public void setProtocolType(String protocolType) { this.protocolType = protocolType; }

    public int getCoordinator() { return coordinator; }
    public void setCoordinator(int coordinator) { this.coordinator = coordinator; }

    public List<ConsumerMember> getMembers() { return members; }
    public void setMembers(List<ConsumerMember> members) { this.members = members; }

    public List<PartitionOffsetDetail> getOffsets() { return offsets; }
    public void setOffsets(List<PartitionOffsetDetail> offsets) { this.offsets = offsets; }
}
