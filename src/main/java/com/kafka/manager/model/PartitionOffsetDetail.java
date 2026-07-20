package com.kafka.manager.model;

/**
 * 消费者组的分区 Offset 详情
 */
public class PartitionOffsetDetail {
    private String topic;
    private int partition;
    private long offsetStart;
    private long offsetEnd;
    private long offset;
    private long lag;
    private String host;
    private String clientId;
    private String memberId;

    public PartitionOffsetDetail() {}

    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }

    public int getPartition() { return partition; }
    public void setPartition(int partition) { this.partition = partition; }

    public long getOffsetStart() { return offsetStart; }
    public void setOffsetStart(long offsetStart) { this.offsetStart = offsetStart; }

    public long getOffsetEnd() { return offsetEnd; }
    public void setOffsetEnd(long offsetEnd) { this.offsetEnd = offsetEnd; }

    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }

    public long getLag() { return lag; }
    public void setLag(long lag) { this.lag = lag; }

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }

    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }

    public String getMemberId() { return memberId; }
    public void setMemberId(String memberId) { this.memberId = memberId; }
}
