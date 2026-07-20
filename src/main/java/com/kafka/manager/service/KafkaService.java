package com.kafka.manager.service;

import com.kafka.manager.model.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.security.plain.PlainLoginModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Kafka 服务层 - 使用 Apache Kafka 官方 Java 客户端
 */
public class KafkaService {
    private static final Logger logger = LoggerFactory.getLogger(KafkaService.class);
    private static final int TIMEOUT_SECONDS = 15;

    /**
     * 测试连接
     */
    public String testConnectionDetail(Cluster cluster) {
        try (AdminClient adminClient = createAdminClient(cluster)) {
            Collection<Node> nodes = adminClient.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("成功连接到集群 {}，共 {} 个 Broker", cluster.getName(), nodes.size());
            return null;
        } catch (Exception e) {
            logger.error("连接失败: {}", e.getMessage(), e);
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return cause.getClass().getSimpleName() + ": " + cause.getMessage();
        }
    }

    public boolean testConnection(Cluster cluster) {
        return testConnectionDetail(cluster) == null;
    }

    /**
     * 获取 Broker 数量
     */
    public int getBrokerCount(Cluster cluster) {
        try (AdminClient adminClient = createAdminClient(cluster)) {
            Collection<Node> nodes = adminClient.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return nodes.size();
        } catch (Exception e) {
            logger.error("获取 Broker 数量失败: {}", e.getMessage());
            return 0;
        }
    }

    /**
     * 列出所有 Topics（含分区数）
     */
    public List<TopicSummary> listTopics(Cluster cluster) {
        List<TopicSummary> topics = new ArrayList<>();
        try (AdminClient adminClient = createAdminClient(cluster)) {
            Set<String> topicNames = adminClient.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 过滤内部 topics
            Set<String> userTopics = new HashSet<>();
            for (String name : topicNames) {
                if (!name.startsWith("__")) userTopics.add(name);
            }

            if (!userTopics.isEmpty()) {
                try {
                    Map<String, TopicDescription> descriptions =
                        adminClient.describeTopics(userTopics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

                    for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
                        int partitionCount = entry.getValue().partitions().size();
                        topics.add(new TopicSummary(entry.getKey(), partitionCount, 0));
                    }
                } catch (Exception e) {
                    logger.warn("获取 Topic 详情失败: {}", e.getMessage());
                    for (String name : userTopics) topics.add(new TopicSummary(name, 0, 0));
                }
            }

            topics.sort(Comparator.comparing(TopicSummary::getName));
        } catch (Exception e) {
            logger.error("获取 Topics 失败: {}", e.getMessage(), e);
        }
        return topics;
    }

    /**
     * 获取 Topic 详情
     */
    public TopicDetails getTopicDetails(Cluster cluster, String topicName) {
        TopicDetails details = new TopicDetails();
        details.setName(topicName);
        details.setPartitionDetails(new ArrayList<>());
        details.setConfigs(new ArrayList<>());

        try (AdminClient adminClient = createAdminClient(cluster)) {
            // 1. 获取 Topic 描述
            TopicDescription desc = adminClient.describeTopics(Collections.singleton(topicName))
                .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(topicName);

            if (desc == null) return details;

            details.setPartitions(desc.partitions().size());
            if (!desc.partitions().isEmpty()) {
                details.setReplicationFactor(desc.partitions().get(0).replicas().size());
            }

            // 2. 构建 Topic Partition 列表用于查询 offsets
            Map<TopicPartition, OffsetSpec> earliestSpecs = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
            for (TopicPartitionInfo p : desc.partitions()) {
                TopicPartition tp = new TopicPartition(topicName, p.partition());
                earliestSpecs.put(tp, OffsetSpec.earliest());
                latestSpecs.put(tp, OffsetSpec.latest());
            }

            // 3. 查询 earliest / latest offsets
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliestOffsets =
                adminClient.listOffsets(earliestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latestOffsets =
                adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 4. 构建 PartitionDetail
            long totalMessages = 0;
            List<PartitionDetail> partitionDetails = new ArrayList<>();
            for (TopicPartitionInfo p : desc.partitions()) {
                TopicPartition tp = new TopicPartition(topicName, p.partition());
                PartitionDetail pd = new PartitionDetail();
                pd.setPartition(p.partition());
                pd.setLeader(p.leader() != null ? p.leader().id() : -1);

                List<Integer> replicas = new ArrayList<>();
                for (Node n : p.replicas()) replicas.add(n.id());
                pd.setReplicas(replicas);

                List<Integer> isr = new ArrayList<>();
                for (Node n : p.isr()) isr.add(n.id());
                pd.setIsr(isr);

                long minOffset = earliestOffsets.get(tp) != null ? earliestOffsets.get(tp).offset() : 0;
                long maxOffset = latestOffsets.get(tp) != null ? latestOffsets.get(tp).offset() : 0;
                pd.setOffsetMin(minOffset);
                pd.setOffsetMax(maxOffset);
                pd.setMessages(Math.max(0, maxOffset - minOffset));
                totalMessages += pd.getMessages();

                partitionDetails.add(pd);
            }
            partitionDetails.sort(Comparator.comparingInt(PartitionDetail::getPartition));
            details.setPartitionDetails(partitionDetails);
            details.setTotalMessages(totalMessages);

            // 5. 获取 Topic 配置
            try {
                ConfigResource configResource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
                Map<ConfigResource, org.apache.kafka.clients.admin.Config> configs =
                    adminClient.describeConfigs(Collections.singleton(configResource))
                        .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

                org.apache.kafka.clients.admin.Config config = configs.get(configResource);
                if (config != null) {
                    List<TopicConfig> configList = new ArrayList<>();
                    for (org.apache.kafka.clients.admin.ConfigEntry entry : config.entries()) {
                        configList.add(new TopicConfig(
                            entry.name(),
                            entry.value(),
                            entry.isReadOnly(),
                            entry.source().name()
                        ));
                    }
                    configList.sort(Comparator.comparing(TopicConfig::getName));
                    details.setConfigs(configList);
                }
            } catch (Exception e) {
                logger.warn("获取 Topic 配置失败: {}", e.getMessage());
            }

        } catch (Exception e) {
            logger.error("获取 Topic 详情失败: {}", e.getMessage(), e);
        }

        return details;
    }

    /**
     * 消费消息
     */
    public List<KafkaMessage> consumeMessages(Cluster cluster, String topicName, int partition, long offset, int limit) {
        List<KafkaMessage> messages = new ArrayList<>();

        Properties props = buildConsumerProps(cluster);
        props.setProperty("group.id", "kafka-manager-" + UUID.randomUUID().toString());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            TopicPartition tp = new TopicPartition(topicName, partition);
            consumer.assign(Collections.singletonList(tp));
            consumer.seek(tp, offset);

            long deadline = System.currentTimeMillis() + 8000;
            while (messages.size() < limit && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) continue;
                for (ConsumerRecord<String, String> record : records) {
                    if (messages.size() >= limit) break;
                    messages.add(new KafkaMessage(
                        record.offset(),
                        record.partition(),
                        String.valueOf(record.timestamp()),
                        record.key(),
                        record.value(),
                        record.serializedValueSize()
                    ));
                }
            }
        } catch (Exception e) {
            logger.error("消费消息失败: {}", e.getMessage(), e);
        }

        return messages;
    }

    /**
     * 发送消息
     */
    public boolean sendMessage(Cluster cluster, String topicName, String key, String value, Integer partition) {
        Properties props = buildProducerProps(cluster);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record;
            if (partition != null && partition >= 0) {
                record = new ProducerRecord<>(topicName, partition, key, value);
            } else {
                record = new ProducerRecord<>(topicName, key, value);
            }
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("消息发送成功: partition={}, offset={}", metadata.partition(), metadata.offset());
            return true;
        } catch (Exception e) {
            logger.error("发送消息失败: {}", e.getMessage(), e);
            return false;
        }
    }

    /**
     * 列出消费者组
     */
    public List<ConsumerGroup> listConsumerGroups(Cluster cluster) {
        List<ConsumerGroup> groups = new ArrayList<>();
        try (AdminClient adminClient = createAdminClient(cluster)) {
            Collection<ConsumerGroupListing> listings =
                adminClient.listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (listings.isEmpty()) return groups;

            // 批量描述
            Set<String> groupIds = new HashSet<>();
            for (ConsumerGroupListing listing : listings) groupIds.add(listing.groupId());

            Map<String, ConsumerGroupDescription> descriptions =
                adminClient.describeConsumerGroups(groupIds).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            for (Map.Entry<String, ConsumerGroupDescription> entry : descriptions.entrySet()) {
                ConsumerGroupDescription desc = entry.getValue();
                ConsumerGroup g = new ConsumerGroup();
                g.setGroupId(desc.groupId());
                g.setState(desc.state().name());
                g.setProtocolType(desc.partitionAssignor());
                g.setMembers(desc.members().size());
                g.setCoordinator(desc.coordinator() != null ? desc.coordinator().id() : -1);

                // 计算总 lag
                long totalLag = calculateGroupLag(adminClient, desc.groupId());
                g.setTotalLag(totalLag);

                groups.add(g);
            }

            groups.sort(Comparator.comparing(ConsumerGroup::getGroupId));
        } catch (Exception e) {
            logger.error("获取消费者组失败: {}", e.getMessage(), e);
        }
        return groups;
    }

    /**
     * 计算消费者组的总 Lag
     */
    private long calculateGroupLag(AdminClient adminClient, String groupId) {
        try {
            Map<TopicPartition, OffsetAndMetadata> committedOffsets =
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (committedOffsets.isEmpty()) return 0;

            Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
            for (TopicPartition tp : committedOffsets.keySet()) {
                latestSpecs.put(tp, OffsetSpec.latest());
            }

            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latestOffsets =
                adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            long totalLag = 0;
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committedOffsets.entrySet()) {
                long committed = entry.getValue().offset();
                long latest = latestOffsets.get(entry.getKey()) != null ? latestOffsets.get(entry.getKey()).offset() : committed;
                totalLag += Math.max(0, latest - committed);
            }
            return totalLag;
        } catch (Exception e) {
            logger.warn("计算 lag 失败: {}", e.getMessage());
            return 0;
        }
    }

    /**
     * 获取消费者组详情
     */
    public ConsumerGroupDetails getConsumerGroupDetails(Cluster cluster, String groupId) {
        ConsumerGroupDetails details = new ConsumerGroupDetails();
        details.setGroupId(groupId);
        details.setMembers(new ArrayList<>());
        details.setOffsets(new ArrayList<>());

        try (AdminClient adminClient = createAdminClient(cluster)) {
            // 1. 获取组描述
            ConsumerGroupDescription desc = adminClient.describeConsumerGroups(Collections.singleton(groupId))
                .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(groupId);

            if (desc == null) return details;

            details.setState(desc.state().name());
            details.setProtocolType(desc.partitionAssignor());
            details.setCoordinator(desc.coordinator() != null ? desc.coordinator().id() : -1);

            // 2. 组成员
            List<ConsumerMember> members = new ArrayList<>();
            Map<String, MemberDescription> memberMap = new HashMap<>();
            for (MemberDescription m : desc.members()) {
                int assignedCount = m.assignment().topicPartitions().size();
                members.add(new ConsumerMember(m.consumerId(), m.clientId(), m.host(), assignedCount));
                memberMap.put(m.consumerId(), m);
            }
            details.setMembers(members);

            // 3. Offsets 详情
            Map<TopicPartition, OffsetAndMetadata> committedOffsets =
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (!committedOffsets.isEmpty()) {
                Map<TopicPartition, OffsetSpec> earliestSpecs = new HashMap<>();
                Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
                for (TopicPartition tp : committedOffsets.keySet()) {
                    earliestSpecs.put(tp, OffsetSpec.earliest());
                    latestSpecs.put(tp, OffsetSpec.latest());
                }

                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliestOffsets =
                    adminClient.listOffsets(earliestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latestOffsets =
                    adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

                // 构建 TopicPartition -> member 映射
                Map<TopicPartition, MemberDescription> tpToMember = new HashMap<>();
                for (MemberDescription m : desc.members()) {
                    for (TopicPartition tp : m.assignment().topicPartitions()) {
                        tpToMember.put(tp, m);
                    }
                }

                List<PartitionOffsetDetail> offsetsList = new ArrayList<>();
                for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committedOffsets.entrySet()) {
                    TopicPartition tp = entry.getKey();
                    long committed = entry.getValue().offset();
                    long minOffset = earliestOffsets.get(tp) != null ? earliestOffsets.get(tp).offset() : 0;
                    long maxOffset = latestOffsets.get(tp) != null ? latestOffsets.get(tp).offset() : committed;

                    PartitionOffsetDetail pod = new PartitionOffsetDetail();
                    pod.setTopic(tp.topic());
                    pod.setPartition(tp.partition());
                    pod.setOffsetStart(minOffset);
                    pod.setOffsetEnd(maxOffset);
                    pod.setOffset(committed);
                    pod.setLag(Math.max(0, maxOffset - committed));

                    MemberDescription m = tpToMember.get(tp);
                    if (m != null) {
                        pod.setHost(m.host());
                        pod.setClientId(m.clientId());
                        pod.setMemberId(m.consumerId());
                    } else {
                        pod.setHost("-");
                        pod.setClientId("-");
                        pod.setMemberId("-");
                    }

                    offsetsList.add(pod);
                }
                offsetsList.sort(Comparator.comparing(PartitionOffsetDetail::getTopic)
                    .thenComparingInt(PartitionOffsetDetail::getPartition));
                details.setOffsets(offsetsList);
            }

        } catch (Exception e) {
            logger.error("获取消费者组详情失败: {}", e.getMessage(), e);
        }

        return details;
    }

    /**
     * 创建 Topic
     */
    public String createTopic(Cluster cluster, String topicName, int partitions, short replicationFactor) {
        try (AdminClient adminClient = createAdminClient(cluster)) {
            NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
            adminClient.createTopics(Collections.singleton(newTopic)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("Topic 创建成功: {}", topicName);
            return null;
        } catch (Exception e) {
            logger.error("创建 Topic 失败: {}", e.getMessage(), e);
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return cause.getMessage();
        }
    }

    /**
     * 删除 Topic
     */
    public String deleteTopic(Cluster cluster, String topicName) {
        try (AdminClient adminClient = createAdminClient(cluster)) {
            adminClient.deleteTopics(Collections.singleton(topicName)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("Topic 删除成功: {}", topicName);
            return null;
        } catch (Exception e) {
            logger.error("删除 Topic 失败: {}", e.getMessage(), e);
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return cause.getMessage();
        }
    }

    /**
     * 获取分区的 earliest / latest offset
     */
    public long[] getPartitionOffsetRange(Cluster cluster, String topicName, int partition) {
        try (AdminClient adminClient = createAdminClient(cluster)) {
            TopicPartition tp = new TopicPartition(topicName, partition);
            Map<TopicPartition, OffsetSpec> earliestSpecs = Collections.singletonMap(tp, OffsetSpec.earliest());
            Map<TopicPartition, OffsetSpec> latestSpecs = Collections.singletonMap(tp, OffsetSpec.latest());

            long minOffset = adminClient.listOffsets(earliestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(tp).offset();
            long maxOffset = adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(tp).offset();

            return new long[]{minOffset, maxOffset};
        } catch (Exception e) {
            logger.error("获取分区 offset 范围失败: {}", e.getMessage());
            return new long[]{0, 0};
        }
    }

    /**
     * 根据时间戳获取该时间之后的第一条消息的 offset；若时间在末尾之后返回 -1
     */
    public long getOffsetForTimestamp(Cluster cluster, String topicName, int partition, long timestampMs) {
        try (AdminClient adminClient = createAdminClient(cluster)) {
            TopicPartition tp = new TopicPartition(topicName, partition);
            Map<TopicPartition, OffsetSpec> specs = Collections.singletonMap(tp, OffsetSpec.forTimestamp(timestampMs));
            ListOffsetsResult.ListOffsetsResultInfo info =
                adminClient.listOffsets(specs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(tp);
            return info != null ? info.offset() : -1;
        } catch (Exception e) {
            logger.error("按时间戳查询 offset 失败: {}", e.getMessage(), e);
            return -1;
        }
    }

    /**
     * 批量拉取所有 Topic 的分区数与总消息数，用于监控面板等场景。
     * 在 **一个** AdminClient 会话里合并调用 describeTopics + listOffsets(earliest/latest)，
     * 相比对每个 topic 单独调 getTopicDetails() 快一个数量级。
     * 不加载 Topic 配置。
     */
    public List<TopicSummary> listTopicsWithMetrics(Cluster cluster) {
        List<TopicSummary> result = new ArrayList<>();
        try (AdminClient adminClient = createAdminClient(cluster)) {
            // 1) 列出用户 topic
            Set<String> topicNames = adminClient.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Set<String> userTopics = new HashSet<>();
            for (String name : topicNames) {
                if (!name.startsWith("__")) userTopics.add(name);
            }
            if (userTopics.isEmpty()) return result;

            // 2) 一次性描述所有 topic
            Map<String, TopicDescription> descriptions =
                adminClient.describeTopics(userTopics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 3) 一次性列出所有分区的 earliest / latest offset
            Map<TopicPartition, OffsetSpec> earliestSpecs = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
            for (TopicDescription td : descriptions.values()) {
                for (TopicPartitionInfo p : td.partitions()) {
                    TopicPartition tp = new TopicPartition(td.name(), p.partition());
                    earliestSpecs.put(tp, OffsetSpec.earliest());
                    latestSpecs.put(tp, OffsetSpec.latest());
                }
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest =
                adminClient.listOffsets(earliestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest =
                adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 4) 汇总每个 topic 的消息数
            for (Map.Entry<String, TopicDescription> e : descriptions.entrySet()) {
                String name = e.getKey();
                TopicDescription td = e.getValue();
                int partitionCount = td.partitions().size();
                long total = 0;
                for (TopicPartitionInfo p : td.partitions()) {
                    TopicPartition tp = new TopicPartition(name, p.partition());
                    long lo = earliest.get(tp) != null ? earliest.get(tp).offset() : 0;
                    long hi = latest.get(tp) != null ? latest.get(tp).offset() : 0;
                    total += Math.max(0, hi - lo);
                }
                result.add(new TopicSummary(name, partitionCount, total));
            }
            result.sort(Comparator.comparing(TopicSummary::getName));
        } catch (Exception e) {
            logger.error("批量获取 Topic 指标失败: {}", e.getMessage(), e);
        }
        return result;
    }

    // ==================== 私有辅助方法 ====================

    private AdminClient createAdminClient(Cluster cluster) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", cluster.getBootstrapServers());
        props.setProperty("security.protocol", cluster.getSecurityProtocol());
        props.setProperty("request.timeout.ms", "10000");
        props.setProperty("default.api.timeout.ms", "10000");

        if ("SASL_PLAINTEXT".equals(cluster.getSecurityProtocol())) {
            props.setProperty(SaslConfigs.SASL_MECHANISM, cluster.getSaslMechanism());
            String loginModule = getLoginModule(cluster.getSaslMechanism());
            props.setProperty(SaslConfigs.SASL_JAAS_CONFIG,
                String.format("%s required username=\"%s\" password=\"%s\";",
                    loginModule,
                    cluster.getSaslUsername(),
                    cluster.getSaslPassword()));
        }

        return AdminClient.create(props);
    }

    private String getLoginModule(String mechanism) {
        if (mechanism == null) return PlainLoginModule.class.getName();
        switch (mechanism) {
            case "SCRAM-SHA-256":
            case "SCRAM-SHA-512":
                return "org.apache.kafka.common.security.scram.ScramLoginModule";
            case "PLAIN":
            default:
                return PlainLoginModule.class.getName();
        }
    }

    private Properties buildProducerProps(Cluster cluster) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", cluster.getBootstrapServers());
        props.setProperty("security.protocol", cluster.getSecurityProtocol());
        props.setProperty("acks", "all");
        props.setProperty("retries", "3");
        props.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        if ("SASL_PLAINTEXT".equals(cluster.getSecurityProtocol())) {
            props.setProperty(SaslConfigs.SASL_MECHANISM, cluster.getSaslMechanism());
            props.setProperty(SaslConfigs.SASL_JAAS_CONFIG,
                String.format("%s required username=\"%s\" password=\"%s\";",
                    getLoginModule(cluster.getSaslMechanism()),
                    cluster.getSaslUsername(),
                    cluster.getSaslPassword()));
        }

        return props;
    }

    private Properties buildConsumerProps(Cluster cluster) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", cluster.getBootstrapServers());
        props.setProperty("security.protocol", cluster.getSecurityProtocol());
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("auto.offset.reset", "earliest");
        props.setProperty("max.poll.records", "500");

        if ("SASL_PLAINTEXT".equals(cluster.getSecurityProtocol())) {
            props.setProperty(SaslConfigs.SASL_MECHANISM, cluster.getSaslMechanism());
            props.setProperty(SaslConfigs.SASL_JAAS_CONFIG,
                String.format("%s required username=\"%s\" password=\"%s\";",
                    getLoginModule(cluster.getSaslMechanism()),
                    cluster.getSaslUsername(),
                    cluster.getSaslPassword()));
        }

        return props;
    }
}
