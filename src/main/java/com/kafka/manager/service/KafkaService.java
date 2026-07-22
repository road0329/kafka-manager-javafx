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
import java.util.concurrent.*;

public class KafkaService {
    private static final Logger logger = LoggerFactory.getLogger(KafkaService.class);
    private static final int TIMEOUT_SECONDS = 35;
    private static final KafkaService INSTANCE = new KafkaService();

    public static KafkaService getInstance() {
        return INSTANCE;
    }

    private final ConcurrentHashMap<String, AdminClient> clientCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, DashboardData> dashboardCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<DashboardData>> inflightRequests = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, KafkaConsumer<String, String>> consumerCache = new ConcurrentHashMap<>();

    public static class DashboardData {
        public final int brokerCount;
        public final List<TopicSummary> topics;
        public final int consumerGroupCount;
        public final int totalPartitions;
        public final long timestamp;

        public DashboardData(int brokerCount, List<TopicSummary> topics, int consumerGroupCount) {
            this.brokerCount = brokerCount;
            this.topics = topics;
            this.consumerGroupCount = consumerGroupCount;
            int partitions = 0;
            for (TopicSummary t : topics) partitions += t.getPartitions();
            this.totalPartitions = partitions;
            this.timestamp = System.currentTimeMillis();
        }

        public boolean isExpired() {
            return System.currentTimeMillis() - timestamp > 60_000;
        }
    }

    public synchronized AdminClient getOrCreateAdminClient(Cluster cluster) {
        String key = cluster.getId();
        AdminClient cached = clientCache.get(key);
        if (cached != null) {
            return cached;
        }
        AdminClient client = createAdminClient(cluster);
        clientCache.put(key, client);
        return client;
    }

    public synchronized void closeClient(String clusterId) {
        AdminClient client = clientCache.remove(clusterId);
        if (client != null) {
            try { client.close(Duration.ofSeconds(5)); } catch (Exception ignored) {}
        }
    }

    public synchronized void closeAllClients() {
        for (Map.Entry<String, AdminClient> entry : clientCache.entrySet()) {
            try { entry.getValue().close(Duration.ofSeconds(5)); } catch (Exception ignored) {}
        }
        clientCache.clear();
        for (Map.Entry<String, KafkaConsumer<String, String>> entry : consumerCache.entrySet()) {
            try { entry.getValue().close(Duration.ofSeconds(5)); } catch (Exception ignored) {}
        }
        consumerCache.clear();
    }

    public void preconnect(Cluster cluster) {
        String key = cluster.getId();
        CompletableFuture<DashboardData> future = new CompletableFuture<>();
        inflightRequests.put(key, future);

        Thread t = new Thread(() -> {
            try {
                logger.info("预连接集群: {}", cluster.getName());
                AdminClient client = getOrCreateAdminClient(cluster);
                Collection<Node> nodes = client.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                logger.info("预连接成功: {}，{} 个 Broker", cluster.getName(), nodes.size());

                Set<String> topicNames = client.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                Set<String> userTopics = new HashSet<>();
                for (String name : topicNames) {
                    if (!name.startsWith("__")) userTopics.add(name);
                }
                List<TopicSummary> topics = new ArrayList<>();
                if (!userTopics.isEmpty()) {
                    Map<String, TopicDescription> descriptions =
                        client.describeTopics(userTopics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
                        topics.add(new TopicSummary(entry.getKey(), entry.getValue().partitions().size(), 0));
                    }
                    topics.sort(Comparator.comparing(TopicSummary::getName));
                }

                int groupCount = 0;
                try {
                    Collection<ConsumerGroupListing> listings =
                        client.listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    groupCount = listings.size();
                } catch (Exception ignored) {}

                DashboardData data = new DashboardData(nodes.size(), topics, groupCount);
                dashboardCache.put(key, data);
                future.complete(data);
                logger.info("预取数据完成: {} topics, {} groups", topics.size(), groupCount);
            } catch (Exception e) {
                invalidateClient(key);
                future.completeExceptionally(e);
                logger.warn("预连接失败: {} - {}", cluster.getName(), e.getMessage());
            } finally {
                inflightRequests.remove(key);
            }
        }, "kafka-preconnect-" + cluster.getName());
        t.setDaemon(true);
        t.start();
    }

    public CompletableFuture<DashboardData> getDashboardDataAsync(Cluster cluster) {
        String key = cluster.getId();

        DashboardData cached = dashboardCache.get(key);
        if (cached != null && !cached.isExpired()) {
            return CompletableFuture.completedFuture(cached);
        }

        CompletableFuture<DashboardData> inflight = inflightRequests.get(key);
        if (inflight != null) {
            return inflight;
        }

        CompletableFuture<DashboardData> future = new CompletableFuture<>();
        inflightRequests.put(key, future);
        Thread t = new Thread(() -> {
            try {
                DashboardData data = fetchDashboardData(cluster);
                if (data != null) {
                    future.complete(data);
                } else {
                    future.completeExceptionally(new RuntimeException("fetch failed"));
                }
            } catch (Exception e) {
                future.completeExceptionally(e);
            } finally {
                inflightRequests.remove(key);
            }
        }, "kafka-fetch-" + cluster.getName());
        t.setDaemon(true);
        t.start();
        return future;
    }

    public DashboardData getCachedDashboardData(String clusterId) {
        DashboardData data = dashboardCache.get(clusterId);
        if (data != null && !data.isExpired()) {
            return data;
        }
        return null;
    }

    public void invalidateDashboardCache(String clusterId) {
        dashboardCache.remove(clusterId);
    }

    public DashboardData fetchDashboardData(Cluster cluster) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            Collection<Node> nodes = adminClient.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Set<String> topicNames = adminClient.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Set<String> userTopics = new HashSet<>();
            for (String name : topicNames) {
                if (!name.startsWith("__")) userTopics.add(name);
            }
            List<TopicSummary> topics = new ArrayList<>();
            if (!userTopics.isEmpty()) {
                Map<String, TopicDescription> descriptions =
                    adminClient.describeTopics(userTopics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
                    topics.add(new TopicSummary(entry.getKey(), entry.getValue().partitions().size(), 0));
                }
                topics.sort(Comparator.comparing(TopicSummary::getName));
            }

            int groupCount = 0;
            try {
                Collection<ConsumerGroupListing> listings =
                    adminClient.listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                groupCount = listings.size();
            } catch (Exception ignored) {}

            DashboardData data = new DashboardData(nodes.size(), topics, groupCount);
            dashboardCache.put(cluster.getId(), data);
            return data;
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("获取 Dashboard 数据失败: {}", e.getMessage());
            return null;
        }
    }

    private synchronized void invalidateClient(String clusterId) {
        AdminClient client = clientCache.remove(clusterId);
        if (client != null) {
            try { client.close(Duration.ofSeconds(2)); } catch (Exception ignored) {}
        }
    }

    public String testConnectionDetail(Cluster cluster) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            Collection<Node> nodes = adminClient.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("成功连接到集群 {}，共 {} 个 Broker", cluster.getName(), nodes.size());
            return null;
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("连接失败: {}", e.getMessage(), e);
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return cause.getClass().getSimpleName() + ": " + cause.getMessage();
        }
    }

    public boolean testConnection(Cluster cluster) {
        return testConnectionDetail(cluster) == null;
    }

    public int getBrokerCount(Cluster cluster) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            Collection<Node> nodes = adminClient.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return nodes.size();
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("获取 Broker 数量失败: {}", e.getMessage());
            return 0;
        }
    }

    public List<TopicSummary> listTopics(Cluster cluster) {
        List<TopicSummary> topics = new ArrayList<>();
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            Set<String> topicNames = adminClient.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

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
            invalidateClient(cluster.getId());
            logger.error("获取 Topics 失败: {}", e.getMessage(), e);
        }
        return topics;
    }

    public TopicDetails getTopicDetails(Cluster cluster, String topicName) {
        TopicDetails details = new TopicDetails();
        details.setName(topicName);
        details.setPartitionDetails(new ArrayList<>());
        details.setConfigs(new ArrayList<>());

        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            TopicDescription desc = adminClient.describeTopics(Collections.singleton(topicName))
                .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(topicName);

            if (desc == null) return details;

            details.setPartitions(desc.partitions().size());
            if (!desc.partitions().isEmpty()) {
                details.setReplicationFactor(desc.partitions().get(0).replicas().size());
            }

            Map<TopicPartition, OffsetSpec> earliestSpecs = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
            for (TopicPartitionInfo p : desc.partitions()) {
                TopicPartition tp = new TopicPartition(topicName, p.partition());
                earliestSpecs.put(tp, OffsetSpec.earliest());
                latestSpecs.put(tp, OffsetSpec.latest());
            }

            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliestOffsets =
                adminClient.listOffsets(earliestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latestOffsets =
                adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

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
            invalidateClient(cluster.getId());
            logger.error("获取 Topic 详情失败: {}", e.getMessage(), e);
        }

        return details;
    }

    public List<KafkaMessage> consumeMessages(Cluster cluster, String topicName, int partition, long offset, int limit) {
        List<KafkaMessage> messages = new ArrayList<>();

        KafkaConsumer<String, String> consumer = getOrCreateConsumer(cluster);
        // KafkaConsumer 非线程安全，串行化对同一 consumer 的访问
        synchronized (consumer) {
            try {
                TopicPartition tp = new TopicPartition(topicName, partition);
                consumer.assign(Collections.singletonList(tp));
                consumer.seek(tp, offset);

                long deadline = System.currentTimeMillis() + 60_000;
                boolean firstPoll = true;
                while (messages.size() < limit && System.currentTimeMillis() < deadline) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(firstPoll ? 30_000 : 3000));
                    firstPoll = false;
                    if (records.isEmpty()) {
                        if (messages.isEmpty() && System.currentTimeMillis() < deadline) continue;
                        break;
                    }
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
                invalidateConsumer(cluster.getId());
                logger.error("消费消息失败: {}", e.getMessage(), e);
            }
        }

        return messages;
    }

    private synchronized KafkaConsumer<String, String> getOrCreateConsumer(Cluster cluster) {
        String key = cluster.getId();
        KafkaConsumer<String, String> cached = consumerCache.get(key);
        if (cached != null) {
            return cached;
        }
        Properties props = buildConsumerProps(cluster);
        props.setProperty("group.id", "kafka-manager-" + key);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumerCache.put(key, consumer);
        return consumer;
    }

    private synchronized void invalidateConsumer(String clusterId) {
        KafkaConsumer<String, String> consumer = consumerCache.remove(clusterId);
        if (consumer != null) {
            try { consumer.close(Duration.ofSeconds(5)); } catch (Exception ignored) {}
        }
    }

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

    public List<ConsumerGroup> listConsumerGroups(Cluster cluster) {
        List<ConsumerGroup> groups = new ArrayList<>();
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            Collection<ConsumerGroupListing> listings =
                adminClient.listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (listings.isEmpty()) return groups;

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

                long totalLag = calculateGroupLag(adminClient, desc.groupId());
                g.setTotalLag(totalLag);

                groups.add(g);
            }

            groups.sort(Comparator.comparing(ConsumerGroup::getGroupId));
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("获取消费者组失败: {}", e.getMessage(), e);
        }
        return groups;
    }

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

    public ConsumerGroupDetails getConsumerGroupDetails(Cluster cluster, String groupId) {
        ConsumerGroupDetails details = new ConsumerGroupDetails();
        details.setGroupId(groupId);
        details.setMembers(new ArrayList<>());
        details.setOffsets(new ArrayList<>());

        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            ConsumerGroupDescription desc = adminClient.describeConsumerGroups(Collections.singleton(groupId))
                .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(groupId);

            if (desc == null) return details;

            details.setState(desc.state().name());
            details.setProtocolType(desc.partitionAssignor());
            details.setCoordinator(desc.coordinator() != null ? desc.coordinator().id() : -1);

            List<ConsumerMember> members = new ArrayList<>();
            Map<String, MemberDescription> memberMap = new HashMap<>();
            for (MemberDescription m : desc.members()) {
                int assignedCount = m.assignment().topicPartitions().size();
                members.add(new ConsumerMember(m.consumerId(), m.clientId(), m.host(), assignedCount));
                memberMap.put(m.consumerId(), m);
            }
            details.setMembers(members);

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
            invalidateClient(cluster.getId());
            logger.error("获取消费者组详情失败: {}", e.getMessage(), e);
        }

        return details;
    }

    public String createTopic(Cluster cluster, String topicName, int partitions, short replicationFactor) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
            adminClient.createTopics(Collections.singleton(newTopic)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("Topic 创建成功: {}", topicName);
            return null;
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("创建 Topic 失败: {}", e.getMessage(), e);
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return cause.getMessage();
        }
    }

    public String deleteTopic(Cluster cluster, String topicName) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            adminClient.deleteTopics(Collections.singleton(topicName)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.info("Topic 删除成功: {}", topicName);
            return null;
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("删除 Topic 失败: {}", e.getMessage(), e);
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return cause.getMessage();
        }
    }

    public long[] getPartitionOffsetRange(Cluster cluster, String topicName, int partition) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            TopicPartition tp = new TopicPartition(topicName, partition);
            Map<TopicPartition, OffsetSpec> earliestSpecs = Collections.singletonMap(tp, OffsetSpec.earliest());
            Map<TopicPartition, OffsetSpec> latestSpecs = Collections.singletonMap(tp, OffsetSpec.latest());

            long minOffset = adminClient.listOffsets(earliestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(tp).offset();
            long maxOffset = adminClient.listOffsets(latestSpecs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(tp).offset();

            return new long[]{minOffset, maxOffset};
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("获取分区 offset 范围失败: {}", e.getMessage());
            return new long[]{0, 0};
        }
    }

    public long getOffsetForTimestamp(Cluster cluster, String topicName, int partition, long timestampMs) {
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            TopicPartition tp = new TopicPartition(topicName, partition);
            Map<TopicPartition, OffsetSpec> specs = Collections.singletonMap(tp, OffsetSpec.forTimestamp(timestampMs));
            ListOffsetsResult.ListOffsetsResultInfo info =
                adminClient.listOffsets(specs).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(tp);
            return info != null ? info.offset() : -1;
        } catch (Exception e) {
            invalidateClient(cluster.getId());
            logger.error("按时间戳查询 offset 失败: {}", e.getMessage(), e);
            return -1;
        }
    }

    public List<TopicSummary> listTopicsWithMetrics(Cluster cluster) {
        List<TopicSummary> result = new ArrayList<>();
        try {
            AdminClient adminClient = getOrCreateAdminClient(cluster);
            Set<String> topicNames = adminClient.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Set<String> userTopics = new HashSet<>();
            for (String name : topicNames) {
                if (!name.startsWith("__")) userTopics.add(name);
            }
            if (userTopics.isEmpty()) return result;

            Map<String, TopicDescription> descriptions =
                adminClient.describeTopics(userTopics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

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
            invalidateClient(cluster.getId());
            logger.error("批量获取 Topic 指标失败: {}", e.getMessage(), e);
        }
        return result;
    }

    // ==================== 私有辅助方法 ====================

    private AdminClient createAdminClient(Cluster cluster) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", cluster.getBootstrapServers());
        props.setProperty("security.protocol", cluster.getSecurityProtocol());
        props.setProperty("request.timeout.ms", "30000");
        props.setProperty("default.api.timeout.ms", "30000");
        props.setProperty("socket.connection.setup.timeout.ms", "30000");
        props.setProperty("socket.connection.setup.timeout.max.ms", "60000");
        props.setProperty("reconnect.backoff.max.ms", "5000");
        props.setProperty("connections.max.idle.ms", "600000");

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
        props.setProperty("socket.connection.setup.timeout.ms", "30000");
        props.setProperty("socket.connection.setup.timeout.max.ms", "60000");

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
        props.setProperty("request.timeout.ms", "30000");
        props.setProperty("default.api.timeout.ms", "60000");
        props.setProperty("socket.connection.setup.timeout.ms", "30000");
        props.setProperty("socket.connection.setup.timeout.max.ms", "60000");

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
