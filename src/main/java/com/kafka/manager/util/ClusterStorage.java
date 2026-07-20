package com.kafka.manager.util;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.kafka.manager.model.Cluster;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

/**
 * 集群配置持久化工具
 * 保存位置：~/.kafka-manager/clusters.json
 */
public class ClusterStorage {
    private static final Logger logger = LoggerFactory.getLogger(ClusterStorage.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    static {
        mapper.enable(SerializationFeature.INDENT_OUTPUT);
        // 兼容旧配置文件里可能存在的额外字段
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    private static File getStorageFile() {
        File dir = new File(System.getProperty("user.home"), ".kafka-manager");
        if (!dir.exists()) {
            dir.mkdirs();
        }
        return new File(dir, "clusters.json");
    }

    /**
     * 加载所有集群
     */
    public static List<Cluster> loadAll() {
        File file = getStorageFile();
        if (!file.exists()) {
            return new ArrayList<>();
        }
        try {
            Cluster[] clusters = mapper.readValue(file, Cluster[].class);
            List<Cluster> list = new ArrayList<>();
            for (Cluster c : clusters) list.add(c);
            logger.info("从 {} 加载了 {} 个集群配置", file.getAbsolutePath(), list.size());
            return list;
        } catch (Exception e) {
            logger.error("加载集群配置失败: {}", e.getMessage(), e);
            return new ArrayList<>();
        }
    }

    /**
     * 保存所有集群
     */
    public static void saveAll(List<Cluster> clusters) {
        File file = getStorageFile();
        try {
            mapper.writeValue(file, clusters);
            logger.info("已保存 {} 个集群到 {}", clusters.size(), file.getAbsolutePath());
        } catch (Exception e) {
            logger.error("保存集群配置失败: {}", e.getMessage(), e);
        }
    }
}
