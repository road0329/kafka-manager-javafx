package com.kafka.manager.model;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.util.Date;

/**
 * 集群配置数据模型
 */
public class Cluster {
    private String id;
    private String name;
    private String bootstrapHost;
    private int bootstrapPort;
    private String securityProtocol; // PLAINTEXT, SASL_PLAINTEXT, SSL, SASL_SSL
    private boolean useSecurity;
    private String saslMechanism;
    private String saslUsername;
    private String saslPassword;
    private String clientId;
    private String description;
    private String status; // connected, disconnected, connecting, error
    private Date lastConnected;
    private Date createdAt;
    private Date updatedAt;

    // 构造函数
    public Cluster() {
        this.securityProtocol = "PLAINTEXT";
        this.useSecurity = false;
        this.clientId = "kafka-manager";
        this.bootstrapPort = 9092;
        this.status = "disconnected";
        this.createdAt = new Date();
        this.updatedAt = new Date();
    }

    // Getters and Setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getBootstrapHost() { return bootstrapHost; }
    public void setBootstrapHost(String bootstrapHost) { this.bootstrapHost = bootstrapHost; }

    public int getBootstrapPort() { return bootstrapPort; }
    public void setBootstrapPort(int bootstrapPort) { this.bootstrapPort = bootstrapPort; }

    public String getSecurityProtocol() { return securityProtocol; }
    public void setSecurityProtocol(String securityProtocol) { this.securityProtocol = securityProtocol; }

    public boolean isUseSecurity() { return useSecurity; }
    public void setUseSecurity(boolean useSecurity) { this.useSecurity = useSecurity; }

    public String getSaslMechanism() { return saslMechanism; }
    public void setSaslMechanism(String saslMechanism) { this.saslMechanism = saslMechanism; }

    public String getSaslUsername() { return saslUsername; }
    public void setSaslUsername(String saslUsername) { this.saslUsername = saslUsername; }

    public String getSaslPassword() { return saslPassword; }
    public void setSaslPassword(String saslPassword) { this.saslPassword = saslPassword; }

    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public Date getLastConnected() { return lastConnected; }
    public void setLastConnected(Date lastConnected) { this.lastConnected = lastConnected; }

    public Date getCreatedAt() { return createdAt; }
    public void setCreatedAt(Date createdAt) { this.createdAt = createdAt; }

    public Date getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Date updatedAt) { this.updatedAt = updatedAt; }

    /**
     * 获取 Bootstrap 服务器列表（用于 Kafka 客户端）
     * 支持多个 host（用逗号分隔），每个 host 都使用同一个 port
     * 派生字段，不参与 JSON 序列化
     */
    @JsonIgnore
    public String getBootstrapServers() {
        if (bootstrapHost == null || bootstrapHost.isEmpty()) {
            return "";
        }
        // 处理多个 host（逗号分隔）
        String[] hosts = bootstrapHost.split(",");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < hosts.length; i++) {
            if (i > 0) sb.append(",");
            String host = hosts[i].trim();
            // 如果 host 中已包含端口，直接使用
            if (host.contains(":")) {
                sb.append(host);
            } else {
                sb.append(host).append(":").append(bootstrapPort);
            }
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return String.format("%s (%s:%d)", name, bootstrapHost, bootstrapPort);
    }
}
