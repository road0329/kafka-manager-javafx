package com.kafka.manager.model;

/**
 * Topic 配置项
 */
public class TopicConfig {
    private String name;
    private String value;
    private boolean readOnly;
    private String source; // STATIC, DYNAMIC, DEFAULT

    public TopicConfig() {}

    public TopicConfig(String name, String value, boolean readOnly, String source) {
        this.name = name;
        this.value = value;
        this.readOnly = readOnly;
        this.source = source;
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }

    public boolean isReadOnly() { return readOnly; }
    public void setReadOnly(boolean readOnly) { this.readOnly = readOnly; }

    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
}
