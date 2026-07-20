package com.kafka.manager.model;

/**
 * 应用级设置（主题、语言等），持久化到 ~/.kafka-manager/settings.json
 */
public class AppSettings {
    /** 主题：LIGHT / DARK */
    private String theme = "LIGHT";
    /** 语言：zh_CN / en */
    private String locale = "zh_CN";

    public AppSettings() {}

    public String getTheme() { return theme; }
    public void setTheme(String theme) { this.theme = theme; }

    public String getLocale() { return locale; }
    public void setLocale(String locale) { this.locale = locale; }
}
