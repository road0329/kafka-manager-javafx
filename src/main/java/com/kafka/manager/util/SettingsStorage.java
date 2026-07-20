package com.kafka.manager.util;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.kafka.manager.model.AppSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

/**
 * 应用设置持久化：~/.kafka-manager/settings.json
 */
public class SettingsStorage {
    private static final Logger logger = LoggerFactory.getLogger(SettingsStorage.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    static {
        mapper.enable(SerializationFeature.INDENT_OUTPUT);
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    private static AppSettings cached;

    private static File file() {
        File dir = new File(System.getProperty("user.home"), ".kafka-manager");
        if (!dir.exists()) dir.mkdirs();
        return new File(dir, "settings.json");
    }

    /** 加载或返回默认设置（内存缓存） */
    public static synchronized AppSettings load() {
        if (cached != null) return cached;
        File f = file();
        if (!f.exists()) {
            cached = new AppSettings();
            return cached;
        }
        try {
            cached = mapper.readValue(f, AppSettings.class);
        } catch (Exception e) {
            logger.error("加载设置失败: {}", e.getMessage(), e);
            cached = new AppSettings();
        }
        return cached;
    }

    public static synchronized void save(AppSettings settings) {
        cached = settings;
        try {
            mapper.writeValue(file(), settings);
        } catch (Exception e) {
            logger.error("保存设置失败: {}", e.getMessage(), e);
        }
    }
}
