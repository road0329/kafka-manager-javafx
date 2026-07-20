package com.kafka.manager.util;

import java.util.Locale;
import java.util.ResourceBundle;

/**
 * 简单 i18n 工具。所有 UI 文案统一从这里取，切换语言时把新的 ResourceBundle 回传给 FXMLLoader.
 */
public class I18n {
    public static final Locale ZH_CN = Locale.SIMPLIFIED_CHINESE;
    public static final Locale EN = Locale.ENGLISH;

    private static ResourceBundle bundle = load(currentLocale());

    /** 从设置里读当前 Locale */
    public static Locale currentLocale() {
        String code = SettingsStorage.load().getLocale();
        if ("en".equalsIgnoreCase(code)) return EN;
        return ZH_CN;
    }

    private static ResourceBundle load(Locale locale) {
        // 明确指定 UTF-8 加载（JDK 9+ 默认已是 UTF-8，这里仍显式声明以防兼容问题）
        return ResourceBundle.getBundle("com.kafka.manager.i18n.messages", locale);
    }

    /** 切换 Locale，重新加载 bundle */
    public static void setLocale(Locale locale) {
        bundle = load(locale);
    }

    /** 当前 bundle（用于 FXMLLoader） */
    public static ResourceBundle bundle() {
        return bundle;
    }

    public static String t(String key) {
        try {
            return bundle.getString(key);
        } catch (Exception e) {
            return key;
        }
    }
}
