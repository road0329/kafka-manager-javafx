package com.kafka.manager.util;

import com.kafka.manager.model.AppSettings;
import javafx.scene.Scene;

import java.util.HashSet;
import java.util.Set;

/**
 * 主题管理：把 style.css / dark.css 挂到 Scene 上。
 * 通过弱引用集合追踪所有已注册的 Scene，切换主题时统一刷新。
 */
public class ThemeManager {
    public static final String LIGHT = "LIGHT";
    public static final String DARK = "DARK";

    private static final Set<Scene> scenes = new HashSet<>();
    private static String currentTheme = SettingsStorage.load().getTheme();

    private static String baseCss() {
        return ThemeManager.class.getResource("/com/kafka/manager/css/style.css").toExternalForm();
    }

    private static String darkCss() {
        return ThemeManager.class.getResource("/com/kafka/manager/css/dark.css").toExternalForm();
    }

    /** 把 Scene 加入主题管理，会立即应用当前主题 */
    public static void register(Scene scene) {
        if (scene == null) return;
        scenes.add(scene);
        apply(scene, currentTheme);
    }

    /** 切换主题并刷新所有已注册的 Scene */
    public static void setTheme(String theme) {
        currentTheme = theme;
        AppSettings s = SettingsStorage.load();
        s.setTheme(theme);
        SettingsStorage.save(s);
        for (Scene sc : scenes) apply(sc, theme);
    }

    public static String currentTheme() {
        return currentTheme;
    }

    private static void apply(Scene scene, String theme) {
        // 幂等挂载 base css
        String base = baseCss();
        if (!scene.getStylesheets().contains(base)) {
            scene.getStylesheets().add(base);
        }
        String dark = darkCss();
        if (DARK.equals(theme)) {
            if (!scene.getStylesheets().contains(dark)) scene.getStylesheets().add(dark);
        } else {
            scene.getStylesheets().remove(dark);
        }
    }
}
