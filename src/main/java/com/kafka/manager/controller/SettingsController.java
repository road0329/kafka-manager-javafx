package com.kafka.manager.controller;

import com.kafka.manager.model.AppSettings;
import com.kafka.manager.model.Cluster;
import com.kafka.manager.ui.MainLayout;
import com.kafka.manager.util.I18n;
import com.kafka.manager.util.SettingsStorage;
import com.kafka.manager.util.ThemeManager;
import javafx.collections.FXCollections;
import javafx.fxml.FXML;
import javafx.scene.Scene;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Label;
import javafx.util.StringConverter;

/**
 * Settings 控制器 —— 主题 / 语言切换
 *
 * - 主题切换即时生效（ThemeManager 会刷新所有已注册的 Scene）
 * - 语言切换保存后提示"重启后完全生效"（大部分 FXML 目前未使用 %key 绑定）
 */
public class SettingsController implements ClusterAware {
    @FXML private ComboBox<String> themeCombo;
    @FXML private ComboBox<String> langCombo;
    @FXML private Label savedHint;

    private static final String THEME_LIGHT = "LIGHT";
    private static final String THEME_DARK  = "DARK";
    private static final String LANG_ZH = "zh_CN";
    private static final String LANG_EN = "en";

    private Cluster cluster;

    @Override
    public void setCluster(Cluster cluster) {
        this.cluster = cluster;
    }

    @FXML
    public void initialize() {
        AppSettings settings = SettingsStorage.load();

        if (themeCombo != null) {
            themeCombo.setItems(FXCollections.observableArrayList(THEME_LIGHT, THEME_DARK));
            themeCombo.setConverter(new StringConverter<>() {
                @Override public String toString(String key) {
                    if (key == null) return "";
                    return I18n.t(THEME_LIGHT.equals(key) ? "settings.theme.light" : "settings.theme.dark");
                }
                @Override public String fromString(String s) { return null; }
            });
            themeCombo.getSelectionModel().select(settings.getTheme());
        }

        if (langCombo != null) {
            langCombo.setItems(FXCollections.observableArrayList(LANG_ZH, LANG_EN));
            langCombo.setConverter(new StringConverter<>() {
                @Override public String toString(String key) {
                    if (key == null) return "";
                    return I18n.t(LANG_ZH.equals(key) ? "settings.lang.zh_CN" : "settings.lang.en");
                }
                @Override public String fromString(String s) { return null; }
            });
            langCombo.getSelectionModel().select(settings.getLocale());
        }
    }

    @FXML
    private void onSave() {
        AppSettings settings = SettingsStorage.load();

        String theme = themeCombo != null ? themeCombo.getValue() : settings.getTheme();
        String lang = langCombo != null ? langCombo.getValue() : settings.getLocale();

        boolean langChanged = lang != null && !lang.equals(settings.getLocale());
        boolean themeChanged = theme != null && !theme.equals(settings.getTheme());

        if (theme != null) settings.setTheme(theme);
        if (lang != null) settings.setLocale(lang);
        SettingsStorage.save(settings);

        // 主题：立即刷新
        if (themeChanged && theme != null) {
            ThemeManager.setTheme(theme);
        }

        if (savedHint != null) savedHint.setText(I18n.t("settings.saved"));

        // 语言：切换 Locale 并原地重建 MainLayout 根节点
        if (langChanged && lang != null) {
            I18n.setLocale(LANG_EN.equals(lang) ? I18n.EN : I18n.ZH_CN);
            Scene scene = savedHint != null ? savedHint.getScene() : null;
            if (scene != null) {
                MainLayout fresh = new MainLayout();
                scene.setRoot(fresh.getRoot());
                // 新 scene root 已挂载，主题继续沿用（stylesheets 属于 Scene 不受 root 影响）
            }
        }
    }
}
