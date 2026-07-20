package com.kafka.manager.ui;

import com.kafka.manager.util.I18n;
import javafx.fxml.FXMLLoader;
import javafx.scene.layout.BorderPane;

import java.io.IOException;

/**
 * 主布局 UI 包装器
 */
public class MainLayout {
    private BorderPane root;

    public MainLayout() {
        try {
            FXMLLoader loader = new FXMLLoader(getClass().getResource(
                "/com/kafka/manager/fxml/MainLayout.fxml"), I18n.bundle());
            root = loader.load();
        } catch (IOException e) {
            e.printStackTrace();
            root = new BorderPane();
        }
    }

    public BorderPane getRoot() {
        return root;
    }
}
