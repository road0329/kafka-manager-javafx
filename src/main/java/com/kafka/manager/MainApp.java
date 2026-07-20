package com.kafka.manager;

import com.kafka.manager.ui.MainLayout;
import com.kafka.manager.util.ThemeManager;
import javafx.application.Application;
import javafx.scene.Scene;
import javafx.stage.Stage;

/**
 * Kafka Manager 主应用程序
 */
public class MainApp extends Application {

    private static MainApp instance;

    public static MainApp getInstance() {
        return instance;
    }

    @Override
    public void start(Stage primaryStage) {
        instance = this;

        try {
            MainLayout mainLayout = new MainLayout();
            Scene scene = new Scene(mainLayout.getRoot(), 1400, 900);

            // 通过 ThemeManager 挂载 base.css / dark.css，并跟踪 Scene 以便主题切换
            ThemeManager.register(scene);

            primaryStage.setTitle("Kafka Manager");
            primaryStage.setScene(scene);
            primaryStage.setMinWidth(1000);
            primaryStage.setMinHeight(700);
            primaryStage.show();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static void main(String[] args) {
        launch(args);
    }
}
