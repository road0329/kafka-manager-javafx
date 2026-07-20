package com.kafka.manager;

import com.kafka.manager.ui.MainLayout;
import com.kafka.manager.util.ThemeManager;
import javafx.application.Application;
import javafx.scene.Scene;
import javafx.scene.image.Image;
import javafx.stage.Stage;

/**
 * Kafka Manager 主应用程序
 */
public class MainApp extends Application {

    private static MainApp instance;

    /** 供任何窗口/对话框复用的应用图标（不同尺寸从大到小，JavaFX 会自动挑合适的） */
    private static final String[] ICON_PATHS = {
        "/com/kafka/manager/icons/app-icon-512.png",
        "/com/kafka/manager/icons/app-icon-256.png",
        "/com/kafka/manager/icons/app-icon-128.png",
        "/com/kafka/manager/icons/app-icon-64.png",
        "/com/kafka/manager/icons/app-icon-48.png",
        "/com/kafka/manager/icons/app-icon-32.png",
        "/com/kafka/manager/icons/app-icon-16.png",
    };

    public static MainApp getInstance() {
        return instance;
    }

    /** 给指定 Stage 挂上多尺寸应用图标（macOS dock / Windows 任务栏都会用它） */
    public static void applyIcons(Stage stage) {
        if (stage == null) return;
        for (String path : ICON_PATHS) {
            java.io.InputStream in = MainApp.class.getResourceAsStream(path);
            if (in != null) stage.getIcons().add(new Image(in));
        }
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
            applyIcons(primaryStage);
            primaryStage.show();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static void main(String[] args) {
        launch(args);
    }
}
