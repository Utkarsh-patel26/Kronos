package io.kronos.gui;

import io.kronos.gui.controller.DashboardController;
import io.kronos.gui.http.ClusterHttpClient;
import javafx.application.Application;
import javafx.fxml.FXMLLoader;
import javafx.scene.Parent;
import javafx.scene.Scene;
import javafx.stage.Stage;

import java.time.Duration;

/**
 * JavaFX {@link Application} that loads the dashboard FXML, wires the controller
 * to the cluster, and shows the main window. Launched via {@link Launcher} so it
 * can run from the classpath.
 */
public final class Dashboard extends Application {

    /** Per-request HTTP timeout — short, so an unreachable node fails the poll quickly. */
    private static final Duration HTTP_TIMEOUT = Duration.ofMillis(400);

    static void launchApp(String[] args) {
        Application.launch(Dashboard.class, args);
    }

    @Override
    public void start(Stage stage) throws Exception {
        ClusterConfig clusterConfig =
            ClusterConfig.from(getParameters().getRaw().toArray(new String[0]));

        FXMLLoader loader = new FXMLLoader(resource("dashboard.fxml"));
        Parent root = loader.load();
        DashboardController controller = loader.getController();
        controller.start(clusterConfig, new ClusterHttpClient(HTTP_TIMEOUT));

        Scene scene = new Scene(root, 1120, 720);
        scene.getStylesheets().add(resource("dashboard.css").toExternalForm());

        stage.setTitle("Kronos Dashboard");
        stage.setScene(scene);
        stage.setOnHidden(e -> controller.shutdown());
        stage.show();
    }

    private static java.net.URL resource(String name) {
        java.net.URL url = Dashboard.class.getResource("/io/kronos/gui/" + name);
        if (url == null) {
            throw new IllegalStateException("missing GUI resource: " + name);
        }
        return url;
    }
}
