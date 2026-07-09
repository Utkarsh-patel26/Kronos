package io.kronos.gui;

/**
 * Process entry point for the dashboard.
 *
 * <p>This class deliberately does <em>not</em> extend {@link javafx.application.Application}.
 * Launching JavaFX through a separate, non-Application main class lets the app
 * run from the plain classpath (the well-known workaround for the "JavaFX runtime
 * components are missing" error), so the build does not need the JavaFX module
 * path wired up.
 *
 * <pre>
 * Usage: kronos-gui [nodeUrl ...]
 *   nodeUrl   HTTP base URL of a node, e.g. http://127.0.0.1:8001
 *             (defaults to local nodes on ports 8001-8003)
 * </pre>
 */
public final class Launcher {

    private Launcher() {}

    public static void main(String[] args) {
        Dashboard.launchApp(args);
    }
}
