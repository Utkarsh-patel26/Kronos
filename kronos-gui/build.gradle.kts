// kronos-gui: JavaFX dashboard. Depends on common and server.
plugins {
    application
    id("org.openjfx.javafxplugin") version "0.1.0"
}

dependencies {
    implementation(project(":kronos-common"))
    implementation(project(":kronos-server"))
}

javafx {
    version = "21.0.4"
    modules = listOf("javafx.controls", "javafx.fxml")
}

application {
    mainClass.set("io.kronos.gui.Launcher")
}
