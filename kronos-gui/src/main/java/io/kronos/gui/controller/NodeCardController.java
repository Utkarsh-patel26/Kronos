package io.kronos.gui.controller;

import io.kronos.gui.model.NodeStatus;
import javafx.fxml.FXML;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressBar;
import javafx.scene.layout.VBox;
import javafx.scene.paint.Color;
import javafx.scene.shape.Circle;

/**
 * Controls a single node card: role, term, indices, a colour-coded status dot,
 * and a replication progress bar. Colours follow the Raft role (green leader,
 * blue follower, amber candidate, red unreachable).
 */
public final class NodeCardController {

    private static final String LEADER_COLOR    = "#1D9E75";
    private static final String FOLLOWER_COLOR  = "#378ADD";
    private static final String CANDIDATE_COLOR = "#BA7517";
    private static final String UNKNOWN_COLOR   = "#E24B4A";

    @FXML private VBox        card;
    @FXML private Label       idLabel;
    @FXML private Label       roleLabel;
    @FXML private Label       termLabel;
    @FXML private Label       commitIndexLabel;
    @FXML private Label       appliedLabel;
    @FXML private Circle      statusIndicator;
    @FXML private ProgressBar replicationBar;

    /**
     * Updates the card from a freshly polled status.
     *
     * @param status   the node's reported state
     * @param progress replication progress in [0, 1] (this node's commit index
     *                 relative to the furthest-ahead node)
     */
    public void update(NodeStatus status, double progress) {
        String color = colorFor(status.role());
        idLabel.setText(status.nodeId());
        roleLabel.setText(status.reachable() ? status.role() : "UNREACHABLE");
        termLabel.setText("Term " + status.term());
        commitIndexLabel.setText("Commit: " + status.commitIndex());
        appliedLabel.setText("Applied: " + status.lastApplied());

        statusIndicator.setFill(Color.web(color));
        card.setStyle("-fx-border-color: " + color + ";");
        card.setOpacity(status.reachable() ? 1.0 : 0.55);

        double clamped = Double.isNaN(progress) ? 0 : Math.max(0, Math.min(1, progress));
        replicationBar.setProgress(status.reachable() ? clamped : 0);
    }

    private static String colorFor(String role) {
        return switch (role) {
            case "LEADER"    -> LEADER_COLOR;
            case "FOLLOWER"  -> FOLLOWER_COLOR;
            case "CANDIDATE" -> CANDIDATE_COLOR;
            default          -> UNKNOWN_COLOR;
        };
    }
}
