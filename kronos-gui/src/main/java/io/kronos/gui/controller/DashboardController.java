package io.kronos.gui.controller;

import io.kronos.gui.ClusterConfig;
import io.kronos.gui.http.ClusterHttpClient;
import io.kronos.gui.model.KvRow;
import io.kronos.gui.model.LogEntryView;
import io.kronos.gui.model.NodeStatus;
import io.kronos.gui.model.ReplicationRow;
import javafx.application.Platform;
import javafx.beans.property.ReadOnlyStringWrapper;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.fxml.FXML;
import javafx.fxml.FXMLLoader;
import javafx.scene.Node;
import javafx.scene.chart.LineChart;
import javafx.scene.chart.XYChart;
import javafx.scene.control.Alert;
import javafx.scene.control.Alert.AlertType;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.Label;
import javafx.scene.control.ListView;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableRow;
import javafx.scene.control.TableView;
import javafx.scene.control.TextArea;
import javafx.scene.control.TextField;
import javafx.scene.control.cell.PropertyValueFactory;
import javafx.scene.layout.VBox;

import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The dashboard's central controller. It polls every configured node every
 * {@value #POLL_INTERVAL_MS}ms on a background thread, then marshals UI updates
 * onto the JavaFX application thread:
 *
 * <ul>
 *   <li>one colour-coded {@link NodeCardController} per node</li>
 *   <li>a KV browser backed by the {@code /keys} HTTP API</li>
 *   <li>a live Raft log viewer (committed entries green, pending amber)</li>
 *   <li>a commit-index chart and chaos controls (kill the leader)</li>
 *   <li>a replication visualizer table (item 184)</li>
 *   <li>per-node chaos kill controls (item 185)</li>
 *   <li>a safe key browser with CAS editing (item 186)</li>
 * </ul>
 */
public final class DashboardController {

    private static final long POLL_INTERVAL_MS = 500;
    private static final int  MAX_CHART_POINTS = 60;
    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    // --- header / status bar ------------------------------------------------
    @FXML private Label termLabel;
    @FXML private Label leaderLabel;
    @FXML private Label statusLabel;
    @FXML private Label lastRefreshLabel;

    // --- node cards ---------------------------------------------------------
    @FXML private VBox nodeCardsContainer;

    // --- KV browser ---------------------------------------------------------
    @FXML private TextField keyField;
    @FXML private TextField valueField;
    @FXML private TableView<KvRow>           kvTable;
    @FXML private TableColumn<KvRow, String> keyCol;
    @FXML private TableColumn<KvRow, String> valueCol;

    // --- log viewer ---------------------------------------------------------
    @FXML private TableView<LogEntryView>           logTable;
    @FXML private TableColumn<LogEntryView, String> logIndexCol;
    @FXML private TableColumn<LogEntryView, String> logTermCol;
    @FXML private TableColumn<LogEntryView, String> logCmdCol;
    @FXML private TableColumn<LogEntryView, String> logStatusCol;

    // --- metrics ------------------------------------------------------------
    @FXML private LineChart<Number, Number> commitChart;

    // --- item 184: replication visualizer -----------------------------------
    @FXML private TableView<ReplicationRow>           replicationTable;
    @FXML private TableColumn<ReplicationRow, String> replNodeCol;
    @FXML private TableColumn<ReplicationRow, String> replRoleCol;
    @FXML private TableColumn<ReplicationRow, Long>   replMatchCol;
    @FXML private TableColumn<ReplicationRow, Long>   replNextCol;
    @FXML private TableColumn<ReplicationRow, Long>   replLagCol;
    @FXML private TableColumn<ReplicationRow, String> replStatusCol;

    // --- item 185: chaos controls -------------------------------------------
    @FXML private ListView<String> chaosNodeList;
    @FXML private Label            chaosStatusLabel;

    // --- item 186: key browser with safe editing ----------------------------
    @FXML private TextField   prefixField;
    @FXML private TextField   revisionField;
    @FXML private ListView<String> keyListView;
    @FXML private TextArea    valueEditor;
    @FXML private Button      saveButton;

    /** Tracks the raw bytes of the key loaded into valueEditor, for CAS. */
    private byte[] loadedValueBytes;
    /** Tracks which key is currently loaded into valueEditor. */
    private String loadedKey;

    private final ObservableList<KvRow>           kvData          = FXCollections.observableArrayList();
    private final ObservableList<LogEntryView>    logData         = FXCollections.observableArrayList();
    private final ObservableList<ReplicationRow>  replicationData = FXCollections.observableArrayList();
    private final ObservableList<String>          chaosNodes      = FXCollections.observableArrayList();
    private final ObservableList<String>          keyItems        = FXCollections.observableArrayList();

    private final XYChart.Series<Number, Number> commitSeries = new XYChart.Series<>();

    private final Map<String, NodeCardController> cards = new LinkedHashMap<>();
    // Written by the poller thread and read by the ops thread (onKillLeader), so it
    // must be concurrent — a plain HashMap shared across threads can corrupt on resize.
    private final Map<String, String> urlToNodeId = new java.util.concurrent.ConcurrentHashMap<>();

    private ClusterConfig      clusterConfig;
    private ClusterHttpClient  http;
    private ScheduledExecutorService poller;
    private ExecutorService          ops;

    private volatile String leaderUrl;
    private int chartTick;

    // -----------------------------------------------------------------------
    // FXML lifecycle
    // -----------------------------------------------------------------------

    @FXML
    private void initialize() {
        keyCol.setCellValueFactory(cd -> new ReadOnlyStringWrapper(cd.getValue().key()));
        valueCol.setCellValueFactory(cd -> new ReadOnlyStringWrapper(cd.getValue().value()));
        kvTable.setItems(kvData);

        logIndexCol.setCellValueFactory(cd -> new ReadOnlyStringWrapper(Long.toString(cd.getValue().index())));
        logTermCol.setCellValueFactory(cd -> new ReadOnlyStringWrapper(Long.toString(cd.getValue().term())));
        logCmdCol.setCellValueFactory(cd -> new ReadOnlyStringWrapper(cd.getValue().command()));
        logStatusCol.setCellValueFactory(cd ->
            new ReadOnlyStringWrapper(cd.getValue().committed() ? "committed" : "pending"));
        logTable.setItems(logData);
        logTable.setRowFactory(tv -> new TableRow<>() {
            @Override
            protected void updateItem(LogEntryView item, boolean empty) {
                super.updateItem(item, empty);
                if (empty || item == null) {
                    setStyle("");
                } else if (item.committed()) {
                    setStyle("-fx-background-color: #E1F5EE;");   // committed — green
                } else {
                    setStyle("-fx-background-color: #FAEEDA;");   // pending — amber
                }
            }
        });

        commitSeries.setName("Leader commit index");
        commitChart.getData().add(commitSeries);
        commitChart.setAnimated(false);
        commitChart.setCreateSymbols(false);

        // item 184: replication table
        replNodeCol.setCellValueFactory(new PropertyValueFactory<>("nodeId"));
        replRoleCol.setCellValueFactory(new PropertyValueFactory<>("role"));
        replMatchCol.setCellValueFactory(new PropertyValueFactory<>("matchIndex"));
        replNextCol.setCellValueFactory(new PropertyValueFactory<>("nextIndex"));
        replLagCol.setCellValueFactory(new PropertyValueFactory<>("lagMs"));
        replStatusCol.setCellValueFactory(new PropertyValueFactory<>("status"));
        replicationTable.setItems(replicationData);

        // item 185: chaos list
        chaosNodeList.setItems(chaosNodes);

        // item 186: key browser
        keyListView.setItems(keyItems);
        keyListView.getSelectionModel().selectedItemProperty().addListener(
            (obs, oldKey, newKey) -> {
                if (newKey != null) {
                    loadKeyValue(newKey);
                }
            });
    }

    // -----------------------------------------------------------------------
    // Wiring (called by Dashboard after FXML load)
    // -----------------------------------------------------------------------

    /** Builds a card per node and starts the polling loop. */
    public void start(ClusterConfig clusterConfig, ClusterHttpClient http) {
        this.clusterConfig = clusterConfig;
        this.http = http;

        for (String url : clusterConfig.nodeUrls()) {
            try {
                FXMLLoader loader = new FXMLLoader(
                    getClass().getResource("/io/kronos/gui/node-card.fxml"));
                Node cardNode = loader.load();
                NodeCardController controller = loader.getController();
                controller.update(NodeStatus.unreachable(url, url), 0);
                cards.put(url, controller);
                urlToNodeId.put(url, url);
                nodeCardsContainer.getChildren().add(cardNode);
            } catch (Exception e) {
                statusLabel.setText("Failed to build node card for " + url + ": " + e.getMessage());
            }
        }

        ops = Executors.newSingleThreadExecutor(daemon("kronos-gui-ops"));
        poller = Executors.newSingleThreadScheduledExecutor(daemon("kronos-gui-poller"));
        poller.scheduleAtFixedRate(this::pollCluster, 0, POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /** Stops background threads. Called when the window closes. */
    public void shutdown() {
        if (poller != null) {
            poller.shutdownNow();
        }
        if (ops != null) {
            ops.shutdownNow();
        }
    }

    // -----------------------------------------------------------------------
    // Polling
    // -----------------------------------------------------------------------

    private void pollCluster() {
        List<NodeStatus> statuses = new ArrayList<>();
        for (String url : clusterConfig.nodeUrls()) {
            try {
                NodeStatus status = http.fetchStatus(url);
                urlToNodeId.put(url, status.nodeId());
                statuses.add(status);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                statuses.add(NodeStatus.unreachable(url, urlToNodeId.getOrDefault(url, url)));
            }
        }

        NodeStatus leader = statuses.stream()
            .filter(s -> s.reachable() && s.isLeader())
            .findFirst()
            .orElse(null);
        leaderUrl = leader != null ? leader.baseUrl() : null;

        long maxCommit = statuses.stream()
            .filter(NodeStatus::reachable)
            .mapToLong(NodeStatus::commitIndex)
            .max()
            .orElse(0);

        List<LogEntryView> log = List.of();
        if (leaderUrl != null) {
            try {
                log = http.fetchLog(leaderUrl);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log = List.of();
            }
        }

        List<LogEntryView> finalLog = log;
        NodeStatus finalLeader = leader;
        Platform.runLater(() -> applyPoll(statuses, finalLeader, maxCommit, finalLog));
    }

    private void applyPoll(List<NodeStatus> statuses,
                           NodeStatus leader,
                           long maxCommit,
                           List<LogEntryView> log) {
        for (NodeStatus status : statuses) {
            NodeCardController card = cards.get(status.baseUrl());
            if (card != null) {
                double progress = maxCommit == 0 ? 0 : status.commitIndex() / (double) maxCommit;
                card.update(status, progress);
            }
        }

        if (leader != null) {
            termLabel.setText("Term: " + leader.term());
            leaderLabel.setText("Leader: " + leader.nodeId());
            statusLabel.setText("Connected — " + reachableCount(statuses) + "/" + statuses.size() + " nodes up");
        } else {
            long up = reachableCount(statuses);
            long maxTerm = statuses.stream().mapToLong(NodeStatus::term).max().orElse(0);
            termLabel.setText("Term: " + maxTerm);
            leaderLabel.setText("Leader: — (no leader)");
            statusLabel.setText(up == 0 ? "Disconnected — no nodes reachable"
                                        : "No leader — election in progress (" + up + "/" + statuses.size() + " up)");
        }

        logData.setAll(log);
        appendChartPoint(maxCommit);
        lastRefreshLabel.setText("Last refresh: " + LocalTime.now().format(TIME_FMT));

        // item 184: update replication table from the leader's peer list
        updateReplicationTable(statuses, leader);

        // item 185: refresh chaos node list
        updateChaosNodeList();
    }

    // -----------------------------------------------------------------------
    // Item 184 — Replication visualizer
    // -----------------------------------------------------------------------

    private void updateReplicationTable(List<NodeStatus> statuses, NodeStatus leader) {
        // Build rows: each reachable status gets a row;
        // the leader's peer list supplies matchIndex/nextIndex/lagMs.
        List<ReplicationRow> rows = new ArrayList<>();

        for (NodeStatus status : statuses) {
            String nodeId = status.nodeId();
            String role   = status.role();
            // Default replication info (shown for nodes not visible in the leader's peer list)
            long matchIdx = 0;
            long nextIdx  = 0;
            long lagMs    = -1;

            if (leader != null) {
                // Try to find this node in the leader's peer view
                for (io.kronos.gui.model.PeerView pv : leader.peers()) {
                    if (pv.nodeId().equals(nodeId)) {
                        matchIdx = pv.matchIndex();
                        nextIdx  = pv.nextIndex();
                        lagMs    = pv.lagMs();
                        break;
                    }
                }
            }

            String statusStr = lagIndicator(lagMs, status.reachable());
            rows.add(new ReplicationRow(nodeId, role, matchIdx, nextIdx, lagMs, statusStr));
        }

        replicationData.setAll(rows);
    }

    private static String lagIndicator(long lagMs, boolean reachable) {
        if (!reachable) {
            return "UNREACHABLE";
        }
        if (lagMs < 0) {
            return "never seen";
        }
        if (lagMs < 200) {
            return "OK";
        }
        if (lagMs < 1000) {
            return "SLOW";
        }
        return "LAGGING";
    }

    // -----------------------------------------------------------------------
    // Item 185 — Chaos controls
    // -----------------------------------------------------------------------

    private void updateChaosNodeList() {
        List<String> urls = new ArrayList<>(clusterConfig.nodeUrls());
        // Only update if the list changed to avoid losing selection
        if (!chaosNodes.equals(urls)) {
            chaosNodes.setAll(urls);
        }
    }

    @FXML
    private void onKillSelectedNode() {
        String target = chaosNodeList.getSelectionModel().getSelectedItem();
        if (target == null) {
            chaosStatusLabel.setText("Select a node first.");
            return;
        }
        String nodeId = urlToNodeId.getOrDefault(target, target);

        Alert confirm = new Alert(AlertType.CONFIRMATION,
            "Kill node " + nodeId + " at " + target + "?",
            ButtonType.OK, ButtonType.CANCEL);
        confirm.setTitle("Confirm kill");
        confirm.setHeaderText(null);
        Optional<ButtonType> result = confirm.showAndWait();
        if (result.isEmpty() || result.get() != ButtonType.OK) {
            chaosStatusLabel.setText("Cancelled.");
            return;
        }

        chaosStatusLabel.setText("Killing " + nodeId + "…");
        ops.execute(() -> {
            try {
                int code = http.kill(target);
                Platform.runLater(() ->
                    chaosStatusLabel.setText("Kill " + nodeId + " — HTTP " + code));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                Platform.runLater(() ->
                    chaosStatusLabel.setText("Kill failed: " + e.getMessage()));
            }
        });
    }

    // -----------------------------------------------------------------------
    // Item 186 — Key browser with safe editing
    // -----------------------------------------------------------------------

    @FXML
    private void onKeySearch() {
        String prefix = prefixField.getText();
        if (prefix == null) {
            prefix = "";
        }
        String finalPrefix = prefix;
        String readUrl = readableUrl();
        if (readUrl == null) {
            statusLabel.setText("Key search: no node available");
            return;
        }

        String revText = revisionField.getText();
        Long atRev = null;
        if (revText != null && !revText.isBlank()) {
            try {
                atRev = Long.parseLong(revText.trim());
                if (atRev < 0) {
                    statusLabel.setText("Key search: revision must be >= 0");
                    return;
                }
            } catch (NumberFormatException e) {
                statusLabel.setText("Key search: invalid revision number");
                return;
            }
        }
        Long finalAtRev = atRev;

        // Disable save button if time-traveling (revision is set)
        saveButton.setDisable(finalAtRev != null);

        ops.execute(() -> {
            try {
                List<String> keys = http.listKeys(readUrl, finalPrefix, 100, finalAtRev);
                Platform.runLater(() -> {
                    keyItems.setAll(keys);
                    loadedKey = null;
                    loadedValueBytes = null;
                    valueEditor.clear();
                });
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                Platform.runLater(() ->
                    statusLabel.setText("Key search failed: " + e.getMessage()));
            }
        });
    }

    private void loadKeyValue(String key) {
        String readUrl = readableUrl();
        if (readUrl == null) {
            return;
        }
        String revText = revisionField.getText();
        Long atRev = null;
        if (revText != null && !revText.isBlank()) {
            try {
                atRev = Long.parseLong(revText.trim());
            } catch (NumberFormatException e) {
                // ignore, onKeySearch already verified it
            }
        }
        Long finalAtRev = atRev;
        ops.execute(() -> {
            try {
                byte[] bytes = http.getBytes(readUrl, key, finalAtRev);
                Platform.runLater(() -> {
                    loadedKey = key;
                    loadedValueBytes = bytes;
                    if (bytes == null) {
                        valueEditor.setText("(not found)");
                    } else {
                        valueEditor.setText(new String(bytes, StandardCharsets.UTF_8));
                    }
                });
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                Platform.runLater(() ->
                    statusLabel.setText("Load key failed: " + e.getMessage()));
            }
        });
    }

    @FXML
    private void onKeySave() {
        String key = loadedKey;
        if (key == null) {
            statusLabel.setText("Save: select a key first");
            return;
        }
        String writeUrl = leaderUrl;
        if (writeUrl == null) {
            statusLabel.setText("Save: no leader available");
            return;
        }
        byte[] expected = loadedValueBytes;
        byte[] newValue = valueEditor.getText() == null
                          ? new byte[0]
                          : valueEditor.getText().getBytes(StandardCharsets.UTF_8);
        ops.execute(() -> {
            try {
                int code = http.cas(writeUrl, key, expected, newValue);
                Platform.runLater(() -> {
                    if (code == 200) {
                        loadedValueBytes = newValue;
                        statusLabel.setText("CAS " + key + " — committed");
                    } else {
                        statusLabel.setText("CAS " + key + " — HTTP " + code
                            + " (value may have changed; reload key)");
                    }
                });
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                Platform.runLater(() ->
                    statusLabel.setText("CAS failed: " + e.getMessage()));
            }
        });
    }

    // -----------------------------------------------------------------------
    // KV browser actions
    // -----------------------------------------------------------------------

    @FXML
    private void onPut() {
        String key = keyField.getText();
        String value = valueField.getText();
        if (key == null || key.isBlank()) {
            statusLabel.setText("PUT: key required");
            return;
        }
        runOnLeader("PUT " + key, url -> {
            int code = http.put(url, key, value == null ? "" : value);
            Platform.runLater(() -> {
                if (code == 200) {
                    upsertKv(new KvRow(key, value == null ? "" : value));
                    statusLabel.setText("PUT " + key + " — committed");
                } else {
                    statusLabel.setText("PUT " + key + " — HTTP " + code);
                }
            });
        });
    }

    @FXML
    private void onGet() {
        String key = keyField.getText();
        if (key == null || key.isBlank()) {
            statusLabel.setText("GET: key required");
            return;
        }
        // Reads are linearizable on the leader; target it if known, else any node.
        runOnReadable("GET " + key, url -> {
            String value = http.get(url, key);
            Platform.runLater(() -> {
                if (value == null) {
                    removeKv(key);
                    statusLabel.setText("GET " + key + " — not found");
                } else {
                    valueField.setText(value);
                    upsertKv(new KvRow(key, value));
                    statusLabel.setText("GET " + key + " — ok");
                }
            });
        });
    }

    @FXML
    private void onDelete() {
        String key = keyField.getText();
        if (key == null || key.isBlank()) {
            statusLabel.setText("DELETE: key required");
            return;
        }
        runOnLeader("DELETE " + key, url -> {
            int code = http.delete(url, key);
            Platform.runLater(() -> {
                if (code == 200) {
                    removeKv(key);
                    statusLabel.setText("DELETE " + key + " — committed");
                } else {
                    statusLabel.setText("DELETE " + key + " — HTTP " + code);
                }
            });
        });
    }

    @FXML
    private void onRefresh() {
        if (poller != null) {
            poller.execute(this::pollCluster);
        }
    }

    @FXML
    private void onKillLeader() {
        String target = leaderUrl;
        if (target == null) {
            statusLabel.setText("Kill: no leader to kill");
            return;
        }
        String leaderId = urlToNodeId.getOrDefault(target, target);
        statusLabel.setText("Killing leader " + leaderId + " — watching re-election…");
        ops.execute(() -> {
            try {
                http.kill(target);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                Platform.runLater(() -> statusLabel.setText("Kill failed: " + e.getMessage()));
            }
        });
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /** Runs a write against the current leader, redirecting failures to the status bar. */
    private void runOnLeader(String label, HttpAction action) {
        String url = leaderUrl;
        if (url == null) {
            statusLabel.setText(label + ": no leader available");
            return;
        }
        submit(label, url, action);
    }

    /** Runs a read against the leader if known, otherwise the first node. */
    private void runOnReadable(String label, HttpAction action) {
        String url = readableUrl();
        if (url == null) {
            statusLabel.setText(label + ": no node available");
            return;
        }
        submit(label, url, action);
    }

    /** Returns the best URL for stale reads: leader if known, else first configured node. */
    private String readableUrl() {
        String url = leaderUrl;
        if (url == null && !clusterConfig.nodeUrls().isEmpty()) {
            url = clusterConfig.nodeUrls().get(0);
        }
        return url;
    }

    private void submit(String label, String url, HttpAction action) {
        ops.execute(() -> {
            try {
                action.run(url);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                Platform.runLater(() -> statusLabel.setText(label + " failed: " + e.getMessage()));
            }
        });
    }

    private void upsertKv(KvRow row) {
        removeKv(row.key());
        kvData.add(row);
    }

    private void removeKv(String key) {
        kvData.removeIf(r -> r.key().equals(key));
    }

    private void appendChartPoint(long commitIndex) {
        commitSeries.getData().add(new XYChart.Data<>(chartTick++, commitIndex));
        if (commitSeries.getData().size() > MAX_CHART_POINTS) {
            commitSeries.getData().remove(0);
        }
    }

    private static long reachableCount(List<NodeStatus> statuses) {
        return statuses.stream().filter(NodeStatus::reachable).count();
    }

    private static java.util.concurrent.ThreadFactory daemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        };
    }

    @FunctionalInterface
    private interface HttpAction {
        void run(String url) throws Exception;
    }
}
