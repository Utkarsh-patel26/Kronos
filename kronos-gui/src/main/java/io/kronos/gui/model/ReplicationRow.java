package io.kronos.gui.model;

import javafx.beans.property.SimpleLongProperty;
import javafx.beans.property.SimpleStringProperty;

/**
 * Observable row model for the Replication tab's TableView.
 * Each row represents one peer's replication state as seen by the current leader.
 */
public final class ReplicationRow {

    private final SimpleStringProperty nodeId     = new SimpleStringProperty();
    private final SimpleStringProperty role       = new SimpleStringProperty();
    private final SimpleLongProperty   matchIndex = new SimpleLongProperty();
    private final SimpleLongProperty   nextIndex  = new SimpleLongProperty();
    private final SimpleLongProperty   lagMs      = new SimpleLongProperty();
    private final SimpleStringProperty status     = new SimpleStringProperty();

    public ReplicationRow(String nodeId, String role,
                          long matchIndex, long nextIndex,
                          long lagMs, String status) {
        this.nodeId.set(nodeId);
        this.role.set(role);
        this.matchIndex.set(matchIndex);
        this.nextIndex.set(nextIndex);
        this.lagMs.set(lagMs);
        this.status.set(status);
    }

    // --- property accessors used by PropertyValueFactory --------------------

    public SimpleStringProperty nodeIdProperty()     { return nodeId; }
    public SimpleStringProperty roleProperty()       { return role; }
    public SimpleLongProperty   matchIndexProperty() { return matchIndex; }
    public SimpleLongProperty   nextIndexProperty()  { return nextIndex; }
    public SimpleLongProperty   lagMsProperty()      { return lagMs; }
    public SimpleStringProperty statusProperty()     { return status; }

    // --- plain getters -------------------------------------------------------

    public String getNodeId()     { return nodeId.get(); }
    public String getRole()       { return role.get(); }
    public long   getMatchIndex() { return matchIndex.get(); }
    public long   getNextIndex()  { return nextIndex.get(); }
    public long   getLagMs()      { return lagMs.get(); }
    public String getStatus()     { return status.get(); }

    // --- plain setters (used when refreshing rows in-place) -----------------

    public void setRole(String v)      { role.set(v); }
    public void setMatchIndex(long v)  { matchIndex.set(v); }
    public void setNextIndex(long v)   { nextIndex.set(v); }
    public void setLagMs(long v)       { lagMs.set(v); }
    public void setStatus(String v)    { status.set(v); }
}
