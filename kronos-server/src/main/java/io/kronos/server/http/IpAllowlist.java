package io.kronos.server.http;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * Item 164 — IP allowlist for admin and debug endpoints. Supports exact IP
 * matches only (no CIDR blocks) for simplicity; loopback addresses are always
 * allowed regardless of the configured list so a co-located operator can always
 * reach {@code /admin} even with an empty list. An empty or absent
 * {@code kronos.admin.allowed.ips} property means "allow all".
 */
public final class IpAllowlist {

    private final List<InetAddress> allowed;
    private final boolean           allowAll;

    /**
     * Builds an allowlist from a comma-separated string of IP addresses. A null
     * or empty string means "allow all". Unresolvable entries are logged and
     * skipped rather than crashing startup.
     */
    public IpAllowlist(String csv) {
        if (csv == null || csv.isBlank()) {
            allowed  = List.of();
            allowAll = true;
            return;
        }
        List<InetAddress> list = new ArrayList<>();
        for (String part : csv.split(",")) {
            String ip = part.strip();
            if (ip.isEmpty()) {
                continue;
            }
            try {
                list.add(InetAddress.getByName(ip));
            } catch (UnknownHostException e) {
                // Skip bad entry — fail open rather than crash
            }
        }
        allowed  = List.copyOf(list);
        allowAll = false;
    }

    /**
     * Returns {@code true} if {@code addr} is permitted to reach admin endpoints.
     * Loopback addresses are always allowed. When the configured list is empty
     * (no system property set), every address is allowed.
     */
    public boolean isAllowed(InetAddress addr) {
        if (addr == null) {
            return true; // can't tell — allow
        }
        if (addr.isLoopbackAddress()) {
            return true; // always allow loopback
        }
        if (allowAll) {
            return true;
        }
        for (InetAddress a : allowed) {
            if (a.equals(addr)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds an {@link IpAllowlist} from the system property
     * {@code kronos.admin.allowed.ips}, falling back to env var
     * {@code KRONOS_ADMIN_ALLOWED_IPS}, then to allow-all if neither is set.
     */
    public static IpAllowlist fromSystemProperty() {
        String prop = System.getProperty("kronos.admin.allowed.ips");
        if (prop == null || prop.isBlank()) {
            prop = System.getenv("KRONOS_ADMIN_ALLOWED_IPS");
        }
        return new IpAllowlist(prop);
    }
}
