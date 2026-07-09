package io.kronos.server.auth;

import java.util.Set;

public record PolicyRule(String prefix, Set<Permission> permissions) {}
