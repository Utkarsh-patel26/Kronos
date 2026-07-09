package io.kronos.server.script;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Stack;

/**
 * Deterministic sandboxed stack-based script interpreter (Item 149).
 * Supports space-separated tokens:
 * - "GET": pops key, gets from store, pushes value.
 * - "PUT": pops key, pops value, saves to store.
 * - "DEL": pops key, removes from store.
 * - "ADD": pops b, pops a, pushes numeric sum or string concatenation.
 * - "EQ": pops b, pops a, pushes boolean check.
 * - String literal: "value" or value (pushed onto stack).
 */
public final class ScriptEngine {

    private ScriptEngine() {}

    public static void execute(String script, Map<String, byte[]> store) {
        if (script == null || script.isBlank()) return;

        Stack<String> stack = new Stack<>();
        String[] tokens = script.trim().split("\\s+");
        int i = 0;

        while (i < tokens.length) {
            String token = tokens[i];
            if (token.isEmpty()) {
                i++;
                continue;
            }

            switch (token) {
                case "GET" -> {
                    if (stack.size() < 1) break;
                    String k = stack.pop();
                    byte[] v = store.get(k);
                    stack.push(v == null ? "" : new String(v, StandardCharsets.UTF_8));
                }
                case "PUT" -> {
                    if (stack.size() < 2) break;
                    String k = stack.pop();
                    String v = stack.pop();
                    store.put(k, v.getBytes(StandardCharsets.UTF_8));
                }
                case "DEL" -> {
                    if (stack.size() < 1) break;
                    String k = stack.pop();
                    store.remove(k);
                }
                case "ADD" -> {
                    if (stack.size() < 2) break;
                    String b = stack.pop();
                    String a = stack.pop();
                    try {
                        double da = Double.parseDouble(a);
                        double db = Double.parseDouble(b);
                        stack.push(String.valueOf(da + db));
                    } catch (NumberFormatException e) {
                        stack.push(a + b);
                    }
                }
                case "EQ" -> {
                    if (stack.size() < 2) break;
                    String b = stack.pop();
                    String a = stack.pop();
                    stack.push(String.valueOf(a.equals(b)));
                }
                default -> {
                    if (token.startsWith("\"") && token.endsWith("\"") && token.length() >= 2) {
                        stack.push(token.substring(1, token.length() - 1));
                    } else {
                        stack.push(token);
                    }
                }
            }
            i++;
        }
    }
}
