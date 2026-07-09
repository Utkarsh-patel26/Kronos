package io.kronos.common.test;

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Item 183 — retry extension for flaky-test quarantine.
 * Annotate a test class or method with {@code @ExtendWith(RetryExtension.class)}
 * and the test method with {@code @Retry(times=N)} to allow up to N re-tries on failure.
 *
 * <p>Usage:
 * <pre>{@code
 * @ExtendWith(RetryExtension.class)
 * class MyTest {
 *     @Test @Retry(times = 3)
 *     void flakyOperation() { ... }
 * }
 * }</pre>
 */
public final class RetryExtension implements TestExecutionExceptionHandler {

    /** Marks a test method as retry-eligible due to known intermittent failures. */
    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface Retry {
        /** Maximum additional attempts after the first failure (default 2). */
        int times() default 2;
    }

    private static final ExtensionContext.Namespace NS =
        ExtensionContext.Namespace.create(RetryExtension.class);

    @Override
    public void handleTestExecutionException(ExtensionContext ctx, Throwable throwable)
            throws Throwable {
        Retry retry = ctx.getRequiredTestMethod().getAnnotation(Retry.class);
        if (retry == null) {
            throw throwable; // not a retry-annotated test; propagate normally
        }
        int failCount = ctx.getStore(NS)
            .getOrComputeIfAbsent("failCount", k -> 0, Integer.class) + 1;
        ctx.getStore(NS).put("failCount", failCount);
        if (failCount <= retry.times()) {
            // Re-execute: invoke the test method directly through reflection.
            // This is inside the JUnit lifecycle so setUp/@BeforeEach has already run.
            try {
                ctx.getRequiredTestMethod().invoke(ctx.getRequiredTestInstance());
            } catch (java.lang.reflect.InvocationTargetException ite) {
                // The retry also failed; recurse through handleTestExecutionException
                handleTestExecutionException(ctx, ite.getCause());
            }
        } else {
            throw throwable; // exhausted retries
        }
    }
}
