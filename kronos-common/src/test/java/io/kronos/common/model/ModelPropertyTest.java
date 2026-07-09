package io.kronos.common.model;

import net.jqwik.api.*;
import net.jqwik.api.constraints.LongRange;

import static org.assertj.core.api.Assertions.*;

/**
 * Property-based tests for the LogIndex and Term value wrappers.
 * Covers construction identity, arithmetic, ordering, and guard clauses.
 */
class ModelPropertyTest {

    // -----------------------------------------------------------------------
    // LogIndex
    // -----------------------------------------------------------------------

    @Property
    void logIndexValueRoundTrip(@ForAll @LongRange(min = 0, max = Long.MAX_VALUE - 1) long n) {
        assertThat(LogIndex.of(n).value()).isEqualTo(n);
    }

    @Property
    void logIndexIncrementAddsOne(@ForAll @LongRange(min = 0, max = Long.MAX_VALUE - 1) long n) {
        assertThat(LogIndex.of(n).increment().value()).isEqualTo(n + 1);
    }

    @Property
    void logIndexDecrementSubtractsOne(@ForAll @LongRange(min = 1, max = Long.MAX_VALUE - 1) long n) {
        assertThat(LogIndex.of(n).decrement().value()).isEqualTo(n - 1);
    }

    @Property
    void logIndexPlusAddsExactDelta(
            @ForAll @LongRange(min = 0, max = 1_000_000) long base,
            @ForAll @LongRange(min = 0, max = 1_000_000) long delta) {
        assertThat(LogIndex.of(base).plus(delta).value()).isEqualTo(base + delta);
    }

    @Property
    void logIndexCompareToAgreesWithLongCompare(
            @ForAll @LongRange(min = 0, max = 1_000_000) long a,
            @ForAll @LongRange(min = 0, max = 1_000_000) long b) {
        int expected = Long.compare(a, b);
        int actual = LogIndex.of(a).compareTo(LogIndex.of(b));
        // We only care about the sign, not the exact value
        assertThat(Integer.signum(actual)).isEqualTo(Integer.signum(expected));
    }

    @Property
    void logIndexIsGreaterThanAgreesWithCompare(
            @ForAll @LongRange(min = 0, max = 1_000_000) long a,
            @ForAll @LongRange(min = 0, max = 1_000_000) long b) {
        assertThat(LogIndex.of(a).isGreaterThan(LogIndex.of(b))).isEqualTo(a > b);
    }

    @Property
    void logIndexIsLessThanAgreesWithCompare(
            @ForAll @LongRange(min = 0, max = 1_000_000) long a,
            @ForAll @LongRange(min = 0, max = 1_000_000) long b) {
        assertThat(LogIndex.of(a).isLessThan(LogIndex.of(b))).isEqualTo(a < b);
    }

    @Property
    void logIndexEqualsReflexive(@ForAll @LongRange(min = 0, max = Long.MAX_VALUE - 1) long n) {
        assertThat(LogIndex.of(n)).isEqualTo(LogIndex.of(n));
    }

    @Property
    void logIndexNegativeThrows(@ForAll @LongRange(min = Long.MIN_VALUE, max = -1) long n) {
        assertThatThrownBy(() -> LogIndex.of(n))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Example
    void logIndexZeroDecrementThrows() {
        assertThatThrownBy(LogIndex.ZERO::decrement)
            .isInstanceOf(IllegalStateException.class);
    }

    // -----------------------------------------------------------------------
    // Term
    // -----------------------------------------------------------------------

    @Property
    void termValueRoundTrip(@ForAll @LongRange(min = 0, max = Long.MAX_VALUE - 1) long n) {
        assertThat(Term.of(n).value()).isEqualTo(n);
    }

    @Property
    void termIncrementAddsOne(@ForAll @LongRange(min = 0, max = Long.MAX_VALUE - 1) long n) {
        assertThat(Term.of(n).increment().value()).isEqualTo(n + 1);
    }

    @Property
    void termCompareToAgreesWithLongCompare(
            @ForAll @LongRange(min = 0, max = 1_000_000) long a,
            @ForAll @LongRange(min = 0, max = 1_000_000) long b) {
        int expected = Long.compare(a, b);
        int actual = Term.of(a).compareTo(Term.of(b));
        assertThat(Integer.signum(actual)).isEqualTo(Integer.signum(expected));
    }

    @Property
    void termIsGreaterThanAgreesWithCompare(
            @ForAll @LongRange(min = 0, max = 1_000_000) long a,
            @ForAll @LongRange(min = 0, max = 1_000_000) long b) {
        assertThat(Term.of(a).isGreaterThan(Term.of(b))).isEqualTo(a > b);
    }

    @Property
    void termIsLessThanAgreesWithCompare(
            @ForAll @LongRange(min = 0, max = 1_000_000) long a,
            @ForAll @LongRange(min = 0, max = 1_000_000) long b) {
        assertThat(Term.of(a).isLessThan(Term.of(b))).isEqualTo(a < b);
    }

    @Property
    void termEqualsReflexive(@ForAll @LongRange(min = 0, max = Long.MAX_VALUE - 1) long n) {
        assertThat(Term.of(n)).isEqualTo(Term.of(n));
    }

    @Property
    void termNegativeThrows(@ForAll @LongRange(min = Long.MIN_VALUE, max = -1) long n) {
        assertThatThrownBy(() -> Term.of(n))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
