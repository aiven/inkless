/*
 * Inkless
 * Copyright (C) 2024 - 2026 Aiven OY
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package io.aiven.inkless.control_plane;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

import io.aiven.inkless.common.InklessThreadFactory;
import io.aiven.inkless.config.InklessConfig;

/**
 * Owns building, replacing, and closing the real control-plane delegate, and reports whether one is
 * usable. {@link AvailabilityGatedControlPlane} is the caller-facing gate on top of this.
 *
 * <h2>Why a reconciler</h2>
 *
 * <p>Building the delegate is expensive and, against a sick database, slow without an upper bound:
 * it runs schema migration, waits on a migration advisory lock another broker may hold, and opens
 * several connection pools. None of that may happen on a thread that is serving a request. A fetch
 * thread that blocked on it would still be blocked long after the client gave up, and with a
 * bounded pool a few such threads take diskless fetch down for the whole broker.
 *
 * <p>So building is owned by one reconciler thread, and callers never wait for it. The reconciler
 * drives {@code actual} towards {@code desiredGeneration}:
 *
 * <p>{@link #current()} returns a delegate only when {@code actual} carries one for the current
 * generation. Anything else, including a reconfiguration the reconciler has not caught up with,
 * raises {@link ControlPlaneUnavailableException} and asks the reconciler to catch up. It reads
 * two volatiles and takes no lock.
 *
 * <p>The cost of never blocking is that a call arriving before the first delegate is ready fails
 * rather than waiting. {@link #firstBuildFuture()} exists to close that window at startup: the
 * owner starts the build and waits for it before the node serves any request, so the first build is
 * never raced. A rebuild after a reconfiguration is a different matter and is not waited for, so
 * callers must still tolerate the failure, which is retriable.
 *
 * <h2>Reconfiguration</h2>
 *
 * <p>Calls already in flight are not serialized against that teardown: a call that took the
 * delegate just before a reconfiguration runs against one that is being closed underneath it, and
 * fails with whatever that delegate raises, by design. Waiting for in-flight calls to drain
 * would block the reconfiguration for as long as the control plane takes to time out, which is
 * unbounded in exactly the situation that prompts the change.
 */
class ControlPlaneDelegateReconciler implements Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(ControlPlaneDelegateReconciler.class);

    static final String NOT_CONFIGURED_MESSAGE = "No diskless control plane is configured";
    static final String NOT_READY_MESSAGE = "Diskless control plane is not ready";
    static final String CLOSED_MESSAGE = "Control plane is closed";

    private static final String DELEGATE_NAME = "inkless control plane";
    private static final long RETRY_BACKOFF_INITIAL_MS = 500;
    private static final long RETRY_BACKOFF_MAX_MS = 10_000;

    /**
     * What the reconciler last settled on.
     *
     * @param generation the {@link #desiredGeneration} this was built for
     * @param delegate   the usable delegate, or {@code null} if this generation could not be served
     * @param state      the availability this generation settled at
     * @param failure    what went wrong, or {@code null}; reported as the cause to callers
     */
    private record Actual(long generation,
                          ControlPlane delegate,
                          ControlPlaneAvailability.State state,
                          RuntimeException failure) {
    }

    private final Supplier<InklessConfig> configSupplier;
    private final Function<InklessConfig, ControlPlane> delegateFactory;
    private final Time time;
    private final ControlPlaneAvailability availability = new ControlPlaneAvailability();

    private final AtomicLong desiredGeneration = new AtomicLong();
    /** Written only by the reconciler thread, and by {@link #close()} taking over teardown. */
    private volatile Actual actual = new Actual(-1, null, ControlPlaneAvailability.State.UNKNOWN, null);

    private final ScheduledExecutorService reconciler = Executors.newSingleThreadScheduledExecutor(
        new InklessThreadFactory("inkless-control-plane-reconciler-", true));
    private final AtomicBoolean reconcileScheduled = new AtomicBoolean();

    private volatile long nextAttemptAtMs;
    private volatile long retryBackoffMs = RETRY_BACKOFF_INITIAL_MS;

    /** Completes when the first build attempt finishes, so the owner can hold off serving requests. */
    private final CompletableFuture<Void> firstBuild = new CompletableFuture<>();

    /**
     * Guards publishing a delegate and retiring a generation against each other and against
     * {@link #close()} taking over teardown, so a generation change and the availability mark it
     * carries change as one atomic step. Never on the hot path.
     */
    private final Object publishLock = new Object();
    private volatile boolean closed = false;

    ControlPlaneDelegateReconciler(final Supplier<InklessConfig> configSupplier,
                                   final Function<InklessConfig, ControlPlane> delegateFactory,
                                   final Time time) {
        this.configSupplier = configSupplier;
        this.delegateFactory = delegateFactory;
        this.time = time;
    }

    ControlPlaneAvailability availability() {
        return availability;
    }

    /**
     * Starts building the delegate in the background, so calls that arrive later find it ready.
     *
     * <p>Optional: a call arriving first triggers the same work. Call this during startup to keep
     * the first diskless request from failing. Returns without waiting, and without opening any
     * connection if no control plane is configured.
     */
    void start() {
        requestReconcile();
    }

    /**
     * Returns a future that completes when the first build attempt finishes, whatever its outcome.
     *
     * <p>Settling unsuccessfully counts as finished, because the wait doesn't need the control plane to
     * become usable: it only keeps the owner from serving requests while the very first attempt
     * is still running. A caller that arrives during that window would fail, and some callers, such
     * as diskless topic creation, have nowhere to put a retriable error. Building takes a schema
     * migration and an advisory lock that every other broker contends for concurrently, so
     * the window is comfortably long enough to hit.
     *
     * <p>The future has no timeout of its own. The build is bounded by the delegate's own
     * timeouts, such as {@code migration.timeout.ms} for a schema migration, so the owner can wait
     * for as long as the build legitimately takes. Completing the returned future doesn't affect
     * the build.
     */
    CompletableFuture<Void> firstBuildFuture() {
        return firstBuild.copy();
    }

    /**
     * Returns the delegate for the current generation.
     *
     * <p>Reads two volatiles and takes no lock. Never builds anything: that is the reconciler's
     * job, and this only nudges it.
     *
     * @throws ControlPlaneUnavailableException if no delegate is ready for the current generation
     * @throws ControlPlaneException            if this has been closed
     */
    ControlPlane current() {
        if (closed) {
            throw new ControlPlaneException(CLOSED_MESSAGE);
        }
        final Actual current = actual;
        if (current.generation() == desiredGeneration.get()) {
            final ControlPlane ready = current.delegate();
            if (ready != null) {
                return ready;
            }
            // Settled on this generation without a delegate. A transient failure gets a retry
            // once the backoff has elapsed. UNAVAILABLE means unconfigured, which remains final
            // until a reconfiguration increments the generation. backOff() already schedules this
            // same retry on its own, so a caller landing here only gets it to happen sooner, not
            // instead of that. Recovery does not depend on any caller showing up.
            if (current.state() == ControlPlaneAvailability.State.UNKNOWN
                && time.milliseconds() >= nextAttemptAtMs) {
                requestReconcile();
            }
        } else {
            // A reconfiguration the reconciler has not caught up with yet.
            requestReconcile();
        }
        availability.recordGatedCall();
        throw unavailableException(current);
    }

    /**
     * Returns the delegate for the current generation, or null if none is ready or this has been
     * closed.
     *
     * <p>Unlike {@link #current()}, this neither nudges the reconciler nor records a gated call, so
     * a status check doesn't change what the availability metrics report.
     */
    ControlPlane readyOrNull() {
        if (closed) {
            return null;
        }
        final Actual current = actual;
        return current.generation() == desiredGeneration.get() ? current.delegate() : null;
    }

    /**
     * Retires the current delegate so the reconciler rebuilds one from the current configuration.
     * Marks the availability {@link ControlPlaneAvailability.State#UNKNOWN}, not
     * {@code UNAVAILABLE}, because the new configuration might work. Returns without doing I/O:
     * the reconciler closes the retired delegate on its own thread.
     */
    void invalidate() {
        retire(() -> availability.markUnknown());
    }

    /**
     * Retires the current delegate and marks the availability
     * {@link ControlPlaneAvailability.State#UNAVAILABLE} immediately, instead of leaving it
     * {@code UNKNOWN} until the reconciler finds out.
     *
     * <p>Use this when the reconfiguration itself, not just the next call, already knows the control
     * plane is out of service, such as when the connection string is emptied. Returns without doing
     * I/O: the reconciler closes the retired delegate on its own thread.
     */
    void takeOutOfService(final ControlPlaneAvailability.UnavailableReason reason) {
        retire(() -> availability.markUnavailable(reason));
    }

    /**
     * Marks the availability, then bumps {@link #desiredGeneration} under {@link #publishLock}, so
     * this can't interleave with {@link #publish}'s own check-and-act on the same generation and
     * availability. Without that, a {@link #publish} already past its generation check can still
     * overwrite the mark this makes with a verdict about the generation being retired.
     *
     * <p>Skips the mark entirely once {@link #close()} has run: {@link #close()} closes the
     * availability outside this lock, once it is sure nothing still holding the lock uses it,
     * and a mark landing after that would resurrect metrics {@link #close()} just removed.
     */
    private void retire(final Runnable markAvailability) {
        synchronized (publishLock) {
            if (closed) {
                return;
            }
            markAvailability.run();
            desiredGeneration.incrementAndGet();
        }
        // An operator changing the configuration is a reason to try again now, whatever the
        // previous attempt's backoff had decided.
        resetBackoff();
        requestReconcile();
    }

    private ControlPlaneUnavailableException unavailableException(final Actual current) {
        final String message = current.state() == ControlPlaneAvailability.State.UNAVAILABLE
            ? NOT_CONFIGURED_MESSAGE
            : NOT_READY_MESSAGE;
        return current.failure() == null
            ? new ControlPlaneUnavailableException(message)
            : new ControlPlaneUnavailableException(message, current.failure());
    }

    /** Asks the reconciler to run, collapsing concurrent requests into one pass. */
    private void requestReconcile() {
        if (!reconcileScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            reconciler.execute(this::runReconcile);
        } catch (final RejectedExecutionException e) {
            // Shut down: there is nothing left to reconcile towards, and nothing to wait for.
            reconcileScheduled.set(false);
            firstBuild.complete(null);
        }
    }

    private void runReconcile() {
        // Cleared before reading the desired generation, so a reconfiguration landing during this
        // pass schedules another one instead of being dropped.
        reconcileScheduled.set(false);
        while (!closed) {
            final long want = desiredGeneration.get();
            final Actual current = actual;
            if (!needsWork(want, current)) {
                return;
            }
            if (!attempt(want, current)) {
                // Failed transiently. Stop here rather than spinning; backOff() already scheduled
                // the retry, and a caller reaching current() before then retries sooner.
                return;
            }
        }
    }

    private boolean needsWork(final long want, final Actual current) {
        if (current.generation() != want) {
            return true;
        }
        // Settled on this generation, but the last attempt failed transiently, so a retry is due
        // only once the backoff has elapsed. Without the deadline check, a caller's current()
        // call can queue this same pass while the previous attempt is still in flight, before
        // backOff() has had a chance to set nextAttemptAtMs for the failure that attempt is about
        // to record; that queued pass would re-dial immediately after the in-flight one
        // fails. That happens once per such caller instead of once per backoff interval.
        return current.delegate() == null && current.state() == ControlPlaneAvailability.State.UNKNOWN
            && time.milliseconds() >= nextAttemptAtMs;
    }

    /** Returns true if this generation is now settled, false if it failed transiently. */
    private boolean attempt(final long want, final Actual current) {
        try {
            return attemptOnce(want, current);
        } finally {
            firstBuild.complete(null);
        }
    }

    private boolean attemptOnce(final long want, final Actual current) {
        // current() rejects a delegate from an older generation, so keeping it open while the
        // replacement builds gains nothing. The build has no upper bound against a sick database,
        // and the old pools would keep reconnecting for all of it.
        closeStale(current);
        final ControlPlane created;
        try {
            created = delegateFactory.apply(configSupplier.get());
        } catch (final ControlPlaneNotConfiguredException e) {
            // Raised while the delegate parses its configuration, before it opens a socket: no
            // control plane is configured. Settled until the generation changes.
            LOGGER.warn("No diskless control plane is configured", e);
            publish(new Actual(want, null, ControlPlaneAvailability.State.UNAVAILABLE, e),
                ControlPlaneAvailability.UnavailableReason.NOT_CONFIGURED);
            return true;
        } catch (final RuntimeException e) {
            if (closed) {
                // close() interrupted this build on purpose. A warning doesn't help, and there is
                // nothing left to retry towards.
                LOGGER.debug("Abandoned the diskless control plane build: closed while building", e);
                publish(new Actual(want, null, ControlPlaneAvailability.State.UNKNOWN, e), null);
                return true;
            }
            // An unreachable control plane is not an unconfigured one, and neither is any other
            // ConfigException: a delegate only ever raises
            // ControlPlaneNotConfiguredException for that. Retry under a backoff so a typo in an
            // unrelated key remains visible in the logs instead of being reported as "not configured."
            LOGGER.warn("Failed to create the diskless control plane; retrying in {} ms", retryBackoffMs, e);
            publish(new Actual(want, null, ControlPlaneAvailability.State.UNKNOWN, e), null);
            backOff();
            return false;
        }
        publish(new Actual(want, created, ControlPlaneAvailability.State.AVAILABLE, null), null);
        resetBackoff();
        return true;
    }

    /**
     * Makes {@code next} the settled outcome and reflects it in the availability, unless
     * {@link #close()} got there first.
     *
     * <p>{@link #closeStale} has already detached whatever delegate {@code next} replaces, so this
     * never replaces a live one. If this is already closed, this closes {@code next}'s own
     * delegate, so that a delegate built concurrently with shutdown isn't left open.
     */
    private void publish(final Actual next, final ControlPlaneAvailability.UnavailableReason reason) {
        synchronized (publishLock) {
            if (closed) {
                Utils.closeQuietly(next.delegate(), DELEGATE_NAME);
                return;
            }
            actual = next;
            // A reconfiguration may have been applied while this generation was being built, and it has
            // already set the availability for where it is heading. Don't overwrite that with an
            // answer about a generation nobody wants any more.
            if (desiredGeneration.get() == next.generation()) {
                switch (next.state()) {
                    case AVAILABLE -> availability.markAvailable();
                    case UNAVAILABLE -> availability.markUnavailable(reason);
                    case UNKNOWN -> availability.markUnknown();
                }
            }
        }
    }

    /**
     * Detaches the delegate {@code current} carries from {@link #actual} and closes it. Runs on the
     * reconciler thread, only for a generation that {@link #retire} has moved past, so
     * {@link #current()} already rejects it.
     *
     * <p>Detaching under {@link #publishLock} closes each delegate exactly once. If
     * {@link #close()} got there first, {@link #close()} has already taken the delegate and closes it.
     */
    private void closeStale(final Actual current) {
        final ControlPlane stale = current.delegate();
        if (stale == null) {
            return;
        }
        synchronized (publishLock) {
            if (closed) {
                return;
            }
            actual = new Actual(current.generation(), null, current.state(), current.failure());
        }
        Utils.closeQuietly(stale, DELEGATE_NAME);
    }

    /**
     * Schedules the next retry itself, instead of waiting for a caller to reach {@link #current()}
     * after the backoff elapses. Produce now fails fast on {@link ControlPlaneAvailability.State#UNKNOWN}
     * instead of buffering and uploading against it, so it no longer calls into the control plane
     * while unavailable; without a self-scheduled retry, recovery would depend entirely on a poll from another
     * caller, such as a fetch task.
     */
    private void backOff() {
        final long delayMs = retryBackoffMs;
        nextAttemptAtMs = time.milliseconds() + delayMs;
        retryBackoffMs = Math.min(RETRY_BACKOFF_MAX_MS, retryBackoffMs * 2);
        try {
            reconciler.schedule(this::requestReconcile, delayMs, TimeUnit.MILLISECONDS);
        } catch (final RejectedExecutionException e) {
            // Shut down: there is nothing left to retry towards.
        }
    }

    private void resetBackoff() {
        retryBackoffMs = RETRY_BACKOFF_INITIAL_MS;
        nextAttemptAtMs = 0;
    }

    @Override
    public void close() throws IOException {
        final ControlPlane current;
        synchronized (publishLock) {
            closed = true;
            current = actual.delegate();
            actual = new Actual(actual.generation(), null, actual.state(), actual.failure());
        }
        // Interrupt the reconciler without waiting for it. A thread parked in a socket read is not
        // interruptible, and shutdown must not inherit that wait.
        reconciler.shutdownNow();
        // Release anyone still waiting for the first build. It can't finish now.
        firstBuild.complete(null);
        Utils.closeQuietly(availability, "inkless control plane availability");
        if (current != null) {
            current.close();
        }
    }
}
