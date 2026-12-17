package com.github.instacart.ahoy.tests;

import com.github.instacart.ahoy.Ahoy;
import com.github.instacart.ahoy.Event;
import com.github.instacart.ahoy.LifecycleCallbackWrapper;
import com.github.instacart.ahoy.Storage;
import com.github.instacart.ahoy.Visit;
import com.github.instacart.ahoy.delegate.AhoyDelegate;
import com.github.instacart.ahoy.delegate.VisitParams;

import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import timber.log.Timber;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * An app reports "went to background" after its last activity stopped. Sending that event must not
 * bring back the updates the stop has just ended.
 */
public class BackgroundRetryTest {

    private static final long LONGER_THAN_A_FEW_RETRIES = 3500;

    private final AtomicInteger eventAttempts = new AtomicInteger();
    private final AtomicInteger visitAttempts = new AtomicInteger();
    private volatile boolean online;
    private Ahoy ahoy;
    private LifecycleCallbackWrapper wrapper;

    private final AhoyDelegate delegate = new AhoyDelegate() {
        @Override public String newVisitorToken() {
            return UUID.randomUUID().toString();
        }

        @Override public void saveVisit(VisitParams params, AhoyCallback callback) {
            visitAttempts.incrementAndGet();
            answer(callback, visit(60_000));
        }

        @Override public void saveExtras(VisitParams params, AhoyCallback callback) {
            answer(callback, visit(60_000));
        }

        @Override public void trackEvent(String visitToken, String visitorToken, Event event, AhoyCallback callback) {
            eventAttempts.incrementAndGet();
            answer(callback, ahoy.visit());
        }

        private void answer(AhoyCallback callback, Visit visit) {
            if (online) {
                callback.onSuccess(visit);
            } else {
                callback.onFailure(new RuntimeException("offline"));
            }
        }
    };

    @Before public void setup() {
        Timber.uprootAll();
        wrapper = new LifecycleCallbackWrapper();
    }

    @Test public void offlineEventInBackgroundIsTriedOnce() throws Exception {
        start(visit(60_000));
        wrapper.onActivityStopped(null);

        ahoy.trackEvent(Event.create("app_backgrounded", Collections.emptyMap()));
        Thread.sleep(LONGER_THAN_A_FEW_RETRIES);

        assertEquals(1, eventAttempts.get());
    }

    @Test public void offlineEventInBackgroundIsSentOnReturn() throws Exception {
        start(visit(60_000));
        wrapper.onActivityStopped(null);
        ahoy.trackEvent(Event.create("app_backgrounded", Collections.emptyMap()));
        Thread.sleep(500);
        assertEquals(1, eventAttempts.get());

        online = true;
        wrapper.onActivityStarted(null);
        Thread.sleep(500);

        assertEquals(2, eventAttempts.get());
    }

    @Test public void onlineEventInBackgroundIsSent() throws Exception {
        online = true;
        start(visit(60_000));
        wrapper.onActivityStopped(null);

        ahoy.trackEvent(Event.create("app_backgrounded", Collections.emptyMap()));
        Thread.sleep(500);

        assertEquals(1, eventAttempts.get());
    }

    @Test public void visitIsNotRenewedInBackground() throws Exception {
        online = true;
        start(visit(1_500));
        wrapper.onActivityStopped(null);
        ahoy.trackEvent(Event.create("app_backgrounded", Collections.emptyMap()));

        Thread.sleep(LONGER_THAN_A_FEW_RETRIES);
        assertEquals(0, visitAttempts.get());

        wrapper.onActivityStarted(null);
        Thread.sleep(500);
        assertEquals(1, visitAttempts.get());
        assertTrue(ahoy.visit().isValid());
    }

    private void start(Visit stored) throws InterruptedException {
        Storage storage = mock(Storage.class);
        when(storage.readVisitorToken(nullable(String.class))).thenReturn(UUID.randomUUID().toString());
        when(storage.readVisit(nullable(Visit.class))).thenReturn(stored);
        ahoy = new Ahoy();
        ahoy.init(storage, wrapper, delegate, true);
        wrapper.onActivityCreated(null, null);
        wrapper.onActivityStarted(null);
        Thread.sleep(200);
    }

    private static Visit visit(long validForMillis) {
        return Visit.create(UUID.randomUUID().toString(), Collections.emptyMap(),
                System.currentTimeMillis() + validForMillis);
    }
}
