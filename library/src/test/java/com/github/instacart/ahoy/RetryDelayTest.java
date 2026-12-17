package com.github.instacart.ahoy;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class RetryDelayTest {

    @Test public void doublesUpToAMinute() {
        long[] expected = {1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000};
        for (int failures = 0; failures < expected.length; failures++) {
            assertEquals(expected[failures], Ahoy.retryDelay(failures));
        }
        assertEquals(60_000, Ahoy.retryDelay(Integer.MAX_VALUE));
    }
}
