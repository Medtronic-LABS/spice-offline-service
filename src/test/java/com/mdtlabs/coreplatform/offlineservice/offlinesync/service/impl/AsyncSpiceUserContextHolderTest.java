package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class AsyncSpiceUserContextHolderTest {

    @AfterEach
    void clear() {
        AsyncSpiceUserContextHolder.clear();
    }

    @Test
    void noValueSet_getReturnsNull() {
        Assertions.assertNull(AsyncSpiceUserContextHolder.get());
    }

    @Test
    void setThenGet_returnsTheSetValue() {
        AsyncSpiceUserContextHolder.set(394L);

        Assertions.assertEquals(394L, AsyncSpiceUserContextHolder.get());
    }

    @Test
    void clear_removesTheValue() {
        AsyncSpiceUserContextHolder.set(394L);

        AsyncSpiceUserContextHolder.clear();

        Assertions.assertNull(AsyncSpiceUserContextHolder.get());
    }

    @Test
    void setNull_restoresToUnset() {
        // The capture/restore pattern used around nested async processing calls relies on
        // set(null) behaving the same as never having set a value at all.
        AsyncSpiceUserContextHolder.set(394L);

        AsyncSpiceUserContextHolder.set(null);

        Assertions.assertNull(AsyncSpiceUserContextHolder.get());
    }
}
