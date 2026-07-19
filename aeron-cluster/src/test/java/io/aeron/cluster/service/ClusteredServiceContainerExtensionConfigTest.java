/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aeron.cluster.service;

import io.aeron.Aeron;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusteredServiceContainerExtensionConfigTest
{
    /**
     * The three knobs are independent booleans/ints set through a fluent API, so the failure mode worth pinning
     * is a wired-to-the-wrong-field mixup: set each one alone and assert the other two stay at their default.
     */
    @Test
    void shouldNotCrossWireExtensionConfiguration()
    {
        final ClusteredServiceContainer.Context respondOnly = new ClusteredServiceContainer.Context();
        assertSame(respondOnly, respondOnly.respondOnFollowers(true));
        assertTrue(respondOnly.respondOnFollowers());
        assertFalse(respondOnly.allowClientSessionResponsesFromBackgroundWork());
        assertEquals(Aeron.NULL_VALUE, respondOnly.extensionSchemaId());

        final ClusteredServiceContainer.Context backgroundOnly = new ClusteredServiceContainer.Context();
        assertSame(backgroundOnly, backgroundOnly.allowClientSessionResponsesFromBackgroundWork(true));
        assertTrue(backgroundOnly.allowClientSessionResponsesFromBackgroundWork());
        assertFalse(backgroundOnly.respondOnFollowers());
        assertEquals(Aeron.NULL_VALUE, backgroundOnly.extensionSchemaId());

        final ClusteredServiceContainer.Context schemaOnly = new ClusteredServiceContainer.Context();
        assertSame(schemaOnly, schemaOnly.extensionSchemaId(7));
        assertEquals(7, schemaOnly.extensionSchemaId());
        assertFalse(schemaOnly.respondOnFollowers());
        assertFalse(schemaOnly.allowClientSessionResponsesFromBackgroundWork());
    }
}
