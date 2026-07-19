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
package io.aeron.cluster;

import io.aeron.cluster.client.ClusterException;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeControlTest
{
    private final AtomicCounter controlToggle = new AtomicCounter(new UnsafeBuffer(new byte[256]), 0);

    @Test
    void reactiveCodeShouldFollowValidateRecordingLog()
    {
        assertEquals(
            NodeControl.ToggleState.VALIDATE_RECORDING_LOG.code() + 1, NodeControl.ToggleState.REACTIVE.code());

        // the widened upper bound in get() is what makes the fork's extra state decodable at all
        controlToggle.set(NodeControl.ToggleState.REACTIVE.code());
        assertSame(NodeControl.ToggleState.REACTIVE, NodeControl.ToggleState.get(controlToggle));
    }

    @Test
    void shouldRejectNegativeToggleValue()
    {
        controlToggle.set(-1);
        assertThrows(ClusterException.class, () -> NodeControl.ToggleState.get(controlToggle));
    }

    @Test
    void shouldOnlyToggleFromNeutral()
    {
        assertSame(NodeControl.ToggleState.INACTIVE, NodeControl.ToggleState.get(controlToggle));
        assertFalse(NodeControl.ToggleState.REACTIVE.toggle(controlToggle));

        NodeControl.ToggleState.activate(controlToggle);
        assertSame(NodeControl.ToggleState.NEUTRAL, NodeControl.ToggleState.get(controlToggle));

        assertTrue(NodeControl.ToggleState.REACTIVE.toggle(controlToggle));
        assertSame(NodeControl.ToggleState.REACTIVE, NodeControl.ToggleState.get(controlToggle));
        assertFalse(NodeControl.ToggleState.INACTIVE.toggle(controlToggle));

        NodeControl.ToggleState.reset(controlToggle);
        assertSame(NodeControl.ToggleState.NEUTRAL, NodeControl.ToggleState.get(controlToggle));

        NodeControl.ToggleState.deactivate(controlToggle);
        assertSame(NodeControl.ToggleState.INACTIVE, NodeControl.ToggleState.get(controlToggle));
    }

    @Test
    void shouldRejectOutOfRangeToggleValue()
    {
        controlToggle.set(NodeControl.ToggleState.REACTIVE.code() + 1);
        assertThrows(ClusterException.class, () -> NodeControl.ToggleState.get(controlToggle));
    }
}
