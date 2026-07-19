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

import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.logbuffer.ControlledFragmentHandler.Action;
import io.aeron.logbuffer.Header;
import io.aeron.protocol.DataHeaderFlyweight;
import org.agrona.BitUtil;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

import static io.aeron.logbuffer.FrameDescriptor.BEGIN_FRAG_FLAG;
import static io.aeron.logbuffer.FrameDescriptor.END_FRAG_FLAG;
import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static io.aeron.logbuffer.FrameDescriptor.UNFRAGMENTED;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class BoundedLogAdapterTest
{
    private static final int EXTENSION_SCHEMA_ID = 7;
    private static final int TERM_LENGTH = 64 * 1024;
    private static final int POSITION_BITS_TO_SHIFT = 16;
    private static final int INITIAL_TERM_ID = 0;

    private final ClusteredServiceAgent agent = mock(ClusteredServiceAgent.class);
    private final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
    private final Header header = mock(Header.class);
    private final BoundedLogAdapter adapter = new BoundedLogAdapter(agent, 10, EXTENSION_SCHEMA_ID);

    @Test
    void shouldSkipExtensionSchemaAndAdvanceServiceLogPosition()
    {
        when(header.flags()).thenReturn(UNFRAGMENTED);
        when(header.position()).thenReturn(8192L);
        new MessageHeaderEncoder().wrap(buffer, 0)
            .blockLength(0)
            .templateId(1)
            .schemaId(EXTENSION_SCHEMA_ID)
            .version(0);

        final Action action = adapter.onFragment(buffer, 0, MessageHeaderDecoder.ENCODED_LENGTH, header);

        assertEquals(Action.CONTINUE, action);
        verify(agent).onSkippedExtensionMessage(8192L);
    }

    /**
     * Drives the real BufferBuilder assembly path with a real term buffer, because that is where
     * {@code header.position()} is derived from the FIRST fragment's term offset plus the assembled
     * fragmented length — the part a mocked Header cannot exercise.
     */
    @Test
    void shouldAdvanceLogPositionPastAssembledFragmentedExtensionMessage()
    {
        // payload chosen so HEADER_LENGTH + payload is already frame-aligned, matching what a real
        // fragmenting publication emits; otherwise the assembled length and the physical layout diverge.
        final int payloadLength = FRAME_ALIGNMENT;
        final UnsafeBuffer term = new UnsafeBuffer(new byte[TERM_LENGTH]);
        final int beginOffset = 0;
        final int endOffset = BitUtil.align(HEADER_LENGTH + payloadLength, FRAME_ALIGNMENT);

        final Header beginHeader = frame(term, beginOffset, payloadLength, BEGIN_FRAG_FLAG);
        assertEquals(
            Action.CONTINUE,
            adapter.onFragment(term, beginOffset + HEADER_LENGTH, payloadLength, beginHeader));
        verify(agent, never()).onSkippedExtensionMessage(anyLong());

        final Header endHeader = frame(term, endOffset, payloadLength, END_FRAG_FLAG);
        assertEquals(
            Action.CONTINUE,
            adapter.onFragment(term, endOffset + HEADER_LENGTH, payloadLength, endHeader));

        // one advance for the whole assembled message, landing past BOTH fragments: the position is derived
        // from the FIRST fragment's term offset plus the assembled fragmented length (2 * (32 payload + 32
        // header) = 128), which here coincides with the physical end of the second frame.
        verify(agent).onSkippedExtensionMessage(endOffset + (long)HEADER_LENGTH + payloadLength);
    }

    private Header frame(final UnsafeBuffer term, final int frameOffset, final int payloadLength, final byte flags)
    {
        final DataHeaderFlyweight dataHeader = new DataHeaderFlyweight(term);
        dataHeader.wrap(term, frameOffset, HEADER_LENGTH);
        dataHeader
            .termOffset(frameOffset)
            .termId(INITIAL_TERM_ID)
            .flags(flags)
            .frameLength(HEADER_LENGTH + payloadLength);

        new MessageHeaderEncoder().wrap(term, frameOffset + HEADER_LENGTH)
            .blockLength(0)
            .templateId(1)
            .schemaId(EXTENSION_SCHEMA_ID)
            .version(0);

        return new Header(INITIAL_TERM_ID, POSITION_BITS_TO_SHIFT).buffer(term).offset(frameOffset);
    }

    @Test
    void shouldRejectUnknownSchema()
    {
        when(header.flags()).thenReturn(UNFRAGMENTED);
        new MessageHeaderEncoder().wrap(buffer, 0)
            .blockLength(0)
            .templateId(1)
            .schemaId(EXTENSION_SCHEMA_ID + 1)
            .version(0);

        final ClusterException exception = assertThrows(
            ClusterException.class,
            () -> adapter.onFragment(buffer, 0, MessageHeaderDecoder.ENCODED_LENGTH, header));
        assertTrue(exception.getMessage().contains("extensionSchemaId=" + EXTENSION_SCHEMA_ID));
    }
}
