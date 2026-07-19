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

import io.aeron.Subscription;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.codecs.CanvassPositionDecoder;
import io.aeron.cluster.codecs.CanvassPositionEncoder;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.logbuffer.Header;
import org.agrona.ExpandableArrayBuffer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static io.aeron.cluster.client.AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;

class ConsensusAdapterTest
{
    private static final int EXTENSION_SCHEMA_ID = 42;

    private final ConsensusModuleAgent consensusModuleAgent = mock(ConsensusModuleAgent.class);
    private final ConsensusModuleExtension extension = mock(ConsensusModuleExtension.class);
    private final Subscription subscription = mock(Subscription.class);
    private final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
    private final Header header = new Header(0, 0);

    @Test
    void shouldRouteSupportedExtensionSchemaToExtension()
    {
        when(extension.supportedSchemaId()).thenReturn(EXTENSION_SCHEMA_ID);
        final ConsensusAdapter adapter = new ConsensusAdapter(subscription, consensusModuleAgent, extension);

        new MessageHeaderEncoder().wrap(buffer, 0)
            .blockLength(16)
            .templateId(9)
            .schemaId(EXTENSION_SCHEMA_ID)
            .version(3);
        final int length = MessageHeaderDecoder.ENCODED_LENGTH + 16;

        adapter.onFragment(buffer, 0, length, header);

        verify(extension).onConsensusExtensionMessage(
            16, 9, EXTENSION_SCHEMA_ID, 3, buffer, MessageHeaderDecoder.ENCODED_LENGTH, 16, header);
    }

    @Test
    void shouldThrowOnUnknownSchemaWhenExtensionDoesNotSupportIt()
    {
        when(extension.supportedSchemaId()).thenReturn(EXTENSION_SCHEMA_ID);
        final ConsensusAdapter adapter = new ConsensusAdapter(subscription, consensusModuleAgent, extension);

        new MessageHeaderEncoder().wrap(buffer, 0)
            .blockLength(0)
            .templateId(9)
            .schemaId(EXTENSION_SCHEMA_ID + 1)
            .version(0);

        assertThrows(
            ClusterException.class,
            () -> adapter.onFragment(buffer, 0, MessageHeaderDecoder.ENCODED_LENGTH, header));
        verify(extension, never()).onConsensusExtensionMessage(
            anyInt(), anyInt(), anyInt(), anyInt(), any(), anyInt(), anyInt(), any());
    }

    @Test
    void shouldNotDivertCoreSchemaToExtension()
    {
        when(extension.supportedSchemaId()).thenReturn(EXTENSION_SCHEMA_ID);
        final ConsensusAdapter adapter = new ConsensusAdapter(subscription, consensusModuleAgent, extension);

        new CanvassPositionEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder())
            .logLeadershipTermId(3)
            .logPosition(64)
            .leadershipTermId(5)
            .followerMemberId(7)
            .protocolVersion(PROTOCOL_SEMANTIC_VERSION);
        final int length = MessageHeaderDecoder.ENCODED_LENGTH + CanvassPositionDecoder.BLOCK_LENGTH;

        adapter.onFragment(buffer, 0, length, header);

        verify(consensusModuleAgent).onCanvassPosition(3, 64, 5, 7, PROTOCOL_SEMANTIC_VERSION);
        verify(extension, never()).onConsensusExtensionMessage(
            anyInt(), anyInt(), anyInt(), anyInt(), any(), anyInt(), anyInt(), any());
    }

    @Test
    void shouldThrowOnUnknownSchemaWithoutExtension()
    {
        final ConsensusAdapter adapter = new ConsensusAdapter(subscription, consensusModuleAgent, null);

        new MessageHeaderEncoder().wrap(buffer, 0)
            .blockLength(0)
            .templateId(9)
            .schemaId(EXTENSION_SCHEMA_ID)
            .version(0);

        assertThrows(
            ClusterException.class,
            () -> adapter.onFragment(buffer, 0, MessageHeaderDecoder.ENCODED_LENGTH, header));
    }
}
