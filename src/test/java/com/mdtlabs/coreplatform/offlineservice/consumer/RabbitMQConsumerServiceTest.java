package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.ClassUtils;

import java.beans.Introspector;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * <p>
 * This class has the test methods for RabbitMQConsumerService class.
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RabbitMQConsumerServiceTest {

    @InjectMocks
    RabbitMQConsumerService rabbitMQConsumerService;

    @Mock
    private OfflineSyncService offlineSyncService;

    @Mock
    private ObjectMapper objectMapper;

    private Message<String> buildMessage() throws Exception {
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        ConsumerData consumerData = new ConsumerData();
        consumerData.setPayload(serializedData);
        Map<String, Object> headers = new HashMap<>();
        headers.put(com.mdtlabs.coreplatform.offlineservice.common.Constants.FIELD_TRACE_ID, TestConstants.ONE);
        consumerData.setHeaders(headers);
        when(objectMapper.readValue(anyString(), any(com.fasterxml.jackson.core.type.TypeReference.class)))
                .thenReturn(List.of(consumerData));
        return MessageBuilder.withPayload(serializedData).build();
    }

    @Test
    void acceptProcessesMessageWhenTraceDisabled() throws Exception {
        ReflectionTestUtils.setField(rabbitMQConsumerService, "mqTraceEnabled", false);
        Message<String> message = buildMessage();

        rabbitMQConsumerService.accept(message);

        verify(offlineSyncService, atLeastOnce()).processRequestQueue(anyString(), any());
    }

    @Test
    void acceptProcessesMessageWhenTraceEnabled() throws Exception {
        ReflectionTestUtils.setField(rabbitMQConsumerService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(rabbitMQConsumerService, "instanceId", TestConstants.CLIENT);
        Message<String> message = buildMessage();

        rabbitMQConsumerService.accept(message);

        verify(offlineSyncService, atLeastOnce()).processRequestQueue(anyString(), any());
    }

    @Test
    void acceptLogsErrorWhenProcessingThrows() throws Exception {
        ReflectionTestUtils.setField(rabbitMQConsumerService, "mqTraceEnabled", true);
        Message<String> message = buildMessage();
        doThrow(new RuntimeException(TestConstants.EXCEPTION))
                .when(offlineSyncService).processRequestQueue(anyString(), any());

        rabbitMQConsumerService.accept(message);

        verify(offlineSyncService, atLeastOnce()).processRequestQueue(anyString(), any());
    }

    @Test
    void acceptLogsErrorWhenPayloadDeserializationThrows() throws Exception {
        when(objectMapper.readValue(anyString(), any(com.fasterxml.jackson.core.type.TypeReference.class)))
                .thenThrow(new RuntimeException(TestConstants.EXCEPTION));
        Message<String> message = MessageBuilder.withPayload("bad-payload").build();

        rabbitMQConsumerService.accept(message);

        verify(offlineSyncService, never()).processRequestQueue(anyString(), any());
    }

    /**
     * Guards UHIS-2569: the consumer binding in application.yml must be keyed by the bean name,
     * otherwise its destination/group are ignored and the consumer never reads the sync queue.
     */
    @Test
    void consumerBindingConfigMatchesBeanName() {
        String beanName = Introspector.decapitalize(ClassUtils.getShortName(RabbitMQConsumerService.class));
        String bindingName = beanName + "-in-0";
        YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yml"));
        Properties properties = yaml.getObject();

        assertNotNull(properties);
        assertEquals(beanName, properties.getProperty("spring.cloud.function.definition"));
        assertEquals("${RABBIT_MQ_EXCHANGE_NAME}",
                properties.getProperty("spring.cloud.stream.bindings." + bindingName + ".destination"));
        assertEquals("${RABBIT_MQ_GROUP}",
                properties.getProperty("spring.cloud.stream.bindings." + bindingName + ".group"));
    }
}
