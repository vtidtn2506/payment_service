package com.khoilnm.payment_service.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.khoilnm.commoncore.entity.event.StockDeductResultEvent;
import com.khoilnm.commoncore.entity.topic.KafkaTopic;
import com.khoilnm.payment_service.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderCreatedConsumer {
    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
            exclude = { IllegalArgumentException.class }
    )
    @KafkaListener(topics = KafkaTopic.STOCK_DEDUCT_SUCCESS)
    public void onStockDeductSuccess(String message,
                               @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                               @Header(KafkaHeaders.RECEIVED_PARTITION) String partition,
                               @Header(KafkaHeaders.OFFSET) Long offset) throws JsonProcessingException {
        StockDeductResultEvent event = objectMapper.readValue(message, StockDeductResultEvent.class);
        log.info("Received {} (partition={}, offset={}): orderId={}, status={}, reason={}",
                topic, partition, offset,
                event.orderId(), event.status(), event.reason());
        paymentService.makePayment(event);
    }
}
