package com.khoilnm.payment_service.service.impl;

import com.khoilnm.commoncore.constant.EventStatus;
import com.khoilnm.commoncore.entity.event.PaymentResultEvent;
import com.khoilnm.commoncore.entity.event.StockDeductResultEvent;
import com.khoilnm.commoncore.entity.topic.KafkaTopic;
import com.khoilnm.payment_service.repository.PaymentRepository;
import com.khoilnm.payment_service.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentServiceImpl implements PaymentService {
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Override
    public void makePayment(StockDeductResultEvent event) {
        // logic create payment
        // if success
        publish(KafkaTopic.PAYMENT_SUCCESS, "temp", new PaymentResultEvent("paymentId", EventStatus.SUCCESS, "", event.items()));
        // if fail
        publish(KafkaTopic.PAYMENT_FAIL, "temp", new PaymentResultEvent("paymentId", EventStatus.FAILED, "", event.items()));
    }

    private void publish(String topic, String paymentId, Object payload) {
        kafkaTemplate.send(topic, paymentId, payload).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish {} for order {}", topic, paymentId, ex);
            } else {
                log.info("Published {} for order {} (partition={}, offset={})", topic, paymentId,
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            }
        });
    }
}
