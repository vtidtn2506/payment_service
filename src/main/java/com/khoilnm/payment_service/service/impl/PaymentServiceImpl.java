package com.khoilnm.payment_service.service.impl;

import com.khoilnm.commoncore.constant.EventStatus;
import com.khoilnm.commoncore.entity.event.PaymentResultEvent;
import com.khoilnm.commoncore.entity.event.StockDeductResultEvent;
import com.khoilnm.commoncore.entity.topic.KafkaTopic;
import com.khoilnm.payment_service.constant.PaymentStatus;
import com.khoilnm.payment_service.entity.Payment;
import com.khoilnm.payment_service.repository.PaymentRepository;
import com.khoilnm.payment_service.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentServiceImpl implements PaymentService {
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;

    @Value("${payment.max-amount:50000000}")
    private int maxAmount;

    @Override
    public void makePayment(StockDeductResultEvent event) {
        Payment payment = paymentRepository.findByOrderId(event.orderId())
                .orElseGet(() -> transactionTemplate.execute(status -> paymentRepository.save(pay(event))));

        boolean success = payment.getStatus() == PaymentStatus.SUCCESS;
        String reason = success ? null : "Amount " + payment.getAmount() + " exceeds the limit " + maxAmount;
        PaymentResultEvent result = new PaymentResultEvent(payment.getId(), payment.getOrderId(),
                success ? EventStatus.SUCCESS : EventStatus.FAILED, reason, event.items());
        publish(success ? KafkaTopic.PAYMENT_SUCCESS : KafkaTopic.PAYMENT_FAIL, payment.getOrderId(), result);
    }

    private Payment pay(StockDeductResultEvent event) {
        int amount = event.items().stream()
                .mapToInt(item -> Math.multiplyExact(item.price(), item.quantity()))
                .reduce(0, Math::addExact);
        boolean approved = amount <= maxAmount;
        Payment payment = Payment.builder()
                .orderId(event.orderId())
                .amount(amount)
                .status(approved ? PaymentStatus.SUCCESS : PaymentStatus.FAILED)
                .paidAt(approved ? Instant.now() : null)
                .build();
        log.info("Payment of order {}: amount={} -> {}", event.orderId(), amount, payment.getStatus());
        return payment;
    }

    private void publish(String topic, String orderId, Object payload) {
        kafkaTemplate.send(topic, orderId, payload).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish {} for order {}", topic, orderId, ex);
            } else {
                log.info("Published {} for order {} (partition={}, offset={})", topic, orderId,
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            }
        });
    }
}
