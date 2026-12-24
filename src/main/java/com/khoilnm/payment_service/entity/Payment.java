package com.khoilnm.payment_service.entity;

import com.khoilnm.commoncore.entity.BaseEntity;
import com.khoilnm.payment_service.constant.PaymentMethod;
import com.khoilnm.payment_service.constant.PaymentStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

/** Table payment.payment (migration v1.0.4). id + audit columns come from BaseEntity. */
@Entity
@Table(name = "payment", schema = "payment")
@Getter
@Setter
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class Payment extends BaseEntity {

    /** One payment per order (UNIQUE). No FK: the order lives in order_service. */
    @Column(name = "order_id")
    private String orderId;

    @Column(name = "customer_id")
    private String customerId;

    @Column(name = "amount")
    private int amount;

    @Enumerated(EnumType.STRING)
    @Column(name = "method")
    private PaymentMethod method;

    @Enumerated(EnumType.STRING)
    @Column(name = "status")
    private PaymentStatus status;

    @Column(name = "paid_at")
    private Instant paidAt;
}
