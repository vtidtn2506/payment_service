package com.khoilnm.payment_service.service;

import com.khoilnm.commoncore.entity.event.StockDeductResultEvent;

public interface PaymentService {
    void makePayment(StockDeductResultEvent event);
}
