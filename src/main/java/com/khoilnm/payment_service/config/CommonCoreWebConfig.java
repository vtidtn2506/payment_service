package com.khoilnm.payment_service.config;

import com.khoilnm.commoncore.exception.BaseResponseStatusAdvice;
import com.khoilnm.commoncore.exception.GlobalExceptionHandler;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@Import({GlobalExceptionHandler.class, BaseResponseStatusAdvice.class})
public class CommonCoreWebConfig {
}
