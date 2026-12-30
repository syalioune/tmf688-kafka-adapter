package com.syalioune.tmf688.adapter.storage;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/** Bean used with {@code tmf688.storage.type=kafka}, the default. */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@ConditionalOnProperty(name = "tmf688.storage.type", havingValue = "kafka", matchIfMissing = true)
public @interface ConditionalOnKafkaStorage {
}
