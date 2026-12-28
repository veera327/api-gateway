package com.bank.gateway.service;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Service;

import reactor.core.publisher.Mono;

@Service
public class RateLimitService {

    private static final String KEY = "application:requests";

    private final ReactiveStringRedisTemplate redisTemplate;

    @Value("${rate.limit.max-requests}")
    private int requestLimit;

    @Value("${rate.limit.window-seconds}")
    private long windowSeconds;

    public RateLimitService(
            ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public Mono<Boolean> isAllowed() {

        return redisTemplate.opsForValue()
                .increment(KEY)
                .flatMap(count -> {

                    if (count == 1) {
                        return redisTemplate.expire(
                                KEY,
                                Duration.ofSeconds(windowSeconds)
                        ).thenReturn(true);
                    }

                    return Mono.just(count <= requestLimit);
                });
    }
}