package com.bank.gateway.service;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import java.util.List;

import reactor.core.publisher.Mono;

@Service
public class RateLimitService {

    private static final String KEY = "application:requests";

    private final ReactiveStringRedisTemplate redisTemplate;

    @Value("${rate.limit.max-requests}")
    private int requestLimit;

    @Value("${rate.limit.window-seconds}")
    private long windowSeconds;

    private final DefaultRedisScript<Long> rateLimitScript;

    public RateLimitService(ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;

        this.rateLimitScript = new DefaultRedisScript<>();

        this.rateLimitScript.setScriptText("""
            local count = redis.call('INCR', KEYS[1])

            if count == 1 then
                redis.call('EXPIRE', KEYS[1], ARGV[1])
            end

            return count
            """);

        this.rateLimitScript.setResultType(Long.class);
    }
    
    public Mono<Boolean> isAllowed() {

        return redisTemplate.execute(
                rateLimitScript,
                List.of(KEY),
                String.valueOf(windowSeconds)
        )
        .next()
        .map(count -> count <= requestLimit);
    }

	/* 
	 * public Mono<Boolean> isAllowed() {
	 * 
	 * return redisTemplate.opsForValue() .increment(KEY) .flatMap(count -> {
	 * 
	 * if (count == 1) { return redisTemplate.expire( KEY,
	 * Duration.ofSeconds(windowSeconds) ).thenReturn(true); }
	 * 
	 * return Mono.just(count <= requestLimit); }); }
	 */
    
    public Mono<Long> getRemainingTime() {
        return redisTemplate.getExpire(KEY)
        		 .map(Duration::getSeconds);
    }
}