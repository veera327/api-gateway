package com.bank.gateway.filter;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;

import com.bank.gateway.service.RateLimitService;

import reactor.core.publisher.Mono;

@Component
public class RateLimitGlobalFilter implements GlobalFilter, Ordered {

    private final RateLimitService rateLimitService;

    public RateLimitGlobalFilter(RateLimitService rateLimitService) {
        this.rateLimitService = rateLimitService;
    }

    @Override
    public Mono<Void> filter(
            ServerWebExchange exchange,
            GatewayFilterChain chain) {

        return rateLimitService.isAllowed()
                .flatMap(allowed -> {

                    if (allowed) {
                        return chain.filter(exchange);
                    }

                    ServerHttpResponse response = exchange.getResponse();

                    response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);

                    return response.setComplete();
                });
    }

    @Override
    public int getOrder() {
        return -2;
    }
}