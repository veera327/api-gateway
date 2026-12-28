package com.bank.gateway.filter;

import java.time.Duration;
import java.util.UUID;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;

import reactor.core.publisher.Mono;

@Component
public class LoggingGlobalFilter implements GlobalFilter {

    @Override
    public Mono<Void> filter(
            ServerWebExchange exchange,
            GatewayFilterChain chain) {

        System.out.println(
            "Thread: " + Thread.currentThread().getName()
        );

        String path = exchange.getRequest()
                .getURI()
                .getPath();

        String correlationId = exchange.getRequest()
                .getHeaders()
                .getFirst("X-Correlation-ID");

        if (correlationId == null || correlationId.isBlank()) {
            correlationId = UUID.randomUUID().toString();
        }

        ServerHttpRequest request = exchange.getRequest()
                .mutate()
                .header("X-Correlation-ID", correlationId)
                .build();

        ServerWebExchange modifiedExchange = exchange
                .mutate()
                .request(request)
                .build();

        long startTime = System.currentTimeMillis();

        System.out.println("REQUEST RECEIVED: " + path);

        return Mono.delay(Duration.ofSeconds(5))
                .then(chain.filter(modifiedExchange))
                .then(Mono.fromRunnable(() -> {

                    System.out.println(
                        "Completed: " + Thread.currentThread().getName()
                    );

                    long executionTime =
                            System.currentTimeMillis() - startTime;

                    System.out.println("RESPONSE COMPLETED: " + path);
                    System.out.println(
                        "Execution Time: " + executionTime + " ms"
                    );
                }));
    }
}