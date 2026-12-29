
package com.bank.gateway.filter;

import java.nio.charset.StandardCharsets;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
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

            // Handle errors from the Redis rate-limit check
            .onErrorResume(error ->
                    write503Response(exchange)
                            .then(Mono.empty())
            )

            .flatMap(allowed -> {

                if (allowed) {
                    return chain.filter(exchange);
                }

                return rateLimitService.getRemainingTime()
                        .defaultIfEmpty(0L)
                        .onErrorResume(error -> Mono.just(0L))
                        .flatMap(ttl ->
                                write429Response(exchange, ttl)
                        );
            });
}


    private Mono<Void> write429Response(
            ServerWebExchange exchange, Long ttl) {

        ServerHttpResponse response = exchange.getResponse();

        response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);

        response.getHeaders().set(
                "Retry-After",
                String.valueOf(Math.max(ttl, 0))
        );

        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);

        String message = """
                {
                  "status": 429,
                  "error": "Too Many Requests",
                  "message": "Request limit exceeded. Please retry later."
                }
                """;

        return writeResponse(response, message);
    }

    private Mono<Void> write503Response(ServerWebExchange exchange) {

        ServerHttpResponse response = exchange.getResponse();

        response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);

        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);

        String message = """
                {
                  "status": 503,
                  "error": "Service Unavailable",
                  "message": "Rate limiting service is temporarily unavailable."
                }
                """;

        return writeResponse(response, message);
    }

    private Mono<Void> writeResponse(
            ServerHttpResponse response, String message) {

        DataBuffer buffer = response.bufferFactory()
                .wrap(message.getBytes(StandardCharsets.UTF_8));

        return response.writeWith(Mono.just(buffer));
    }

    @Override
    public int getOrder() {
        return -2;
    }
}
