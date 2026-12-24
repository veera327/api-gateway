package com.bank.gateway.exception;

import java.nio.charset.StandardCharsets;

import org.springframework.boot.webflux.error.ErrorWebExceptionHandler;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;

import reactor.core.publisher.Mono;

@Component
@Order(-2)
public class GlobalErrorHandler
        implements ErrorWebExceptionHandler {

    @Override
    public Mono<Void> handle(
            ServerWebExchange exchange,
            Throwable ex) {

        exchange.getResponse()
                .setStatusCode(
                        HttpStatus.SERVICE_UNAVAILABLE
                );

        exchange.getResponse()
                .getHeaders()
                .setContentType(
                        MediaType.APPLICATION_JSON
                );

        String responseBody = """
                {
                  "status": 503,
                  "error": "SERVICE_UNAVAILABLE",
                  "message": "Downstream service is currently unavailable"
                }
                """;

        DataBuffer buffer =
                exchange.getResponse()
                        .bufferFactory()
                        .wrap(
                            responseBody.getBytes(
                                StandardCharsets.UTF_8
                            )
                        );

        return exchange.getResponse()
                .writeWith(
                        Mono.just(buffer)
                );
    }
}