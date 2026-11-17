package com.marketdata.auth.controller;

import com.marketdata.auth.controller.dto.AuthFailureResponse;
import com.marketdata.auth.controller.exception.KiteTokenExchangeException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = KiteAuthController.class)
public class KiteAuthExceptionHandler {

    @ExceptionHandler(KiteTokenExchangeException.class)
    public ResponseEntity<AuthFailureResponse> handleKiteTokenExchangeFailure(
            KiteTokenExchangeException exception
    ) {
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                .body(new AuthFailureResponse(
                        exception.category(),
                        exception.diagnosticMessage(),
                        exception.errorType(),
                        exception.upstreamStatus()
                ));
    }
}
