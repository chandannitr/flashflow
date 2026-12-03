package io.flashflow.starter;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.annotation.Bean;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(name = "org.springframework.web.servlet.DispatcherServlet")
@ConditionalOnProperty(prefix = "flashguard", name = "enabled", matchIfMissing = true)
public class FlashGuardWebConfiguration {
    @Bean
    LimitHandler limitHandler() {
        return new LimitHandler();
    }

    @RestControllerAdvice
    static class LimitHandler {
        @ExceptionHandler(LimitBackendUnavailable.class)
        ResponseEntity<ProblemDetail> unavailable(LimitBackendUnavailable failure) {
            return ResponseEntity.status(503)
                    .body(
                            ProblemDetail.forStatusAndDetail(
                                    HttpStatus.SERVICE_UNAVAILABLE, failure.getMessage()));
        }

        @ExceptionHandler(LimitExceeded.class)
        ResponseEntity<ProblemDetail> limited(LimitExceeded failure) {
            var builder = ResponseEntity.status(429);
            failure.decision
                    .retryAfter()
                    .ifPresent(
                            wait ->
                                    builder.header(
                                            "Retry-After",
                                            Long.toString(
                                                    wait.getSeconds()
                                                            + (wait.getNano() == 0 ? 0 : 1))));
            return builder.body(
                    ProblemDetail.forStatusAndDetail(
                            HttpStatus.TOO_MANY_REQUESTS, failure.getMessage()));
        }
    }
}
