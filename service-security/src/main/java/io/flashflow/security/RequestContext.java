package io.flashflow.security;

import jakarta.servlet.*;
import jakarta.servlet.http.*;

import org.slf4j.MDC;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

@Component
@Order(-200)
public class RequestContext extends OncePerRequestFilter {
    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String incoming = request.getHeader("X-Correlation-ID");
        String id =
                incoming != null && incoming.matches("[a-zA-Z0-9-]{1,64}")
                        ? incoming
                        : UUID.randomUUID().toString();
        response.setHeader("X-Correlation-ID", id);
        try (var context = MDC.putCloseable("correlationId", id)) {
            chain.doFilter(request, response);
        }
    }
}
