package io.flashflow.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.web.SecurityFilterChain;

import java.util.Base64;

import javax.crypto.spec.SecretKeySpec;

@Configuration
public class ServiceSecurity {
    @Bean
    JwtDecoder jwtDecoder(@Value("${JWT_SECRET}") String secret) {
        var key = new SecretKeySpec(Base64.getDecoder().decode(secret), "HmacSHA256");
        var decoder = NimbusJwtDecoder.withSecretKey(key).build();
        decoder.setJwtValidator(
                new org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator<>(
                        JwtValidators.createDefaultWithIssuer("flashflow-local"),
                        new JwtClaimValidator<String>("sub", sub -> sub != null && !sub.isBlank()),
                        new JwtClaimValidator<java.time.Instant>(
                                "exp", java.util.Objects::nonNull)));
        return decoder;
    }

    @Bean
    SecurityFilterChain http(HttpSecurity http) throws Exception {
        return http.csrf(csrf -> csrf.disable())
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(
                        a ->
                                a.requestMatchers("/actuator/health")
                                        .permitAll()
                                        .requestMatchers("/actuator/prometheus")
                                        .hasAnyAuthority("SCOPE_metrics", "SCOPE_admin")
                                        .requestMatchers("/v1/admin/**", "/v1/payments/**", "/actuator/**")
                                        .hasAuthority("SCOPE_admin")
                                        .requestMatchers("/v1/**")
                                        .hasAnyAuthority("SCOPE_customer", "SCOPE_admin")
                                        .anyRequest()
                                        .authenticated())
                .oauth2ResourceServer(o -> o.jwt(j -> {}))
                .build();
    }
}
