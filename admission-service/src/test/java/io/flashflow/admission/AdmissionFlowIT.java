package io.flashflow.admission;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.*;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.kafka.KafkaContainer;

import java.time.*;
import java.util.*;
import java.util.Base64;

@Testcontainers
@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(properties = {
    "JWT_SECRET=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    "flashguard.enabled=false",
    "spring.kafka.listener.auto-startup=false",
    "queue.capacity=10",
    "queue.rate=5"
})
@AutoConfigureMockMvc
class AdmissionFlowIT {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.9.1");

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        r.add("spring.data.redis.host", redis::getHost);
        r.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;

    @TestConfiguration
    static class TestConfig {
        @Bean
        @Primary
        RestClient restClient() {
            return mock(RestClient.class);
        }
    }

    @Autowired
    RestClient restClient;

    RestClient.RequestHeadersUriSpec uriSpec;
    RestClient.RequestHeadersSpec headersSpec;
    RestClient.ResponseSpec responseSpec;

    void setupMockInventory(boolean open) {
        uriSpec = mock(RestClient.RequestHeadersUriSpec.class);
        headersSpec = mock(RestClient.RequestHeadersSpec.class);
        responseSpec = mock(RestClient.ResponseSpec.class);

        Map<String, Object> saleDetails = new HashMap<>();
        saleDetails.put("id", UUID.randomUUID().toString());
        saleDetails.put("open", open);

        when(restClient.get()).thenReturn(uriSpec);
        when(uriSpec.uri(anyString(), any(Object[].class))).thenReturn(headersSpec);
        when(headersSpec.headers(any())).thenReturn(headersSpec);
        when(headersSpec.retrieve()).thenReturn(responseSpec);
        when(responseSpec.onStatus(any(), any())).thenReturn(responseSpec);
        when(responseSpec.body(Map.class)).thenReturn(saleDetails);
    }

    @Test
    void joinQueueAndPollForAdmission() throws Exception {
        setupMockInventory(true);

        String saleId = UUID.randomUUID().toString();
        String subject = "user-123";
        String token = createToken(subject, "customer");

        // Test 1: Join queue - should return WAITING with ticket
        var joinResult = mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        var joinMap = json.readValue(joinResult, Map.class);
        assertNotNull(joinMap.get("ticketId"));
        String ticketId = joinMap.get("ticketId").toString();

        // Test 2: Poll for admission - first user gets admitted immediately (rank 0, quota available)
        var pollResult = mvc.perform(get("/v1/sales/{sale}/queue/{ticket}", saleId, ticketId)
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        var pollMap = json.readValue(pollResult, Map.class);
        assertEquals("ADMITTED", pollMap.get("status"));
        assertNotNull(pollMap.get("admissionToken"));

        // Test 3: Duplicate join should return existing ticket
        var joinResult2 = mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        var joinMap2 = json.readValue(joinResult2, Map.class);
        assertEquals(ticketId, joinMap2.get("ticketId"));

        // Test 4: Different user gets different ticket - also admitted (same second, quota=1 < perSecond=5)
        String subject2 = "user-456";
        String token2 = createToken(subject2, "customer");
        var joinResult3 = mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                        .header("Authorization", "Bearer " + token2)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        var joinMap3 = json.readValue(joinResult3, Map.class);
        String ticketId2 = joinMap3.get("ticketId").toString();
        assertNotEquals(ticketId, ticketId2);

        // Second user polls - also admitted (quota=1 < perSecond=5)
        var pollResult2 = mvc.perform(get("/v1/sales/{sale}/queue/{ticket}", saleId, ticketId2)
                        .header("Authorization", "Bearer " + token2))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        var pollMap2 = json.readValue(pollResult2, Map.class);
        assertEquals("ADMITTED", pollMap2.get("status"));
        assertNotNull(pollMap2.get("admissionToken"));

        // Test 5: Queue full - capacity is 10, admitted users removed from queue, need 10 more to fill
        for (int i = 0; i < 10; i++) {
            String tokenExtra = createToken("user-" + i, "customer");
            mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                            .header("Authorization", "Bearer " + tokenExtra)
                            .contentType(MediaType.APPLICATION_JSON))
                    .andExpect(status().isAccepted());
        }

        // Next join should fail with 429
        String tokenFull = createToken("user-full", "customer");
        mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                        .header("Authorization", "Bearer " + tokenFull)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void pollUnknownTicketReturns404() throws Exception {
        setupMockInventory(true);

        String saleId = UUID.randomUUID().toString();
        String token = createToken("user-123", "customer");
        String unknownTicket = UUID.randomUUID().toString();

        mvc.perform(get("/v1/sales/{sale}/queue/{ticket}", saleId, unknownTicket)
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isNotFound());
    }

    @Test
    void pollWithWrongUserReturns404() throws Exception {
        setupMockInventory(true);

        String saleId = UUID.randomUUID().toString();
        String token1 = createToken("user-1", "customer");
        String token2 = createToken("user-2", "customer");

        // User 1 joins
        var joinResult = mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                        .header("Authorization", "Bearer " + token1)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        var joinMap = json.readValue(joinResult, Map.class);
        String ticketId = joinMap.get("ticketId").toString();

        // User 2 tries to poll user 1's ticket
        mvc.perform(get("/v1/sales/{sale}/queue/{ticket}", saleId, ticketId)
                        .header("Authorization", "Bearer " + token2))
                .andExpect(status().isNotFound());
    }

    @Test
    void joinQueueWhenSaleClosedReturnsConflict() throws Exception {
        setupMockInventory(false);

        String saleId = UUID.randomUUID().toString();
        String token = createToken("user-123", "customer");

        mvc.perform(post("/v1/sales/{sale}/queue", saleId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isConflict());
    }

    private String createToken(String subject, String scope) {
        try {
            var key = new MACSigner(Base64.getDecoder().decode("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="));
            var claims = new JWTClaimsSet.Builder()
                    .subject(subject)
                    .claim("scope", scope)
                    .issuer("flashflow-local")
                    .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
                    .build();
            var jwt = new com.nimbusds.jwt.SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
            jwt.sign(key);
            return jwt.serialize();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}