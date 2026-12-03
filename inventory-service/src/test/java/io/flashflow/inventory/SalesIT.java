package io.flashflow.inventory;

import static org.junit.jupiter.api.Assertions.*;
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
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.test.web.servlet.MockMvc;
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
    "spring.kafka.listener.auto-startup=false"
})
@AutoConfigureMockMvc
class SalesIT {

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
    @Autowired JdbcTemplate db;

    @Test
    void createSalePersistsAndReturnsId() throws Exception {
        var request = new Sales.Sale(
                "Test Product",
                OffsetDateTime.now().plusMinutes(1),
                OffsetDateTime.now().plusHours(1),
                10,
                999L);

        var result = mvc.perform(post("/v1/admin/sales")
                        .header("Authorization", "Bearer " + adminToken())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();

        var map = json.readValue(result, Map.class);
        assertNotNull(map.get("saleId"));
        UUID saleId = UUID.fromString(map.get("saleId").toString());

        var row = db.queryForMap("select * from sales where id=?", saleId);
        assertEquals("Test Product", row.get("product"));
        assertEquals(10, row.get("total"));
        assertEquals(10, row.get("available"));
        assertEquals(0, row.get("reserved"));
        assertEquals(0, row.get("sold"));
        assertEquals(999L, row.get("price_minor"));
    }

    @Test
    void createSaleRejectsInvalidTimes() throws Exception {
        var request = new Sales.Sale(
                "Test Product",
                OffsetDateTime.now().plusHours(1),
                OffsetDateTime.now().plusMinutes(1), // closes before opens
                10,
                999L);

        mvc.perform(post("/v1/admin/sales")
                        .header("Authorization", "Bearer " + adminToken())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void createSaleRejectsZeroQuantity() throws Exception {
        var request = new Sales.Sale(
                "Test Product",
                OffsetDateTime.now().plusMinutes(1),
                OffsetDateTime.now().plusHours(1),
                0, // invalid
                999L);

        mvc.perform(post("/v1/admin/sales")
                        .header("Authorization", "Bearer " + adminToken())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void createSaleRejectsNegativePrice() throws Exception {
        var request = new Sales.Sale(
                "Test Product",
                OffsetDateTime.now().plusMinutes(1),
                OffsetDateTime.now().plusHours(1),
                10,
                -1L); // invalid

        mvc.perform(post("/v1/admin/sales")
                        .header("Authorization", "Bearer " + adminToken())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void getSaleDetailsReturnsComputedOpenFlag() throws Exception {
        UUID saleId = UUID.randomUUID();
        db.update(
                "insert into sales(id,product,opens_at,closes_at,price_minor,total,available)"
                + " values (?,'test',now()+interval '1 hour',now()+interval '2 hour',100,5,5)",
                saleId);

        var result = mvc.perform(get("/v1/sales/{id}", saleId)
                        .header("Authorization", "Bearer " + customerToken(UUID.randomUUID())))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        var map = json.readValue(result, Map.class);
        assertEquals(saleId.toString(), map.get("id").toString());
        assertEquals(false, map.get("open")); // Not yet open
    }

    @Test
    void getSaleDetailsReturns404ForUnknownSale() throws Exception {
        mvc.perform(get("/v1/sales/{id}", UUID.randomUUID())
                        .header("Authorization", "Bearer " + customerToken(UUID.randomUUID())))
                .andExpect(status().isNotFound());
    }

    private String adminToken() {
        return createToken("admin", "admin");
    }

    private String customerToken(UUID subject) {
        return createToken(subject.toString(), "customer");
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