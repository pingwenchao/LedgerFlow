package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.pingwenchao.ledgerflow.controller.LedgerController;
import com.pingwenchao.ledgerflow.dto.ApiDtos;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeResponse;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * 6 End-to-End HTTP Contract & OpenAPI/Swagger UI Integration Tests via TestRestTemplate.
 */
class HttpApiContractTest extends AbstractIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    private HttpHeaders jsonHeaders(String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(LedgerController.IDEMPOTENCY_HEADER, idempotencyKey);
        return headers;
    }

    private AccountResponse createFundedWalletOverHttp(long cents) {
        ResponseEntity<AccountResponse> createResp = restTemplate.postForEntity(
                "/api/v1/accounts",
                new HttpEntity<>(
                        new CreateAccountRequest("HTTP_" + UUID.randomUUID(), "TENANT_HTTP", "CNY"),
                        jsonHeaders("acct-" + UUID.randomUUID())),
                AccountResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        AccountResponse acc = createResp.getBody();
        assertThat(acc).isNotNull();

        ResponseEntity<Map> depResp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(new DepositRequest(acc.id(), cents, "INIT_HTTP"), jsonHeaders("dep-" + UUID.randomUUID())),
                Map.class);
        assertThat(depResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        return acc;
    }

    @Test
    void test01_malformedJsonReturnsHttp400WithUnifiedErrorEnvelope() {
        ResponseEntity<Map> resp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>("{broken-json", jsonHeaders("malformed-" + UUID.randomUUID())),
                Map.class);

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(resp.getBody()).containsEntry("error_code", "MALFORMED_JSON");
        assertThat(resp.getBody()).containsKeys("message", "timestamp");
    }

    @Test
    void test02_invalidCurrencyAndValidationBoundsReturnHttp400() {
        // Unsupported currency USD -> 400
        ResponseEntity<Map> usdResp = restTemplate.postForEntity(
                "/api/v1/accounts",
                new HttpEntity<>(
                        new CreateAccountRequest("USD_" + UUID.randomUUID(), "TENANT_H", "USD"),
                        jsonHeaders("usd-" + UUID.randomUUID())),
                Map.class);
        assertThat(usdResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(usdResp.getBody()).containsEntry("error_code", "BAD_REQUEST");

        AccountResponse acc = createFundedWalletOverHttp(5_000L);

        // Oversized amount > MAX_SAFE_AMOUNT -> 400
        ResponseEntity<Map> maxResp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(
                        new DepositRequest(acc.id(), ApiDtos.MAX_SAFE_AMOUNT + 1L, "OVER"),
                        jsonHeaders("max-" + UUID.randomUUID())),
                Map.class);
        assertThat(maxResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        // Oversized referenceId > 128 chars -> 400 (must NOT hit DB constraint / retry storm!)
        String hugeRef = "R".repeat(150);
        ResponseEntity<Map> refResp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(
                        new DepositRequest(acc.id(), 100L, hugeRef),
                        jsonHeaders("ref-" + UUID.randomUUID())),
                Map.class);
        assertThat(refResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void test03_idempotencyPayloadMismatchAndCrossEndpointReuseReturnHttp409Conflict() {
        AccountResponse acc = createFundedWalletOverHttp(10_000L);
        String key = "http-idem-" + UUID.randomUUID();

        // First deposit 1,000 succeeds (200)
        ResponseEntity<Map> okResp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(new DepositRequest(acc.id(), 1_000L, "R1"), jsonHeaders(key)),
                Map.class);
        assertThat(okResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Same key with different amount (2,000) -> 409 IDEMPOTENCY_KEY_CONFLICT
        ResponseEntity<Map> diffAmt = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(new DepositRequest(acc.id(), 2_000L, "R1"), jsonHeaders(key)),
                Map.class);
        assertThat(diffAmt.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(diffAmt.getBody()).containsEntry("error_code", "IDEMPOTENCY_KEY_CONFLICT");

        // Same key reused on /api/v1/holds -> 409 IDEMPOTENCY_KEY_CONFLICT (NEVER 500!)
        ResponseEntity<Map> crossEp = restTemplate.postForEntity(
                "/api/v1/holds",
                new HttpEntity<>(new CreateHoldRequest(acc.id(), 1_000L, 600L, "R1"), jsonHeaders(key)),
                Map.class);
        assertThat(crossEp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(crossEp.getBody()).containsEntry("error_code", "IDEMPOTENCY_KEY_CONFLICT");
    }

    @Test
    void test04_systemAccountIdsAreRejectedOverHttpOnPathAAndPathB() {
        ResponseEntity<Map> pathA = restTemplate.postForEntity(
                "/api/v1/charges/direct",
                new HttpEntity<>(new DirectChargeRequest(17L, 100L, "SYS_ATTACK"), jsonHeaders("sys-a-" + UUID.randomUUID())),
                Map.class);
        assertThat(pathA.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(pathA.getBody()).containsEntry("error_code", "INVALID_STATE_TRANSITION");

        ResponseEntity<Map> pathB = restTemplate.postForEntity(
                "/api/v1/charges/micro",
                new HttpEntity<>(new MicroChargeRequest(17L, 100L, "SYS_ATTACK_B"), jsonHeaders("sys-b-" + UUID.randomUUID())),
                Map.class);
        assertThat(pathB.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(pathB.getBody()).containsEntry("error_code", "INVALID_STATE_TRANSITION");
    }

    @Test
    void test05_microChargeReplayReturnsOriginalAmountAndMismatchReturns409OverHttp() {
        AccountResponse acc = createFundedWalletOverHttp(8_000L);
        String key = "http-mch-" + UUID.randomUUID();

        ResponseEntity<MicroChargeResponse> first = restTemplate.postForEntity(
                "/api/v1/charges/micro",
                new HttpEntity<>(new MicroChargeRequest(acc.id(), 350L, "M1"), jsonHeaders(key)),
                MicroChargeResponse.class);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(first.getBody()).isNotNull();
        assertThat(first.getBody().amount()).isEqualTo(350L);
        assertThat(first.getBody().idempotentReplay()).isFalse();

        // Different amount -> 409 Conflict
        ResponseEntity<Map> mismatch = restTemplate.postForEntity(
                "/api/v1/charges/micro",
                new HttpEntity<>(new MicroChargeRequest(acc.id(), 900L, "M1"), jsonHeaders(key)),
                Map.class);
        assertThat(mismatch.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(mismatch.getBody()).containsEntry("error_code", "IDEMPOTENCY_KEY_CONFLICT");

        // Same payload -> 200 Replay with original 350 amount
        ResponseEntity<MicroChargeResponse> replay = restTemplate.postForEntity(
                "/api/v1/charges/micro",
                new HttpEntity<>(new MicroChargeRequest(acc.id(), 350L, "M1"), jsonHeaders(key)),
                MicroChargeResponse.class);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replay.getBody()).isNotNull();
        assertThat(replay.getBody().idempotentReplay()).isTrue();
        assertThat(replay.getBody().amount()).isEqualTo(350L);
        assertThat(replay.getBody().txNo()).isEqualTo(first.getBody().txNo());
    }

    @Test
    void test06_openApiDocsAndSwaggerUiEndpointsAreLive() {
        ResponseEntity<String> docs = restTemplate.getForEntity("/v3/api-docs", String.class);
        assertThat(docs.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(docs.getBody())
                .contains("/api/v1/charges/micro")
                .contains("/api/v1/deposits")
                .contains("/api/v1/holds");

        ResponseEntity<String> swaggerUi = restTemplate.getForEntity("/swagger-ui/index.html", String.class);
        assertThat(swaggerUi.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(swaggerUi.getBody()).contains("Swagger UI");
    }
}
