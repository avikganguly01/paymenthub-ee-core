package org.mifos.connector.common.webclient;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

class RestClientsTest {

    @RegisterExtension
    static final WireMockExtension SERVER = WireMockExtension.newInstance().options(wireMockConfig().dynamicPort().dynamicHttpsPort())
            .build();

    private final RestClient client = RestClients.builder().build();

    @Test
    void aDroppedAnswerIsNotSentAgain() {
        SERVER.stubFor(any(anyUrl()).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));

        // PUT as well as POST: HTTP calls a PUT safe to repeat, so a client that resends would resend it
        assertThatThrownBy(() -> client.post().uri(url("/pay")).body("1").retrieve().toBodilessEntity())
                .isInstanceOf(ResourceAccessException.class);
        SERVER.verify(1, anyRequestedFor(anyUrl()));
        assertThatThrownBy(() -> client.put().uri(url("/pay")).body("1").retrieve().toBodilessEntity())
                .isInstanceOf(ResourceAccessException.class);
        SERVER.verify(2, anyRequestedFor(anyUrl()));
    }

    @Test
    void aBusyServerIsNotAskedAgain() {
        SERVER.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(503)));

        assertThatThrownBy(() -> client.post().uri(url("/pay")).body("1").retrieve().toBodilessEntity())
                .isInstanceOf(HttpServerErrorException.class);
        SERVER.verify(1, anyRequestedFor(anyUrl()));
    }

    @Test
    void aSlowAnswerTimesOut() throws Exception {
        SERVER.stubFor(any(anyUrl()).willReturn(ok().withFixedDelay(2000)));
        RestClient impatient = RestClients.builder(SSLContext.getDefault(), true, Duration.ofSeconds(1), Duration.ofMillis(200)).build();

        assertThatThrownBy(() -> impatient.post().uri(url("/pay")).body("1").retrieve().toBodilessEntity())
                .isInstanceOf(ResourceAccessException.class).hasMessageContaining("Read timed out");
        SERVER.verify(1, anyRequestedFor(anyUrl()));
    }

    @Test
    void aServerThatStaysSilentInTheTlsHandshakeTimesOut() throws Exception {
        // the listening socket takes the connection, and nobody ever answers it
        try (ServerSocket silent = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            RestClient impatient = RestClients.builder(SSLContext.getDefault(), true, Duration.ofMillis(500), Duration.ofSeconds(30))
                    .build();

            assertTimeoutPreemptively(Duration.ofSeconds(5),
                    () -> assertThatThrownBy(
                            () -> impatient.get().uri("https://127.0.0.1:" + silent.getLocalPort() + "/").retrieve().toBodilessEntity())
                            .isInstanceOf(ResourceAccessException.class));
        }
    }

    @Test
    void aCallDoesNotWaitLongForAFreeConnection() throws Exception {
        SERVER.stubFor(any(anyUrl()).willReturn(ok("hello")));
        RestClient impatient = RestClients.builder(SSLContext.getDefault(), true, Duration.ofSeconds(5), Duration.ofMillis(500)).build();

        // one server gets 20 connections, and an answer that nobody closes keeps its connection
        List<ClientHttpResponse> open = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            open.add(impatient.get().uri(url("/pay")).exchange((request, response) -> response, false));
        }
        // so without a limit the 21st call waits these 3 s and then succeeds
        CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS).execute(() -> open.forEach(ClientHttpResponse::close));

        assertThatThrownBy(() -> impatient.get().uri(url("/pay")).retrieve().body(String.class)).isInstanceOf(ResourceAccessException.class)
                .hasRootCauseInstanceOf(ConnectionRequestTimeoutException.class);
        SERVER.verify(20, anyRequestedFor(anyUrl()));
    }

    @Test
    void aRedirectIsNotFollowed() {
        for (int status : new int[] { 302, 307, 304 }) {
            SERVER.resetAll();
            SERVER.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(status).withHeader("Location", url("/elsewhere"))));

            assertThatThrownBy(() -> client.post().uri(url("/callback")).body("1").retrieve().toBodilessEntity()).isInstanceOfSatisfying(
                    RestClientResponseException.class, e -> assertThat(e.getStatusCode().value()).isEqualTo(status));
            SERVER.verify(1, anyRequestedFor(anyUrl()));
        }
    }

    @Test
    void noCookieIsKept() {
        SERVER.stubFor(any(anyUrl()).willReturn(ok().withHeader("Set-Cookie", "session=bank-a; Path=/")));

        client.get().uri(url("/first")).retrieve().toBodilessEntity();
        client.get().uri(url("/second")).retrieve().toBodilessEntity();

        assertThat(SERVER.getAllServeEvents()).hasSize(2)
                .allSatisfy(call -> assertThat(call.getRequest().containsHeader("Cookie")).isFalse());
    }

    @Test
    void certificatesAreCheckedUnlessSwitchedOff() {
        SERVER.stubFor(any(anyUrl()).willReturn(ok("hello")));
        // WireMock's certificate is self-signed and is for localhost, not for 127.0.0.1
        String byName = "https://localhost:" + SERVER.getHttpsPort() + "/";
        String byAddress = "https://127.0.0.1:" + SERVER.getHttpsPort() + "/";

        assertThatThrownBy(() -> client.get().uri(byName).retrieve().body(String.class)).isInstanceOf(ResourceAccessException.class);
        assertThatThrownBy(
                () -> RestClients.builder(RestClients.trustAll(), true).build().get().uri(byAddress).retrieve().body(String.class))
                .isInstanceOf(ResourceAccessException.class);
        assertThat(RestClients.builder(RestClients.trustAll(), false).build().get().uri(byAddress).retrieve().body(String.class))
                .isEqualTo("hello");
    }

    @Test
    void aConnectionTheServerClosedWhileIdleIsNotUsedAgain() throws Exception {
        CountDownLatch closed = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0, 2, InetAddress.getLoopbackAddress())) {
            // answers each of two connections as if it would stay open, then closes it
            CompletableFuture<Void> serving = CompletableFuture.runAsync(() -> {
                for (int i = 0; i < 2; i++) {
                    try (Socket socket = server.accept()) {
                        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                        while (!in.readLine().isEmpty()) {
                            // read the request headers
                        }
                        socket.getOutputStream()
                                .write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                    closed.countDown();
                }
            });
            String url = "http://127.0.0.1:" + server.getLocalPort() + "/";

            assertThat(client.get().uri(url).retrieve().body(String.class)).isEqualTo("ok");
            assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(client.get().uri(url).retrieve().body(String.class)).isEqualTo("ok");
            serving.get(5, TimeUnit.SECONDS);
        }
    }

    private static String url(String path) {
        return "http://localhost:" + SERVER.getPort() + path;
    }
}
