package org.mifos.connector.common.webclient;

import java.security.GeneralSecurityException;
import java.time.Duration;
import javax.net.ssl.SSLContext;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.config.TlsConfig;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.HostnameVerificationPolicy;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.client5.http.ssl.TrustAllStrategy;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * HTTP clients that never resend, follow a redirect or keep a cookie. The time limits are 5 s to connect, 5 s of
 * silence in the TLS handshake, 30 s to wait for a free connection in the pool, and 30 s of silence while reading the
 * answer. Without them a call can outlast its Zeebe job, and a second worker then sends the same payment. The call as a
 * whole has no limit: an answer that keeps trickling in is read to its end.
 *
 * Each builder opens a connection pool of its own that nothing closes, so build one client per service and reuse it. A
 * service that uses them adds org.apache.httpcomponents.client5:httpclient5 to its dependencies.
 */
public final class RestClients {

    private RestClients() {}

    public static RestClient.Builder builder() {
        return builder(SSLContexts.createDefault(), true);
    }

    public static RestClient.Builder builder(SSLContext tls, boolean checkHostNames) {
        return builder(tls, checkHostNames, Duration.ofSeconds(5), Duration.ofSeconds(30));
    }

    static RestClient.Builder builder(SSLContext tls, boolean checkHostNames, Duration connectTimeout, Duration readTimeout) {
        var tlsStrategy = checkHostNames ? new DefaultClientTlsStrategy(tls)
                : new DefaultClientTlsStrategy(tls, HostnameVerificationPolicy.CLIENT, NoopHostnameVerifier.INSTANCE);
        var connections = PoolingHttpClientConnectionManagerBuilder.create().setTlsSocketStrategy(tlsStrategy)
                // the pool sizes that Camel uses; HttpClient's own are 5 and 25
                .setMaxConnPerRoute(20).setMaxConnTotal(200)
                .setDefaultTlsConfig(TlsConfig.custom().setHandshakeTimeout(Timeout.of(connectTimeout)).build())
                .setDefaultConnectionConfig(
                        ConnectionConfig.custom().setConnectTimeout(Timeout.of(connectTimeout)).setSocketTimeout(Timeout.of(readTimeout))
                                // nothing is sent again, so look before each reuse whether the server has closed the
                                // connection
                                .setValidateAfterInactivity(TimeValue.ZERO_MILLISECONDS).build())
                .build();
        var client = HttpClients.custom().setConnectionManager(connections)
                .setDefaultRequestConfig(RequestConfig.custom().setConnectionRequestTimeout(Timeout.of(readTimeout))
                        .setResponseTimeout(Timeout.of(readTimeout)).build())
                .disableAutomaticRetries().disableRedirectHandling().disableCookieManagement().build();
        return RestClient.builder().requestFactory(new HttpComponentsClientHttpRequestFactory(client));
    }

    /** Accepts any certificate. For the settings that switch certificate checks off today. */
    public static SSLContext trustAll() {
        try {
            return SSLContexts.custom().loadTrustMaterial(TrustAllStrategy.INSTANCE).build();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
