package org.mifos.connector.common.jws;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.interfaces.RSAPublicKey;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.util.CertificateUtil;
import org.mifos.connector.common.util.SecurityUtil;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;

/**
 * PHEE-544: the built-in default certificate and private key in application-jws.yaml. Each ended with a stray {@code "}
 * inside the placeholder default. The services decode them with commons-codec, which skips it, so nothing failed at
 * runtime; a strict base64 decoder rejected them.
 */
class JwsDefaultKeysTest {

    private static String resolved(String property) throws Exception {
        List<PropertySource<?>> sources = new YamlPropertySourceLoader().load("jws", new ClassPathResource("application-jws.yaml"));
        StandardEnvironment environment = new StandardEnvironment();
        // only the file's own defaults: no JWS_* variables from the machine running the test
        environment.getPropertySources().forEach(s -> environment.getPropertySources().remove(s.getName()));
        sources.forEach(environment.getPropertySources()::addLast);
        return environment.getProperty(property);
    }

    /** Guards the format: the defaults are plain base64, with nothing a strict decoder rejects. */
    @Test
    void theDefaultsAreStrictBase64() throws Exception {
        assertThat(Base64.getDecoder().decode(resolved("jws.tenantKeys[0].certificate"))).isNotEmpty();
        assertThat(Base64.getDecoder().decode(resolved("jws.tenantKeys[0].privateKey"))).isNotEmpty();
    }

    /** The path the services use: the key signs, and the certificate's key verifies it, so the two are a pair. */
    @Test
    void theDefaultKeySignsWhatTheDefaultCertificateVerifies() throws Exception {
        X509Certificate certificate = CertificateUtil.parseX509Certificate(resolved("jws.tenantKeys[0].certificate"));
        PrivateKey key = SecurityUtil.getPrivateKeyFromString(resolved("jws.tenantKeys[0].privateKey"));
        assertThat(((RSAPrivateCrtKey) key).getModulus()).isEqualTo(((RSAPublicKey) certificate.getPublicKey()).getModulus());

        byte[] data = "X-CorrelationID:1:greenbank".getBytes(StandardCharsets.UTF_8);
        Signature signer = Signature.getInstance("SHA256withRSA");
        signer.initSign(key);
        signer.update(data);
        byte[] signature = signer.sign();
        Signature verifier = Signature.getInstance("SHA256withRSA");
        verifier.initVerify(certificate.getPublicKey());
        verifier.update(data);
        assertThat(verifier.verify(signature)).isTrue();
    }

    @Test
    void theDefaultEntryIsNamedDefault() throws Exception {
        assertThat(resolved("jws.tenantKeys[0].name")).isEqualTo("default");
    }
}
