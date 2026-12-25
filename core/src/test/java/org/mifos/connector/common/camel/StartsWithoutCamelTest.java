package org.mifos.connector.common.camel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.mifos.connector.common.interceptor.WebSignatureInterceptor;
import org.mifos.connector.common.interceptor.annotation.EnableJsonWebSignature;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;

/** Run by the noCamelTest task, which takes the Camel jars off the classpath. */
class StartsWithoutCamelTest {

    private final WebApplicationContextRunner runner = new WebApplicationContextRunner().withUserConfiguration(Service.class);

    @Configuration
    @EnableJsonWebSignature
    @ComponentScan("org.mifos.connector.common.camel")
    static class Service {}

    @Test
    void camelReallyIsAbsent() {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.apache.camel.CamelContext"));
    }

    @Test
    void startsWithSigningOff() {
        runner.run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void startsWithSigningOn() {
        runner.withPropertyValues("security.jws.enable=true")
                .run(context -> assertThat(context).hasNotFailed().hasSingleBean(WebSignatureInterceptor.class));
    }

    @Test
    void startsWithTokenChecksOn() {
        runner.withPropertyValues("rest.authorization.enabled=true").run(context -> assertThat(context).hasNotFailed());
    }
}
